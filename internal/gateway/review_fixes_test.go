package gateway

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
)

// Group A's full wait queue must neither block (anti-queue-jump) nor 429 group B, whose hive is idle.
func TestGatewayQueueIsScopedPerGroup(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-qgroup.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_, keyA, err := st.CreateGatewayKeyWithGroup(ctx, "gk-a", "a", []string{"claude_code"}, 0, 0, "shared:a")
	if err != nil {
		t.Fatal(err)
	}
	_, keyB, err := st.CreateGatewayKeyWithGroup(ctx, "gk-b", "b", []string{"claude_code"}, 0, 0, "shared:b")
	if err != nil {
		t.Fatal(err)
	}

	tracker := NewPodLoadTracker()
	releaseA := make(chan struct{})
	aEntered := make(chan struct{}, 1)
	gw := &Gateway{
		Store:       st,
		Guard:       guard.New(guard.Config{}),
		Strategy:    scheduler.StrategySmart,
		LoadTracker: tracker,
		QueueLimit:  1,
		QueueWait:   3 * time.Second,
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			aa, _ := tracker.Counts("pod-a")
			ab, _ := tracker.Counts("pod-b")
			return []scheduler.Seat{
				{AccountID: "pod-a", Provider: provider.ProviderClaudeCode, GroupID: "shared:a", Status: hive.StatusReady, ActiveConcurrency: aa, MaxActive: 1},
				{AccountID: "pod-b", Provider: provider.ProviderClaudeCode, GroupID: "shared:b", Status: hive.StatusReady, ActiveConcurrency: ab, MaxActive: 1},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			if bytes.Contains(body, []byte("hold-a")) {
				aEntered <- struct{}{}
				<-releaseA
			}
			w.Header().Set("X-Served-By", seat.AccountID)
			w.WriteHeader(http.StatusOK)
			return http.StatusOK, false
		},
	}
	mux := http.NewServeMux()
	gw.Register(mux)

	send := func(key, prompt string) <-chan *httptest.ResponseRecorder {
		ch := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages",
				bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"`+prompt+`"}]}`))
			req.Header.Set("Authorization", "Bearer "+key)
			mux.ServeHTTP(rec, req)
			ch <- rec
		}()
		return ch
	}

	doneHold := send(keyA, "hold-a")
	<-aEntered
	doneQueued := send(keyA, "queued-a")
	deadline := time.Now().Add(time.Second)
	for tracker.QueuedCount() != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if tracker.QueuedCount() != 1 {
		t.Fatalf("expected group A waiter queued, got %d", tracker.QueuedCount())
	}
	// Group A queue is now full -> a further A request is 429 queue_full.
	if rec := <-send(keyA, "overflow-a"); rec.Code != http.StatusTooManyRequests || !strings.Contains(rec.Body.String(), "queue_full") {
		t.Fatalf("expected group A overflow 429 queue_full, got %d %s", rec.Code, rec.Body.String())
	}
	// Group B acquires its idle hive immediately despite group A's backlog.
	recB := <-send(keyB, "hello-b")
	if recB.Code != http.StatusOK || recB.Header().Get("X-Served-By") != "pod-b" {
		t.Fatalf("expected group B served by idle pod-b, got %d servedBy=%q body=%s", recB.Code, recB.Header().Get("X-Served-By"), recB.Body.String())
	}

	close(releaseA)
	<-doneHold
	if rec := <-doneQueued; rec.Code != http.StatusOK {
		t.Fatalf("queued A request expected 200, got %d", rec.Code)
	}
}

func TestGatewayModelsFailClosedAndUnboundIsolation(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-models.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_, boundKey, err := st.CreateGatewayKeyWithGroup(ctx, "gk-bound", "b", []string{"claude_code"}, 0, 0, "shared:x")
	if err != nil {
		t.Fatal(err)
	}
	_, unboundKey, err := st.CreateGatewayKey(ctx, "gk-unbound", "u", []string{"claude_code"}, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	gw := &Gateway{
		Store: st,
		Guard: guard.New(guard.Config{}),
		ModelsFunc: func(ctx context.Context) ([]provider.ModelOption, error) {
			return []provider.ModelOption{{ID: "claude-global-model"}}, nil
		},
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			return []scheduler.Seat{
				{AccountID: "pod-shared", Provider: provider.ProviderClaudeCode, GroupID: "shared:x", Status: hive.StatusReady, MaxActive: 1},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			w.WriteHeader(http.StatusOK)
			return http.StatusOK, false
		},
		QueueLimit: -1,
	}
	mux := http.NewServeMux()
	gw.Register(mux)

	get := func(key string) string {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
		req.Header.Set("Authorization", "Bearer "+key)
		mux.ServeHTTP(rec, req)
		return rec.Body.String()
	}
	if body := get(boundKey); strings.Contains(body, "claude-global-model") {
		t.Fatalf("bound key without ModelsForGroupFunc must fail closed, got %s", body)
	}
	if body := get(unboundKey); !strings.Contains(body, "claude-global-model") {
		t.Fatalf("unbound key should see ModelsFunc catalog, got %s", body)
	}

	// Unbound key must not be scheduled onto a shared (grouped) hive.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+unboundKey)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("unbound key must not use grouped hive, got %d", rec.Code)
	}
}
