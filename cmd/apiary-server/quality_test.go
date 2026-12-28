package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/gateway"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/store"
)

func TestSameSubscription(t *testing.T) {
	if !sameSubscription(&codexbridge.Credentials{AccountID: "a1"}, &codexbridge.Credentials{AccountID: "a1"}) {
		t.Fatal("same account_id should match")
	}
	if sameSubscription(&codexbridge.Credentials{AccountID: "a1"}, &codexbridge.Credentials{AccountID: "a2"}) {
		t.Fatal("different account_id should not match")
	}
	if !sameSubscription(&codexbridge.Credentials{Email: "User@Example.com"}, &codexbridge.Credentials{Email: "user@example.com"}) {
		t.Fatal("same email case-insensitively should match")
	}
}

func TestQualityServiceRunAndClear(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	acc := store.HiveAccount{
		ID:                   "hv-q-1",
		Provider:             provider.ProviderCodex,
		Label:                "Codex Canary",
		Status:               hive.StatusReady,
		MaxActiveConcurrency: 4,
	}
	ident, err := identity.Generate(1, "UTC", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateHiveAccount(ctx, acc, ident, "admin"); err != nil {
		t.Fatal(err)
	}

	sock := filepath.Join(t.TempDir(), "w.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	workerSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		raw, _ := json.Marshal(body["input"])
		payload := string(raw)
		reply := "OK."
		if strings.Contains(payload, `"input_audio"`) {
			reply = "A short electronic beep."
		}
		w.Header().Set("Content-Type", "text/event-stream")
		ev1, _ := json.Marshal(map[string]any{"type": "response.created", "response": map[string]any{"top_p": 1.0, "temperature": 1.0, "service_tier": "default"}})
		ev2, _ := json.Marshal(map[string]any{"type": "response.output_text.delta", "delta": reply})
		ev3, _ := json.Marshal(map[string]any{
			"type": "response.completed",
			"response": map[string]any{
				"status":       "completed",
				"top_p":        1.0,
				"temperature":  1.0,
				"service_tier": "default",
				"usage":        map[string]any{"input_tokens": 35, "output_tokens": 10},
			},
		})
		_, _ = w.Write([]byte("data: " + string(ev1) + "\n\ndata: " + string(ev2) + "\n\ndata: " + string(ev3) + "\n\n"))
	})}
	go func() { _ = workerSrv.Serve(ln) }()
	defer workerSrv.Close()

	mux := http.NewServeMux()
	svc := &qualityService{
		ctx:   ctx,
		store: st,
		load:  gateway.NewPodLoadTracker(),
		lock:  func(string) func() { return func() {} },
		start: func(context.Context, string) (string, bool, error) { return sock, false, nil },
		stop:  func(context.Context, string) {},
	}
	svc.register(mux)
	defer func() { cancel(); svc.wg.Wait() }()

	// Enqueue manual quick probe.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/codex/quality", bytes.NewBufferString(`{"action":"run","accounts":["hv-q-1"],"model":"gpt-6.3-astra"}`))
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST run status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Wait for completion.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		getRec := httptest.NewRecorder()
		mux.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/api/v1/codex/quality", nil))
		var snap qualitySnapshot
		_ = json.Unmarshal(getRec.Body.Bytes(), &snap)
		if len(snap.Jobs) == 0 && snap.Accounts[acc.ID].LastRun != nil {
			lr := snap.Accounts[acc.ID].LastRun
			if lr.Error != "" || lr.Verdict != "ok" || lr.Effort != "low" || lr.Score == nil || *lr.Score != 100 || lr.Passed != 2 || lr.Total != 2 {
				t.Fatalf("unexpected last run: %+v", lr)
			}
			goto clearCheck
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("timed out waiting for quality job")

clearCheck:
	clrRec := httptest.NewRecorder()
	mux.ServeHTTP(clrRec, httptest.NewRequest(http.MethodPost, "/api/v1/codex/quality", bytes.NewBufferString(`{"action":"clear","account_id":"hv-q-1"}`)))
	if clrRec.Code != http.StatusOK {
		t.Fatalf("POST clear status=%d body=%s", clrRec.Code, clrRec.Body.String())
	}
	sums, _ := st.QualitySummaries(ctx)
	if _, exists := sums[acc.ID]; exists {
		t.Fatalf("expected account quality cleared, got %+v", sums[acc.ID])
	}
}

func TestQualityLiveModelsMergesStoredPaidModelsWithLiveFreeModels(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ident1, _ := identity.Generate(1, "UTC", "en_US.UTF-8")
	ident2, _ := identity.Generate(2, "UTC", "en_US.UTF-8")
	if err := st.CreateHiveAccount(ctx, store.HiveAccount{
		ID:            "hv-free-q",
		Provider:      provider.ProviderCodex,
		Label:         "Free",
		Status:        hive.StatusReady,
		AllowedModels: []string{"gpt-reserve", "gpt-6-luna"},
	}, ident1, "admin"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateHiveAccount(ctx, store.HiveAccount{
		ID:            "hv-pro-q",
		Provider:      provider.ProviderCodex,
		Label:         "Pro",
		Status:        hive.StatusReady,
		AllowedModels: []string{"gpt-6.3-astra", "gpt-6.2-astra", "gpt-6-luna"},
	}, ident2, "admin"); err != nil {
		t.Fatal(err)
	}

	svc := &qualityService{ctx: ctx, store: st}
	got := svc.liveModels(ctx, false)
	seen := make(map[string]bool, len(got))
	for _, m := range got {
		seen[m.ID] = true
	}
	for _, want := range []string{"gpt-6.3-astra", "gpt-6.2-astra", "gpt-6-luna", "gpt-reserve"} {
		if !seen[want] {
			t.Fatalf("expected model %q in quality liveModels union, got %+v", want, got)
		}
	}
}

func TestThrottledSSEHubCoalescesBursts(t *testing.T) {
	hub := newThrottledSSEHub(80 * time.Millisecond)
	ch := hub.Subscribe()
	defer hub.Unsubscribe(ch)

	// Burst 10 broadcasts within the 80ms window: 1st delivers immediately, remaining 9 coalesce into 1 trailing event.
	for i := 0; i < 10; i++ {
		hub.Broadcast("refresh")
	}
	select {
	case ev := <-ch:
		if ev != "refresh" {
			t.Fatalf("expected refresh, got %q", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("missing initial broadcast")
	}
	// Trailing coalesced event arrives after interval.
	select {
	case ev := <-ch:
		if ev != "refresh" {
			t.Fatalf("expected trailing refresh, got %q", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("missing trailing coalesced broadcast")
	}
	// No extra duplicate events queued.
	select {
	case extra := <-ch:
		t.Fatalf("unexpected extra broadcast %q", extra)
	case <-time.After(120 * time.Millisecond):
	}
}

func TestSetAccountAlertChangedSkipsNoOp(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "alert.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ident, _ := identity.Generate(1, "UTC", "en_US.UTF-8")
	if err := st.CreateHiveAccount(ctx, store.HiveAccount{ID: "hv-alert", Provider: provider.ProviderCodex, Status: hive.StatusReady}, ident, "admin"); err != nil {
		t.Fatal(err)
	}
	// Clearing already-empty alert is a no-op (changed == false).
	if changed, err := st.SetAccountAlertChanged(ctx, "hv-alert", "", ""); err != nil || changed {
		t.Fatalf("clear empty alert: changed=%v err=%v", changed, err)
	}
	// Setting a new alert reports changed == true; setting same alert again is a no-op.
	if changed, err := st.SetAccountAlertChanged(ctx, "hv-alert", "deactivated_workspace", "workspace deactivated"); err != nil || !changed {
		t.Fatalf("set alert: changed=%v err=%v", changed, err)
	}
	if changed, err := st.SetAccountAlertChanged(ctx, "hv-alert", "deactivated_workspace", "workspace deactivated"); err != nil || changed {
		t.Fatalf("repeat same alert: changed=%v err=%v", changed, err)
	}
	// Clearing existing alert reports changed == true, then false on repeat.
	if changed, err := st.SetAccountAlertChanged(ctx, "hv-alert", "", ""); err != nil || !changed {
		t.Fatalf("clear existing alert: changed=%v err=%v", changed, err)
	}
	if changed, err := st.SetAccountAlertChanged(ctx, "hv-alert", "", ""); err != nil || changed {
		t.Fatalf("repeat clear alert: changed=%v err=%v", changed, err)
	}
}
