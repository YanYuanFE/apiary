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
		prompt := string(raw)
		reply := ""
		switch {
		case strings.Contains(prompt, "scheduling puzzle"):
			reply = `{"order":["C","D","A","B"],"total_cost":220}`
		case strings.Contains(prompt, "Trace this pseudocode"):
			reply = `{"x":14,"y":17,"acc":60}`
		default:
			reply = `{"joined":"A12-Z12-B9-K7-C4","sum":44}`
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "completed",
			"output": []map[string]any{
				{"type": "message", "content": []map[string]any{{"type": "output_text", "text": reply}}},
			},
			"usage": map[string]any{"input_tokens": 100, "output_tokens": 30},
		})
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
	req := httptest.NewRequest(http.MethodPost, "/api/v1/codex/quality", bytes.NewBufferString(`{"action":"run","accounts":["hv-q-1"],"model":"gpt-6.3-astra","effort":"medium"}`))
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
			if lr.Error != "" || lr.Score == nil || *lr.Score != 100 || lr.Passed != 3 {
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
