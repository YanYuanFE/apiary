package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func startMockUnixWorker(t *testing.T, runDir, accountID string, handler http.HandlerFunc) {
	t.Helper()
	sock := claudebridge.WorkerSocketPath(runDir, accountID)
	if err := os.MkdirAll(filepath.Dir(sock), 0700); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: handler}
	go srv.Serve(ln)
	t.Cleanup(func() {
		_ = srv.Close()
		_ = ln.Close()
	})
}

func TestClaude400OrgDisabledFailsOverThroughUnixWorker(t *testing.T) {
	tests := []struct {
		name        string
		statusA     int
		headersA    map[string]string
		bodyA       string
		wantCode    int
		wantCallsA  int32
		wantCallsB  int32
	}{
		{
			name:       "400 org disabled fails over to healthy account",
			statusA:    http.StatusBadRequest,
			bodyA:      `{"type":"error","error":{"type":"invalid_request_error","message":"This organization has been disabled."}}`,
			wantCode:   http.StatusOK,
			wantCallsA: 1,
			wantCallsB: 1,
		},
		{
			name:       "ordinary 400 invalid param never retries",
			statusA:    http.StatusBadRequest,
			bodyA:      `{"type":"error","error":{"type":"invalid_request_error","message":"max_tokens: must be greater than 0"}}`,
			wantCode:   http.StatusBadRequest,
			wantCallsA: 1,
			wantCallsB: 0,
		},
		{
			name:       "400 policy refusal never retries",
			statusA:    http.StatusBadRequest,
			bodyA:      `{"type":"error","error":{"type":"invalid_request_error","code":"content_filter","message":"Output blocked by content filtering policy"}}`,
			wantCode:   http.StatusBadRequest,
			wantCallsA: 1,
			wantCallsB: 0,
		},
		{
			name:       "400 org disabled with billed usage never retries",
			statusA:    http.StatusBadRequest,
			headersA:   map[string]string{"X-Apiary-Usage": "in=12,out=4"},
			bodyA:      `{"type":"error","error":{"type":"invalid_request_error","message":"This organization has been disabled."}}`,
			wantCode:   http.StatusBadRequest,
			wantCallsA: 1,
			wantCallsB: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			runDir, err := os.MkdirTemp("/tmp", "claude-400-failover-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(runDir) })

			var callsA, callsB atomic.Int32
			startMockUnixWorker(t, runDir, "acc-a", func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				callsA.Add(1)
				for k, v := range tc.headersA {
					w.Header().Set(k, v)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.statusA)
				_, _ = w.Write([]byte(tc.bodyA))
			})
			startMockUnixWorker(t, runDir, "acc-b", func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				callsB.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-4-5","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":2}}`))
			})

			fwd, closeIdle := NewManagedUnixWorkerForwarder(runDir)
			defer func() {
				closeIdle("acc-a")
				closeIdle("acc-b")
			}()

			gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, fwd)
			gw.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
				return []scheduler.Seat{
					{AccountID: "acc-a", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 2, Quota5hUsedPct: 10, Quota7dUsedPct: 10},
					{AccountID: "acc-b", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 2, Quota5hUsedPct: 80, Quota7dUsedPct: 80},
				}, nil
			}

			mux := http.NewServeMux()
			gw.Register(mux)
			req := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-5","max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`))
			req.Header.Set("x-api-key", key)
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.wantCode, rec.Body.String())
			}
			if got := callsA.Load(); got != tc.wantCallsA {
				t.Fatalf("callsA = %d, want %d", got, tc.wantCallsA)
			}
			if got := callsB.Load(); got != tc.wantCallsB {
				t.Fatalf("callsB = %d, want %d", got, tc.wantCallsB)
			}
		})
	}
}

func TestCodexSubagentParentThreadAffinity(t *testing.T) {
	cases := []struct {
		name          string
		parentBody    string
		parentHeaders map[string]string
		childHeaders  map[string]string
	}{
		{
			name:       "parent carries only X-Codex-Turn-Metadata thread_id",
			parentBody: `{"model":"gpt-5.4","input":"parent task"}`,
			parentHeaders: map[string]string{
				"X-Codex-Turn-Metadata": `{"thread_id":"thr_only_123"}`,
			},
			childHeaders: map[string]string{
				"X-Codex-Turn-Metadata": `{"thread_id":"thr_child_1","parent_thread_id":"thr_only_123"}`,
			},
		},
		{
			name:       "parent carries distinct prompt_cache_key and thread_id",
			parentBody: `{"model":"gpt-5.4","prompt_cache_key":"pck_different_999","input":"parent task"}`,
			parentHeaders: map[string]string{
				"X-Codex-Turn-Metadata": `{"thread_id":"thr_distinct_456"}`,
			},
			childHeaders: map[string]string{
				"X-Codex-Parent-Thread-Id": "thr_distinct_456",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var picked []string
			preferB := false

			gw, key1, key2 := parityGateway(t, provider.ProviderCodex, func(_ context.Context, seat scheduler.Seat, _ *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
				mu.Lock()
				picked = append(picked, seat.AccountID)
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"id":     "resp_ok",
					"object": "response",
					"status": "completed",
					"model":  "gpt-5.4",
					"output": []any{},
				})
				return http.StatusOK, false
			})
			gw.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
				mu.Lock()
				pb := preferB
				mu.Unlock()
				if pb {
					return []scheduler.Seat{
						{AccountID: "codex-a", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 2, Quota5hUsedPct: 80, Quota7dUsedPct: 80},
						{AccountID: "codex-b", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 2, Quota5hUsedPct: 5, Quota7dUsedPct: 5},
					}, nil
				}
				return []scheduler.Seat{
					{AccountID: "codex-a", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 2, Quota5hUsedPct: 5, Quota7dUsedPct: 5},
					{AccountID: "codex-b", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 2, Quota5hUsedPct: 80, Quota7dUsedPct: 80},
				}, nil
			}

			mux := http.NewServeMux()
			gw.Register(mux)

			// 1. Parent turn routes to codex-a.
			parentReq := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(tc.parentBody))
			parentReq.Header.Set("Authorization", "Bearer "+key1)
			parentReq.Header.Set("Content-Type", "application/json")
			for k, v := range tc.parentHeaders {
				parentReq.Header.Set(k, v)
			}
			rec1 := httptest.NewRecorder()
			mux.ServeHTTP(rec1, parentReq)
			if rec1.Code != http.StatusOK {
				t.Fatalf("parent status = %d: %s", rec1.Code, rec1.Body.String())
			}

			// Flip seat preference so non-sticky traffic would go to codex-b.
			mu.Lock()
			preferB = true
			mu.Unlock()

			// 2. Same-key subagent must stick to codex-a via parent thread_id affinity.
			childReq := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","prompt_cache_key":"pck_child_unique","input":"subagent task"}`))
			childReq.Header.Set("Authorization", "Bearer "+key1)
			childReq.Header.Set("Content-Type", "application/json")
			for k, v := range tc.childHeaders {
				childReq.Header.Set(k, v)
			}
			rec2 := httptest.NewRecorder()
			mux.ServeHTTP(rec2, childReq)
			if rec2.Code != http.StatusOK {
				t.Fatalf("child status = %d: %s", rec2.Code, rec2.Body.String())
			}

			// 3. Different Gateway Key must NOT inherit key1's thread affinity -> lands on codex-b.
			otherReq := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","prompt_cache_key":"pck_other_key","input":"other key task"}`))
			otherReq.Header.Set("Authorization", "Bearer "+key2)
			otherReq.Header.Set("Content-Type", "application/json")
			for k, v := range tc.childHeaders {
				otherReq.Header.Set(k, v)
			}
			rec3 := httptest.NewRecorder()
			mux.ServeHTTP(rec3, otherReq)
			if rec3.Code != http.StatusOK {
				t.Fatalf("other key status = %d: %s", rec3.Code, rec3.Body.String())
			}

			mu.Lock()
			got := append([]string(nil), picked...)
			mu.Unlock()
			want := []string{"codex-a", "codex-a", "codex-b"}
			if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
				t.Fatalf("picked accounts = %v, want %v", got, want)
			}
		})
	}
}
