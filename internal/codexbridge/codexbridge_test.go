package codexbridge

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func makeFakeJWT(claims map[string]any) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none"}`))
	b, _ := json.Marshal(claims)
	return hdr + "." + base64.RawURLEncoding.EncodeToString(b) + ".sig"
}

func TestDeviceAuthFlowAndCredentialPersistence(t *testing.T) {
	var pollCount atomic.Int32
	idTok := makeFakeJWT(map[string]any{
		"email": "codex@example.com",
		"exp":   time.Now().Add(2 * time.Hour).Unix(),
		"https://api.openai.com/auth": map[string]any{
			"chatgpt_account_id": "acct_123",
			"chatgpt_plan_type":  "pro",
		},
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("originator") != "codex_cli_rs" {
			t.Errorf("missing codex originator header on %s", r.URL.Path)
		}
		switch r.URL.Path {
		case "/api/accounts/deviceauth/usercode":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"device_auth_id": "da_99",
				"user_code":      "ABCD-1234",
				"interval":       "1",
			})
		case "/api/accounts/deviceauth/token":
			if pollCount.Add(1) == 1 {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"authorization_code": "auth_code_xyz",
				"code_verifier":      "verif_xyz",
			})
		case "/oauth/token":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "at_live_1",
				"refresh_token": "rt_live_1",
				"id_token":      idTok,
				"expires_in":    3600,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	volDir := t.TempDir()
	cfg := Config{
		VolumeDir:  volDir,
		IssuerURL:  srv.URL,
		HTTPClient: srv.Client(),
	}
	ch, err := StartDeviceAuth(context.Background(), cfg)
	if err != nil {
		t.Fatalf("StartDeviceAuth: %v", err)
	}
	if ch.UserCode != "ABCD-1234" || !strings.HasSuffix(ch.VerificationURL, "/codex/device") {
		t.Fatalf("unexpected challenge: %+v", ch)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	creds, err := PollDeviceAuth(ctx, cfg, ch)
	if err != nil {
		t.Fatalf("PollDeviceAuth: %v", err)
	}
	if creds.AccountID != "acct_123" || creds.Email != "codex@example.com" || creds.Plan != "pro" {
		t.Fatalf("unexpected parsed creds: %+v", creds)
	}

	loaded, err := LoadCredentials(volDir)
	if err != nil || loaded.AccessToken != "at_live_1" {
		t.Fatalf("LoadCredentials failed: %v %+v", err, loaded)
	}
}

func TestWorkerHandlerResponsesSSEAndQuota(t *testing.T) {
	var refreshCalls atomic.Int32
	var gotSessionID, gotThreadID, gotAccountID string
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth/token":
			refreshCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "at_refreshed",
				"refresh_token": "rt_2",
				"expires_in":    3600,
			})
		case "/backend-api/wham/usage":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"rate_limit": map[string]any{
					"primary_window":   map[string]any{"used_percent": 42.5, "limit_window_seconds": 18000, "reset_after_seconds": 3600},
					"secondary_window": map[string]any{"used_percent": 15.0, "limit_window_seconds": 604800, "reset_after_seconds": 86400},
				},
				"credits": map[string]any{"has_credits": true, "unlimited": false, "balance": "12.50"},
			})
		case "/backend-api/codex/responses":
			mu.Lock()
			gotSessionID = r.Header.Get("session-id")
			gotThreadID = r.Header.Get("thread-id")
			gotAccountID = r.Header.Get("chatgpt-account-id")
			mu.Unlock()
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("X-Codex-Primary-Used-Percent", "55.5")
			w.Header().Set("X-Codex-Primary-Window-Minutes", "300")
			w.Header().Set("X-Codex-Primary-Reset-After-Seconds", "1800")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(strings.Join([]string{
				"event: codex.rate_limits",
				`data: {"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":56.0,"limit_window_seconds":18000,"reset_after_seconds":1790}}}`,
				"",
				"event: response.output_text.delta",
				`data: {"type":"response.output_text.delta","delta":"hello"}`,
				"",
				"event: response.completed",
				`data: {"type":"response.completed","response":{"id":"resp_1","object":"response","status":"completed","output_text":"hello","usage":{"input_tokens":50,"output_tokens":10,"input_tokens_details":{"cached_tokens":25}}}}`,
				"",
			}, "\n")))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	volDir := t.TempDir()
	// Save an expired token so TokenManager proactively refreshes it.
	if err := SaveCredentials(volDir, &Credentials{
		AccessToken:  "at_expired",
		RefreshToken: "rt_1",
		AccountID:    "acct_abc",
		ExpiresAt:    time.Now().Add(-1 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}

	h := NewWorkerHandler(Config{
		VolumeDir:    volDir,
		IssuerURL:    srv.URL,
		CodexBaseURL: srv.URL + "/backend-api/codex",
		HTTPClient:   srv.Client(),
	})
	mux := http.NewServeMux()
	h.Register(mux)

	// 1. Streaming /v1/responses
	req := httptest.NewRequest(http.MethodPost, "/v1/responses",
		bytes.NewBufferString(`{"model":"gpt-5.4","stream":true,"prompt_cache_key":"sess_777","input":"hi"}`))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d %s", rec.Code, rec.Body.String())
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("expected 1 proactive token refresh, got %d", refreshCalls.Load())
	}
	if gotSessionID != "sess_777" || gotThreadID != "sess_777" || gotAccountID != "acct_abc" {
		t.Fatalf("unexpected codex headers: sid=%q tid=%q aid=%q", gotSessionID, gotThreadID, gotAccountID)
	}
	if !strings.Contains(rec.Header().Get("X-Apiary-Quota"), `"quota_5h_used_pct":55.5`) {
		t.Fatalf("expected X-Apiary-Quota header, got %q", rec.Header().Get("X-Apiary-Quota"))
	}
	body := rec.Body.String()
	if !strings.Contains(body, ": apiary-quota ") || !strings.Contains(body, ": apiary-usage in=50 out=10 cc=0 cr=25") {
		t.Fatalf("missing internal quota/usage comments in SSE:\n%s", body)
	}

	// 2. Non-streaming /v1/responses aggregates response.completed
	req2 := httptest.NewRequest(http.MethodPost, "/v1/responses",
		bytes.NewBufferString(`{"model":"gpt-5.4","stream":false,"input":"hi"}`))
	rec2 := httptest.NewRecorder()
	mux.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), `"output_text":"hello"`) {
		t.Fatalf("non-streaming aggregation failed: %d %s", rec2.Code, rec2.Body.String())
	}

	// 3. /_internal/usage queries /backend-api/wham/usage
	req3 := httptest.NewRequest(http.MethodGet, "/_internal/usage", nil)
	rec3 := httptest.NewRecorder()
	mux.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK || !strings.Contains(rec3.Body.String(), `"quota_5h_used_pct":42.5`) || !strings.Contains(rec3.Body.String(), `"credits_balance":"12.50"`) {
		t.Fatalf("unexpected usage response: %d %s", rec3.Code, rec3.Body.String())
	}
}

func TestPrepareResponsesBodyNormalizesInputAndDropsUnsupportedFields(t *testing.T) {
	h := NewWorkerHandler(Config{VolumeDir: t.TempDir()})
	h.basePrompts["gpt-6-luna"] = "base"

	// 1. String input -> message list, unsupported fields & hosted tools stripped.
	raw := []byte(`{"model":"gpt-6-luna","input":"hello","temperature":0.2,"max_output_tokens":1024,"metadata":{"k":"v"},"tools":[{"type":"file_search"},{"type":"function","name":"get_weather"}]}`)
	out, _, _, err := h.prepareResponsesBody(context.Background(), raw)
	if err != nil {
		t.Fatalf("prepareResponsesBody string: %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	for _, dropped := range []string{"temperature", "max_output_tokens", "metadata"} {
		if _, exists := m[dropped]; exists {
			t.Fatalf("expected %q to be dropped, got %s", dropped, string(out))
		}
	}
	inp, ok := m["input"].([]any)
	if !ok || len(inp) != 1 {
		t.Fatalf("expected input to be a 1-item list, got %T %v", m["input"], m["input"])
	}
	msg, _ := inp[0].(map[string]any)
	if msg["type"] != "message" || msg["role"] != "user" {
		t.Fatalf("unexpected normalized message: %v", msg)
	}
	tools, _ := m["tools"].([]any)
	if len(tools) != 1 {
		t.Fatalf("expected hosted file_search tool to be filtered out, got %v", tools)
	}

	// 2. List input rewrites role=system -> developer.
	raw2 := []byte(`{"model":"gpt-6-luna","input":[{"role":"system","content":"be brief"},{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}]}`)
	out2, _, _, err := h.prepareResponsesBody(context.Background(), raw2)
	if err != nil {
		t.Fatalf("prepareResponsesBody list: %v", err)
	}
	if !strings.Contains(string(out2), `"role":"developer"`) || strings.Contains(string(out2), `"role":"system"`) {
		t.Fatalf("expected system role to be rewritten to developer: %s", string(out2))
	}
}

func TestParseCodexLimitHeadersPreservesPrimary7dOverEmptySecondary(t *testing.T) {
	now := time.Date(2026, 12, 8, 3, 42, 0, 0, time.UTC)
	hdr := http.Header{}
	hdr.Set("X-Codex-Primary-Used-Percent", "87")
	hdr.Set("X-Codex-Primary-Window-Minutes", "10080")
	hdr.Set("X-Codex-Primary-Reset-After-Seconds", "180000")
	// Placeholder secondary header with 0% and no window/reset must not wipe the 7d primary!
	hdr.Set("X-Codex-Secondary-Used-Percent", "0")

	rep := ParseCodexLimitHeaders(hdr, now)
	if rep == nil {
		t.Fatal("expected non-nil usage report")
	}
	if rep.UsageScope != "passive" {
		t.Fatalf("expected passive scope, got %q", rep.UsageScope)
	}
	if rep.Quota7dUsedPct != 87 || rep.Reset7dAt == "" {
		t.Fatalf("expected 7d=87 with non-empty reset_7d_at, got %.1f %q", rep.Quota7dUsedPct, rep.Reset7dAt)
	}
}
