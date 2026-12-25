package grokbridge

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestShapeResponsesBody(t *testing.T) {
	in := []byte(`{
		"model": "grok-4.7",
		"tools": [
			{"type": "custom", "name": "apply_patch"},
			{"type": "web_search", "external_web_access": true},
			{
				"type": "namespace",
				"name": "collaboration",
				"tools": [
					{
						"type": "function",
						"name": "spawn_agent",
						"parameters": {
							"anyOf": [
								{"type": "object", "properties": {"task": {"type": "string"}, "id": {"type": "string"}}, "required": ["task", "id"]},
								{"type": "object", "properties": {"id": {"type": "string"}, "resume": {"type": "boolean"}}, "required": ["id"]}
							]
						}
					}
				]
			}
		],
		"tool_choice": {"type": "function", "namespace": "collaboration", "name": "spawn_agent"},
		"input": [
			{"type": "reasoning", "summary": [], "content": null},
			{"type": "agent_message", "author": "lead", "recipient": "worker", "content": [{"type": "input_text", "text": "run tests"}]}
		]
	}`)

	out := ShapeResponsesBody(in)
	var m map[string]any
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatal(err)
	}
	tools := m["tools"].([]any)
	if len(tools) != 2 {
		t.Fatalf("expected 2 kept tools (web_search + flattened function), got %d: %s", len(tools), string(out))
	}
	ws := tools[0].(map[string]any)
	if _, has := ws["external_web_access"]; has {
		t.Fatalf("external_web_access should be stripped: %s", string(out))
	}
	fn := tools[1].(map[string]any)
	if fn["name"] != "collaboration__spawn_agent" {
		t.Fatalf("expected flattened tool name, got %v", fn["name"])
	}
	params := fn["parameters"].(map[string]any)
	if params["type"] != "object" {
		t.Fatalf("expected folded object root, got %v", params)
	}
	if _, hasAny := params["anyOf"]; hasAny {
		t.Fatalf("anyOf should be removed after folding: %v", params)
	}
	tc := m["tool_choice"].(map[string]any)
	if tc["name"] != "collaboration__spawn_agent" {
		t.Fatalf("tool_choice name should be flattened: %v", tc)
	}

	input := m["input"].([]any)
	rs := input[0].(map[string]any)
	if _, hasContent := rs["content"]; hasContent {
		t.Fatalf("reasoning null content should be stripped: %v", rs)
	}
	msg := input[1].(map[string]any)
	if msg["type"] != "message" || msg["role"] != "user" {
		t.Fatalf("agent_message should convert to user message: %v", msg)
	}

	// Empty tools after filtering must drop tool_choice.
	emptyTools := ShapeResponsesBody([]byte(`{"model":"grok-4.7","tools":[{"type":"custom"}],"tool_choice":"required"}`))
	if strings.Contains(string(emptyTools), "tool_choice") {
		t.Fatalf("expected tool_choice dropped when no tools left: %s", string(emptyTools))
	}
}

func TestWorkerHandlerHeadersAndTransient401(t *testing.T) {
	volDir := t.TempDir()
	authJSON, _ := json.Marshal(map[string]Credential{
		"https://auth.x.ai": {
			Key:       "grok_key_123",
			Email:     "u@x.ai",
			ExpiresAt: time.Now().Add(time.Hour),
		},
	})
	if err := os.WriteFile(filepath.Join(volDir, "auth.json"), authJSON, 0o600); err != nil {
		t.Fatal(err)
	}

	var gotConvID, gotIdent string
	mode := "ok"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/responses":
			gotConvID = r.Header.Get("x-grok-conv-id")
			gotIdent = r.Header.Get("x-grok-client-identifier")
			if mode == "transient401" {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"error":"Authentication required"}`))
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"usage\":{\"input_tokens\":30,\"output_tokens\":12}}}\n\n"))
		case "/v1/billing":
			if r.URL.Query().Get("format") != "credits" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"config": map[string]any{
					"creditUsagePercent": 25.0,
					"currentPeriod": map[string]any{
						"type": "USAGE_PERIOD_TYPE_WEEKLY",
						"end":  "2026-12-10T00:00:00Z",
					},
					"onDemandCap":  map[string]any{"val": 100.0},
					"onDemandUsed": map[string]any{"val": 10.0},
				},
			})
		}
	}))
	defer srv.Close()

	cli := filepath.Join(t.TempDir(), "grok")
	if err := os.WriteFile(cli, []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	h := NewWorkerHandler(Config{
		GrokBin:    cli,
		VolumeDir:  volDir,
		BaseURL:    srv.URL + "/v1",
		HTTPClient: srv.Client(),
	})
	mux := http.NewServeMux()
	h.Register(mux)

	// 1. Normal SSE response
	req := httptest.NewRequest(http.MethodPost, "/v1/responses",
		bytes.NewBufferString(`{"model":"grok-4.7","stream":true,"prompt_cache_key":"conv_99","input":"hi"}`))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || gotConvID != "conv_99" || gotIdent != "grok-shell" {
		t.Fatalf("unexpected response: code=%d conv=%q ident=%q body=%s", rec.Code, gotConvID, gotIdent, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), ": apiary-usage in=30 out=12 cc=0 cr=0") {
		t.Fatalf("missing internal usage comment: %s", rec.Body.String())
	}

	// 2. Transient 401 ("Authentication required") maps to 503 Retry-After: 60
	mode = "transient401"
	req2 := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(`{"model":"grok-4.7","input":"hi"}`))
	rec2 := httptest.NewRecorder()
	mux.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusServiceUnavailable || rec2.Header().Get("Retry-After") != "60" {
		t.Fatalf("expected transient 401 -> 503 Retry-After:60, got %d %q", rec2.Code, rec2.Header().Get("Retry-After"))
	}

	// 3. Usage endpoint
	req3 := httptest.NewRequest(http.MethodGet, "/_internal/usage", nil)
	rec3 := httptest.NewRecorder()
	mux.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK || !strings.Contains(rec3.Body.String(), `"quota_7d_used_pct":25`) {
		t.Fatalf("unexpected usage: %d %s", rec3.Code, rec3.Body.String())
	}
}

func TestGrokMagpieParityP0AndP1(t *testing.T) {
	// P0 #6: ParseCredentialJSON skips cursor:: scopes even though they sort before https://auth.x.ai::.
	cred, err := ParseCredentialJSON([]byte(`{
		"cursor::session": {"key": "bad-cursor-tok", "email": "cursor@example.com"},
		"https://auth.x.ai::default": {"key": "good-grok-tok", "email": "grok@example.com"}
	}`))
	if err != nil || cred.Key != "good-grok-tok" {
		t.Fatalf("expected cursor:: skipped, got cred=%+v err=%v", cred, err)
	}

	// P0 #2: grokEarlyInvalidationSecs computes early threshold for unexpired token.
	early := grokEarlyInvalidationSecs(&Credential{
		Key:       "tok",
		ExpiresAt: time.Now().Add(20 * time.Minute),
	}, time.Now())
	if early < 1200 {
		t.Fatalf("expected early invalidation >= 1200s for 20m remaining, got %d", early)
	}

	// P0 #4 & #5 & P1 #6 & #8: include stripping, item IDs, nested function.parameters + #/definitions/ + anyOf prop merge + autoXSearch.
	shaped := ShapeResponsesBodyWithOptions([]byte(`{
		"model": "grok-4.7",
		"include": ["output.encrypted_content"],
		"tools": [{
			"type": "function",
			"function": {
				"name": "do_thing",
				"parameters": {
					"definitions": {
						"A": {"type": "object", "properties": {"x": {"type": "string"}}, "required": ["x"]},
						"B": {"type": "object", "properties": {"x": {"type": "integer"}}, "required": ["x"]}
					},
					"anyOf": [{"$ref": "#/definitions/A"}, {"$ref": "#/definitions/B"}]
				}
			}
		}],
		"input": [
			{"type": "custom_tool_call", "call_id": "call_99", "name": "apply_patch", "input": "diff"},
			{"type": "tool_search_call", "call_id": "search_1"},
			{"type": "tool_search_output", "call_id": "search_1", "output": "ok"}
		]
	}`), true)

	var out map[string]any
	if err := json.Unmarshal(shaped, &out); err != nil {
		t.Fatalf("unmarshal shaped: %v", err)
	}
	if _, hasInc := out["include"]; hasInc {
		t.Fatalf("expected emptied include deleted, got %v", out["include"])
	}
	tools := out["tools"].([]any)
	if len(tools) != 2 || tools[1].(map[string]any)["type"] != "x_search" {
		t.Fatalf("expected x_search injected alongside function tool, got %#v", tools)
	}
	fnParams := tools[0].(map[string]any)["function"].(map[string]any)["parameters"].(map[string]any)
	xProp := fnParams["properties"].(map[string]any)["x"].(map[string]any)
	if alts, ok := xProp["anyOf"].([]any); !ok || len(alts) != 2 {
		t.Fatalf("expected conflicting anyOf branch property merged into anyOf, got %#v", xProp)
	}
	input := out["input"].([]any)
	if input[0].(map[string]any)["id"] != "ctc_call_99" ||
		input[1].(map[string]any)["id"] != "tsc_search_1" ||
		input[2].(map[string]any)["id"] != "tso_search_1" {
		t.Fatalf("unexpected synthesized item IDs: %#v", input)
	}

	// P0 #1 & #3 & P1 #2: x-xai-token-auth header, @500k model rewrite + override headers, 429 Retry-After passthrough & virtual usage window.
	var gotTokenAuth, gotOverride, gotCtxWin, gotBodyModel string
	mode := "ok"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTokenAuth = r.Header.Get("x-xai-token-auth")
		if r.URL.Path == "/v1/billing" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"config":{"creditUsagePercent":0,"billingPeriodEnd":"2026-12-20T00:00:00Z"}}`))
			return
		}
		if mode == "429" {
			w.Header().Set("Retry-After", "120")
			w.Header().Set("x-ratelimit-remaining", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":"rate limited"}`))
			return
		}
		gotOverride = r.Header.Get("x-grok-model-override")
		gotCtxWin = r.Header.Get("x-grok-context-window")
		var bm map[string]any
		_ = json.NewDecoder(r.Body).Decode(&bm)
		gotBodyModel, _ = bm["model"].(string)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"resp_1","output":[]}`))
	}))
	defer srv.Close()

	volDir := t.TempDir()
	authJSON := `{"https://auth.x.ai::default":{"key":"tok_x","email":"u@example.com","expires_at":"` + time.Now().Add(time.Hour).UTC().Format(time.RFC3339) + `"}}`
	if err := os.WriteFile(filepath.Join(volDir, "auth.json"), []byte(authJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	h := NewWorkerHandler(Config{VolumeDir: volDir, BaseURL: srv.URL + "/v1", HTTPClient: srv.Client()})
	mux := http.NewServeMux()
	h.Register(mux)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(`{"model":"grok-4.7@500k","input":"hi"}`)))
	if rec.Code != http.StatusOK || gotTokenAuth != "xai-grok-cli" || gotOverride != "grok-4.7" || gotCtxWin != "500000" || gotBodyModel != "grok-4.7" {
		t.Fatalf("unexpected @500k handling: code=%d tokenAuth=%q override=%q win=%q bodyModel=%q", rec.Code, gotTokenAuth, gotOverride, gotCtxWin, gotBodyModel)
	}

	mode = "429"
	rec429 := httptest.NewRecorder()
	mux.ServeHTTP(rec429, httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(`{"model":"grok-4.7","input":"hi"}`)))
	if rec429.Code != http.StatusTooManyRequests || rec429.Header().Get("Retry-After") != "120" || rec429.Header().Get("x-ratelimit-remaining") != "0" {
		t.Fatalf("expected 429 headers forwarded, got code=%d ra=%q rl=%q", rec429.Code, rec429.Header().Get("Retry-After"), rec429.Header().Get("x-ratelimit-remaining"))
	}

	recUsage := httptest.NewRecorder()
	mux.ServeHTTP(recUsage, httptest.NewRequest(http.MethodGet, "/_internal/usage", nil))
	if recUsage.Code != http.StatusOK || !strings.Contains(recUsage.Body.String(), `"quota_5h_used_pct":100`) {
		t.Fatalf("expected virtual 100%% rate-limit window after 429, got %d %s", recUsage.Code, recUsage.Body.String())
	}

	// Review fix #3: 2xx response clears virtual rate-limit window, and epoch-ms x-ratelimit-reset does not overflow.
	mode = "ok"
	recOK := httptest.NewRecorder()
	mux.ServeHTTP(recOK, httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewBufferString(`{"model":"grok-4.7","input":"hi"}`)))
	if recOK.Code != http.StatusOK || gotOverride != "grok-4.7" || gotCtxWin != "" {
		t.Fatalf("expected x-grok-model-override on non-@window model, got code=%d ov=%q win=%q", recOK.Code, gotOverride, gotCtxWin)
	}
	recUsageCleared := httptest.NewRecorder()
	mux.ServeHTTP(recUsageCleared, httptest.NewRequest(http.MethodGet, "/_internal/usage", nil))
	if !strings.Contains(recUsageCleared.Body.String(), `"quota_5h_used_pct":0`) {
		t.Fatalf("expected 2xx to clear virtual 429 window, got %s", recUsageCleared.Body.String())
	}

	// Review fix #2: autoXSearch must NOT inject on object tool_choice or plain-text requests with no tools.
	noTools := ShapeResponsesBodyWithOptions([]byte(`{"model":"grok-4.7","input":"hi"}`), true)
	if strings.Contains(string(noTools), "x_search") {
		t.Fatalf("autoXSearch must not inject on plain-text request without tools: %s", string(noTools))
	}
	objTC := ShapeResponsesBodyWithOptions([]byte(`{"model":"grok-4.7","tools":[{"type":"function","name":"f"}],"tool_choice":{"type":"function","name":"f"},"input":"hi"}`), true)
	if strings.Contains(string(objTC), "x_search") {
		t.Fatalf("autoXSearch must not inject when tool_choice is an object: %s", string(objTC))
	}
	emptyObjTC := ShapeResponsesBodyWithOptions([]byte(`{"model":"grok-4.7","tools":[{"type":"function","name":"f","parameters":{"type":"OBJECT","properties":{"n":{"type":"INTEGER","maxItems":"12"}}}}],"tool_choice":{},"input":"hi"}`), true)
	if strings.Contains(string(emptyObjTC), "x_search") {
		t.Fatalf("autoXSearch must not inject when original tool_choice is empty object {}: %s", string(emptyObjTC))
	}
	if strings.Contains(string(emptyObjTC), `"tool_choice"`) || strings.Contains(string(emptyObjTC), `"INTEGER"`) || strings.Contains(string(emptyObjTC), `"12"`) {
		t.Fatalf("expected empty tool_choice dropped and Gemini schema normalized: %s", string(emptyObjTC))
	}

	// Review fix #3b: epoch-ms x-ratelimit-reset parses cleanly within 24h cap.
	hdrMs := http.Header{}
	hdrMs.Set("x-ratelimit-reset", strconv.FormatInt(time.Now().Add(90*time.Second).UnixMilli(), 10))
	h.recordRateLimit(hdrMs)
	if time.Until(h.rateLimitedUntil) > 2*time.Minute || time.Until(h.rateLimitedUntil) < 30*time.Second {
		t.Fatalf("unexpected epoch-ms reset duration: %v", time.Until(h.rateLimitedUntil))
	}
}
