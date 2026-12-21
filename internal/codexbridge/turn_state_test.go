package codexbridge

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestCodexTurnStateScopeAndMetadata(t *testing.T) {
	const nested = `{"x-codex-turn-metadata":"{\"thread_id\":\"thread\",\"turn_id\":\"one\"}"}`
	const projected = `{"thread_id":"thread","turn_id":"one"}`
	const header = `{"thread_id":"thread","turn_id":"one"}`
	const explicit = `{"x-codex-turn-state":"state-1"}`
	for _, socket := range []bool{false, true} {
		t.Run(fmt.Sprintf("socket=%v", socket), func(t *testing.T) {
			seen := make(chan string, 16)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				const reply = `{"type":"response.completed","response":{"id":"resp_routing","output":[{"type":"message","role":"assistant","content":"answer"}]}}`
				if websocket.IsWebSocketUpgrade(r) {
					if !socket {
						w.WriteHeader(http.StatusUpgradeRequired)
						return
					}
					up := websocket.Upgrader{}
					c, err := up.Upgrade(w, r, nil)
					if err != nil {
						t.Error(err)
						return
					}
					defer c.Close()
					for {
						var q struct {
							Meta map[string]any `json:"client_metadata"`
						}
						if c.ReadJSON(&q) != nil {
							return
						}
						state, _ := q.Meta["x-codex-turn-state"].(string)
						seen <- state
						if r.Header.Get("Session-Id") == "bootstrap" {
							c.WriteMessage(websocket.TextMessage, []byte(`{"type":"codex.response.metadata","headers":{"x-codex-turn-state":"state-1"}}`))
						}
						c.WriteMessage(websocket.TextMessage, []byte(reply))
					}
				}
				if socket {
					t.Error("unexpected HTTP fallback")
				}
				seen <- r.Header.Get("X-Codex-Turn-State")
				raw, _ := io.ReadAll(r.Body)
				if strings.Contains(string(raw), "x-codex-turn-state") {
					t.Errorf("HTTP body retained client turn state: %s", raw)
				}
				if r.Header.Get("Session-Id") == "bootstrap" {
					w.Header().Set("X-Codex-Turn-State", "state-1")
				}
				fmt.Fprint(w, "data: "+reply+"\n\n")
			}))
			defer srv.Close()
			h := socketWorker(t, srv)
			h.basePrompts["gpt-5"] = "base"
			for _, tc := range []struct{ scope, cacheKey, bodyMeta, headerMeta, headerState, want string }{
				{"a", "bootstrap", nested, "", "", ""},
				{"a", "chat", projected, "", "", "state-1"},
				{"a", "chat", `{}`, header, "", "state-1"},
				{"a", "chat", `{"x-codex-turn-metadata":{"thread_id":"thread","turn_id":"one"}}`, "", "", "state-1"},
				{"a", "bootstrap", `{}`, "", "", ""},
				{"a", "bootstrap", `{"thread_id":"other","turn_id":"one"}`, "", "", ""},
				{"a", "bootstrap", `{"thread_id":"thread","turn_id":"two"}`, "", "", ""},
				{"a", "chat", explicit, "", "", "state-1"},
				{"b", "chat", projected, "", "", ""},
				{"b", "chat", explicit, "", "", ""},
				{"b", "chat", `{}`, "", "state-1", ""},
			} {
				raw := fmt.Sprintf(`{"model":"gpt-5","input":"question","prompt_cache_key":%q,"client_metadata":%s}`, tc.cacheKey, tc.bodyMeta)
				req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(raw))
				req.Header.Set("X-Apiary-Gateway-Key-Id", tc.scope)
				req.Header.Set("X-Codex-Turn-Metadata", tc.headerMeta)
				req.Header.Set("X-Codex-Turn-State", tc.headerState)
				rec := httptest.NewRecorder()
				h.handleResponses(rec, req)
				if rec.Code != 200 {
					t.Fatal(rec.Code, rec.Body.String())
				}
				select {
				case got := <-seen:
					if got != tc.want {
						t.Errorf("%+v got state %q", tc, got)
					}
				default:
					t.Fatal("missing upstream request")
				}
			}
		})
	}
}

func TestCodexTurnStateCacheBoundAndExpiry(t *testing.T) {
	var c codexTurnCache
	now := time.Now()
	for i := range codexTurnStateMaxEntries + 1 {
		c.put("a", fmt.Sprint(i), "state", now.Add(time.Duration(i)))
	}
	if len(c) != codexTurnStateMaxEntries || c.get("a", "0", now) != "" || c.get("a", "1", now) != "state" || c.get("a", "1", now.Add(codexTurnStateTTL+time.Second)) != "" {
		t.Fatal("unexpected cache bound or expiry")
	}
}

func TestCodexClientVersionFloor(t *testing.T) {
	for _, tc := range []struct{ client, want string }{
		{"0.150.0", "0.172.3"},
		{"unknown", "0.172.3"},
		{"v0.180.0-alpha.1", "0.180.0"},
	} {
		t.Run(tc.client, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("version") != tc.want || !strings.Contains(r.UserAgent(), "/"+tc.want+" ") {
					t.Errorf("%s version %q User-Agent %q", r.Method, r.Header.Get("version"), r.UserAgent())
				}
				if websocket.IsWebSocketUpgrade(r) {
					w.WriteHeader(http.StatusUpgradeRequired)
				}
			}))
			defer srv.Close()
			h := socketWorker(t, srv)
			h.cfg.CodexVersion = "0.172.3"
			resp, err := h.doUpstream(t.Context(), "a", []byte(`{"stream":true,"input":[]}`), "", "", "", http.Header{"Version": {tc.client}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
		})
	}
}

func TestCodexLiteHeadersAndAgentSockets(t *testing.T) {
	const (
		turn     = `{"thread_id":"thread","turn_id":"one"}`
		lite     = "X-OpenAI-Internal-Codex-Responses-Lite"
		response = `{"type":"response.completed","response":{"id":"resp_1","output":[{"type":"message","role":"assistant","content":"answer"}]}}`
	)
	for _, socket := range []bool{true, false} {
		t.Run(fmt.Sprintf("socket=%v", socket), func(t *testing.T) {
			seen := make(chan string, 8)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Codex-Turn-Metadata") != turn || r.Header.Get("X-OpenAI-Actor-Authorization") != "" || r.Header.Get("X-Codex-Turn-State") != "" {
					t.Error("unexpected Codex metadata")
				}
				agent := r.Header.Get("X-OpenAI-Subagent") + "/" + r.Header.Get("X-Codex-Parent-Thread-Id")
				if !websocket.IsWebSocketUpgrade(r) {
					if socket || r.Header.Get(lite) != "true" {
						t.Error("unexpected HTTP fallback or missing Lite header")
					}
					seen <- agent
					fmt.Fprint(w, "data: "+response+"\n\n")
					return
				}
				if r.Header.Get(lite) != "" {
					t.Error("Lite belongs in the socket message")
				}
				if !socket {
					w.WriteHeader(http.StatusUpgradeRequired)
					return
				}
				up := websocket.Upgrader{}
				c, err := up.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer c.Close()
				for {
					var q struct {
						Meta map[string]any `json:"client_metadata"`
					}
					if c.ReadJSON(&q) != nil {
						return
					}
					if q.Meta["ws_request_header_x_openai_internal_codex_responses_lite"] != "true" || q.Meta["extra"] != "keep" {
						t.Errorf("missing or replaced metadata: %v", q.Meta)
					}
					seen <- agent
					if c.WriteMessage(websocket.TextMessage, []byte(response)) != nil {
						return
					}
				}
			}))
			defer srv.Close()
			h := socketWorker(t, srv)
			for i, want := range []string{"review/lead", "guardian/lead", "guardian/other"} {
				agent, parent, _ := strings.Cut(want, "/")
				meta := `{"extra":"keep"}`
				if i == 2 {
					meta = `{"extra":"keep","ws_request_header_x_openai_internal_codex_responses_lite":"true"}`
				}
				raw := `{"model":"gpt-5","input":"hi","prompt_cache_key":"same","reasoning":{"context":"all_turns"},"client_metadata":` + meta + `}`
				req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(raw))
				req.Header.Set("X-Codex-Turn-Metadata", turn)
				req.Header.Set("X-OpenAI-Subagent", agent)
				req.Header.Set("X-Codex-Parent-Thread-Id", parent)
				req.Header.Set("X-OpenAI-Actor-Authorization", "unrelated")
				req.Header.Set("X-Codex-Turn-State", "unknown")
				if i != 2 {
					req.Header.Set(lite, "true")
				}
				rec := httptest.NewRecorder()
				h.handleResponses(rec, req)
				if rec.Code != 200 || len(seen) != 1 || <-seen != want {
					t.Fatalf("wrong route for %s: %d %s", want, rec.Code, rec.Body)
				}
			}
		})
	}
}

func TestCallKindForAuxiliaryCompactions(t *testing.T) {
	for _, tc := range []struct{ header, value, body, want string }{
		{"X-OpenAI-Subagent", "review", `{"client_metadata":{"thread_source":"guardian"}}`, "review"},
		{"X-OpenAI-Memgen-Request", "true", `{}`, "memgen"},
		{"X-Codex-Turn-Metadata", `{"thread_source":"thread_title"}`, `{}`, "thread_title"},
		{"X-Codex-Turn-Metadata", `{"thread_source":"thread_title"}`, `{"client_metadata":{"x-codex-turn-metadata":"{\"thread_source\":\"guardian_review\"}"}}`, "guardian_review"},
		{"", "", `{"client_metadata":{"x-codex-turn-metadata":{"thread_source":"thread_summary"}}}`, "thread_summary"},
		{"", "", `{"client_metadata":{"thread_source":"collab_spawn"}}`, "collab_spawn"},
	} {
		h := make(http.Header)
		if tc.header != "" {
			h.Set(tc.header, tc.value)
		}
		if got := CallKind(h, []byte(tc.body)); got != tc.want {
			t.Errorf("%s %s: got %q, want %q", tc.header, tc.body, got, tc.want)
		}
	}
}

func TestCodexLiteForcesParallelToolCallsFalse(t *testing.T) {
	h := &WorkerHandler{basePrompts: map[string]string{"gpt-6-luna": "base"}, modelsFetched: time.Now()}
	cases := []struct {
		name           string
		body           string
		liteFromHeader bool
		wantParallel   bool
	}{
		{
			name:           "lite header with omitted parallel_tool_calls",
			body:           `{"model":"gpt-6-luna","input":"hi"}`,
			liteFromHeader: true,
			wantParallel:   false,
		},
		{
			name:           "lite header overrides explicit parallel_tool_calls true",
			body:           `{"model":"gpt-6-luna","input":"hi","parallel_tool_calls":true}`,
			liteFromHeader: true,
			wantParallel:   false,
		},
		{
			name:           "lite metadata string forces false",
			body:           `{"model":"gpt-6-luna","input":"hi","parallel_tool_calls":true,"client_metadata":{"ws_request_header_x_openai_internal_codex_responses_lite":"true"}}`,
			liteFromHeader: false,
			wantParallel:   false,
		},
		{
			name:           "lite metadata bool forces false",
			body:           `{"model":"gpt-6-luna","input":"hi","client_metadata":{"ws_request_header_x_openai_internal_codex_responses_lite":true}}`,
			liteFromHeader: false,
			wantParallel:   false,
		},
		{
			name:           "body-only additional_tools without lite header keeps default true",
			body:           `{"model":"gpt-6-luna","input":"hi","reasoning":{"context":"all_turns"}}`,
			liteFromHeader: false,
			wantParallel:   true,
		},
		{
			name:           "regular non-lite defaults to true when omitted",
			body:           `{"model":"gpt-6-luna","input":"hi"}`,
			liteFromHeader: false,
			wantParallel:   true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, err := h.prepareResponsesRequestWithLite(t.Context(), "", []byte(tc.body), tc.liteFromHeader)
			if err != nil {
				t.Fatalf("prepareResponsesRequest: %v", err)
			}
			var got map[string]any
			if err := json.Unmarshal(p.body, &got); err != nil {
				t.Fatalf("unmarshal body: %v", err)
			}
			v, ok := got["parallel_tool_calls"].(bool)
			if !ok || v != tc.wantParallel {
				t.Fatalf("parallel_tool_calls = %#v (ok=%v), want %v; body=%s", got["parallel_tool_calls"], ok, tc.wantParallel, p.body)
			}
		})
	}
}
