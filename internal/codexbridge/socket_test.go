package codexbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestCodexUpstreamSocket(t *testing.T) {
	type request struct {
		Type     string
		Input    []any
		Previous string `json:"previous_response_id"`
	}
	calls := make(chan request, 8)
	var connections atomic.Int32
	var posts atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			posts.Add(1)
			fmt.Fprint(w, "http fallback")
			return
		}
		if r.Header.Get("Session-Id") == "no-socket" {
			w.WriteHeader(426)
			return
		}
		if r.Header.Get("OpenAI-Beta") != "responses_websockets=2026-02-06" {
			t.Errorf("wrong WS protocol")
		}
		up := websocket.Upgrader{}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		connections.Add(1)
		for {
			var q request
			if c.ReadJSON(&q) != nil {
				return
			}
			calls <- q
			if r.Header.Get("Session-Id") == "disconnect" {
				return
			}
			if c.WriteMessage(websocket.TextMessage, []byte(`{"type":"responsesapi.websocket_timing"}`)) != nil {
				return
			}
			if c.WriteJSON(map[string]any{"type": "response.created", "response": map[string]any{"previous_response_id": q.Previous}}) != nil {
				return
			}
			if c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.output_item.done","output_index":0,"item":{"id":"msg_server","status":"completed","type":"message","role":"assistant","metadata":{"turn_id":"t1"},"annotations":[],"logprobs":null,"content":"hi"}}`)) != nil {
				return
			}
			if c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp_one","output":[]}}`)) != nil {
				return
			}
		}
	}))
	defer upstream.Close()
	h := socketWorker(t, upstream)
	send := func(session, scope, input string) request {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		body := []byte(`{"stream":true,"model":"gpt-5","input":` + input + `}`)
		resp, err := h.doUpstream(ctx, scope, body, session, session, "", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if (session == "no-socket" || session == "disconnect") && string(b) == "http fallback" {
			return request{}
		}
		if !strings.Contains(string(b), "event: response.completed\ndata: ") || strings.Contains(string(b), "websocket_timing") {
			t.Fatalf("missing completion %q", b)
		}
		select {
		case got := <-calls:
			return got
		default:
			t.Fatal("no create")
			return request{}
		}
	}
	first := `[{"role":"user","content":"question"}]`
	second := `[{"role":"user","content":"question","internal_chat_message_metadata_passthrough":{"turn_id":"temp"}},{"type":"message","role":"assistant","phase":"final_answer","content":"hi"},{"role":"user","content":"more"}]`
	if got := send("thread", "a", first); got.Type != "response.create" || got.Previous != "" || len(got.Input) != 1 {
		t.Fatal(got)
	}
	if got := send("thread", "a", second); got.Previous != "resp_one" || len(got.Input) != 1 || connections.Load() != 1 {
		t.Fatal(got, connections.Load())
	}
	if got := send("thread", "a", first); got.Previous != "" || len(got.Input) != 1 {
		t.Fatal(got)
	}
	if got := send("thread", "b", second); got.Previous != "" || len(got.Input) != 3 || got.Input[0].(map[string]any)["internal_chat_message_metadata_passthrough"] == nil || connections.Load() != 2 {
		t.Fatal(got, connections.Load())
	}
	send("disconnect", "c", first)
	send("no-socket", "b", first)
	if posts.Load() != 2 || connections.Load() != 3 {
		t.Fatal(posts.Load())
	}
}

func TestIncompleteAggregatesToJSON(t *testing.T) {
	h := NewWorkerHandler(Config{})
	rec := httptest.NewRecorder()
	resp := &http.Response{Body: io.NopCloser(strings.NewReader(`data: {"type":"response.incomplete","response":{"status":"incomplete","output":[]}}

`))}
	h.aggregateSSEToJSON(rec, resp, func([]byte) { t.Error("saved incomplete response") })
	var result struct{ Status string }
	if json.Unmarshal(rec.Body.Bytes(), &result) != nil || result.Status != "incomplete" || rec.Code != 200 {
		t.Fatal(rec.Body.String())
	}
}

func socketWorker(t *testing.T, server *httptest.Server) *WorkerHandler {
	t.Helper()
	dir := t.TempDir()
	seedCodexAuth(t, dir)
	h := NewWorkerHandler(Config{VolumeDir: dir, HTTPClient: server.Client(), CodexBaseURL: server.URL})
	t.Cleanup(h.Close)
	return h
}

func testUpstream(t *testing.T, h *WorkerHandler, input string) (int, http.Header, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	raw := []byte(`{"stream":true,"model":"gpt-5","input":` + input + `}`)
	resp, err := h.doUpstream(ctx, "caller", raw, "chat", "chat", "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, string(b)
}

func TestSocketHandshakeCooldown(t *testing.T) {
	for _, status := range []int{0, 200, 400, 401, 403, 404, 405, 426, 429, 500, 501, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var handshakes atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if websocket.IsWebSocketUpgrade(r) {
					handshakes.Add(1)
					if status == 0 {
						c, _, err := w.(http.Hijacker).Hijack()
						if err == nil {
							c.Close()
						}
						return
					}
					w.WriteHeader(status)
					return
				}
				b, _ := io.ReadAll(r.Body)
				if r.Method != "POST" || !strings.Contains(string(b), `"content":"hello"`) || strings.Contains(string(b), "response.create") || r.Header.Get("OpenAI-Beta") != "" {
					t.Errorf("bad HTTP fallback %s (OpenAI-Beta=%q): %s", r.Method, r.Header.Get("OpenAI-Beta"), b)
				}
				fmt.Fprint(w, "http reply")
			}))
			defer srv.Close()
			h := socketWorker(t, srv)
			for range 2 {
				_, _, body := testUpstream(t, h, `[{"role":"user","content":"hello"}]`)
				if body != "http reply" {
					t.Fatal(body)
				}
			}
			want := int32(2)
			switch status {
			case 200, 404, 405, 426, 501:
				want = 1
			}
			if got := handshakes.Load(); got != want {
				t.Fatalf("got %d attempts, want %d", got, want)
			}
			testUpstream(t, socketWorker(t, srv), `[{"role":"user","content":"hello"}]`)
			if handshakes.Load() != want+1 {
				t.Fatal("another worker inherited the cooldown")
			}
		})
	}
}

func TestSocketFallbackBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, first, want string
		code, posts       int
	}{
		{"metadata only", `{"type":"codex.response.metadata","headers":{"x-codex-turn-state":"meta"}}`, "http reply", 200, 1},
		{"metadata veto", `{"type":"codex.response.metadata","headers":{"X-Should-Retry":"false"}}`, "codex_stream_cut", 502, 0},
		{"billable prelude", `{"type":"codex.response.metadata","usage":{"input_tokens":12}}`, `"input_tokens":12`, 200, 0},
		{"connection limit", `{"type":"error","error":{"code":"websocket_connection_limit_reached"}}`, "http reply", 200, 1},
		{"reported failure", `{"type":"error","status_code":429,"error":{"code":"usage_limit_reached"},"headers":{"x-codex-primary-used-percent":"100"}}`, "usage_limit_reached", 429, 0},
		{"quoted status code", `{"type":"error","status_code":"429","error":{"code":"usage_limit_reached","headers":{"x-codex-primary-used-percent":"100"}}}`, "usage_limit_reached", 429, 0},
		{"quoted policy rejection", `{"type":"error","status":"400","error":{"code":"content_policy_violation"}}`, "content_policy_violation", 400, 0},
		{"flat policy rejection", `{"type":"error","status":"failed","code":"safety_violation","error":"blocked"}`, "safety_violation", 400, 0},
		{"policy with unexpected metadata", `{"type":"error","status":"400","headers":[],"error":{"code":"content_policy_violation"}}`, "content_policy_violation", 400, 0},
		{"already started", `{"type":"response.created","sequence_number":6,"response":{"id":"r1","created_at":123}}`, "response.failed", 200, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "POST" {
					posts.Add(1)
					fmt.Fprint(w, "http reply")
					return
				}
				up := websocket.Upgrader{}
				c, err := up.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer c.Close()
				if _, _, err = c.ReadMessage(); err != nil {
					return
				}
				c.WriteMessage(websocket.TextMessage, []byte(tc.first))
				if tc.name == "billable prelude" {
					c.WriteMessage(websocket.TextMessage, []byte(`{"type":"error","status":429,"error":{"code":"websocket_connection_limit_reached"}}`))
				}
			}))
			defer srv.Close()
			code, header, body := testUpstream(t, socketWorker(t, srv), `[{"role":"user","content":"hello"}]`)
			if code != tc.code || !strings.Contains(body, tc.want) || int(posts.Load()) != tc.posts {
				t.Fatalf("got %d %s, %d POSTs", code, body, posts.Load())
			}
			if tc.name == "billable prelude" && (!retryVetoed(header) || !strings.Contains(body, "websocket_connection_limit_reached")) {
				t.Fatal(header, body)
			}
			if tc.want == "response.failed" {
				checkCutFrame(t, body, "r1", "gpt-5", 123, 7)
			}
			if code == 429 && header.Get("X-Codex-Primary-Used-Percent") != "100" {
				t.Fatal(header)
			}
		})
	}
}

func TestSocketTooLargeOnlySkipsLargeTurns(t *testing.T) {
	var handshakes atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			fmt.Fprint(w, "http reply")
			return
		}
		up := websocket.Upgrader{}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		handshakes.Add(1)
		_, raw, err := c.ReadMessage()
		if err != nil {
			return
		}
		if len(raw) > 300 {
			c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseMessageTooBig, "too large"))
			return
		}
		c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"r","output":[]}}`))
	}))
	defer srv.Close()
	h := socketWorker(t, srv)
	for range 2 {
		_, _, body := testUpstream(t, h, `[{"role":"user","content":"`+strings.Repeat("x", 400)+`"}]`)
		if body != "http reply" {
			t.Fatal(body)
		}
	}
	_, _, body := testUpstream(t, h, `[{"role":"user","content":"small"}]`)
	if !strings.Contains(body, "response.completed") || handshakes.Load() != 2 {
		t.Fatal(body, handshakes.Load())
	}
}

func TestSocketLimitsExpirePerHost(t *testing.T) {
	var l socketLimits
	now := time.Now()
	l.remember("a", 0, now)
	l.remember("b", 300, now)
	if !l.skip("a", 1, now.Add(9*time.Minute)) || l.skip("b", 299, now) || !l.skip("b", 300, now) || l.skip("c", 500, now) {
		t.Fatal("host limits not isolated")
	}
	if l.skip("a", 1, now.Add(10*time.Minute)) || l.skip("b", 400, now.Add(10*time.Minute)) {
		t.Fatal("socket did not become eligible after ten minutes")
	}
}

func TestSocketRetryFullTurnAfterStaleDelta(t *testing.T) {
	for _, tc := range []struct {
		name, frame string
		retry       bool
	}{
		{"stale delta", `{"type":"error","status":400,"error":{"code":"previous_response_not_found"}}`, true},
		{"400 on reuse", `{"type":"error","status":400,"error":{"code":"invalid_request_error"}}`, true},
		{"429 on reuse", `{"type":"error","status_code":429,"error":{"code":"usage_limit_reached"}}`, true},
		{"billed refusal", `{"type":"error","status":400,"error":{"code":"invalid_encrypted_content"},"usage":{"input_tokens":7}}`, false},
		{"billed conflict", `{"type":"response.completed","response":{"previous_response_id":"wrong","usage":{"input_tokens":12},"output":[{"type":"message","content":[{"type":"output_text","text":"private"}]}]}}`, false},
		{"unstarted conflict", `{"type":"response.created","response":{"previous_response_id":"wrong"}}`, true},
		{"final policy refusal", `{"type":"error","status":400,"error":{"code":"content_policy_violation"}}`, false},
		{"quoted policy refusal", `{"type":"error","status_code":"400","error":{"code":"content_policy_violation"}}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testReusedSocketError(t, tc.frame, tc.retry)
		})
	}
}

func testReusedSocketError(t *testing.T, frame string, retry bool) {
	t.Helper()
	var opens, creates atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !websocket.IsWebSocketUpgrade(r) {
			t.Error("unexpected HTTP fallback")
			w.WriteHeader(500)
			return
		}
		if r.Header.Get("X-Codex-Turn-State") != "" {
			t.Error("turn state belongs in metadata")
		}
		up := websocket.Upgrader{}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		opens.Add(1)
		for {
			var q struct {
				Input    []any
				Previous string            `json:"previous_response_id"`
				Meta     map[string]string `json:"client_metadata"`
			}
			if c.ReadJSON(&q) != nil {
				return
			}
			n := creates.Add(1)
			if n > 1 && q.Meta["x-codex-turn-state"] != "state1" {
				t.Error("missing state", q.Meta)
			}
			switch n {
			case 1:
				if len(q.Input) != 1 || q.Previous != "" {
					t.Error(q)
				}
			case 2:
				if len(q.Input) != 1 || q.Previous != "resp_1" {
					t.Error(q)
				}
				c.WriteMessage(websocket.TextMessage, []byte(frame))
				return
			case 3:
				if len(q.Input) != 3 || q.Previous != "" {
					t.Error("expected complete replay", q)
				}
			default:
				t.Error("too many attempts")
				return
			}
			c.WriteMessage(websocket.TextMessage, []byte(`{"type":"codex.response.metadata","headers":{"x-codex-turn-state":"state1"}}`))
			c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created","response":{"id":"resp_1"}}`))
			c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp_1","output":[{"role":"assistant","content":"reply"}]}}`))
		}
	}))
	defer srv.Close()
	h := socketWorker(t, srv)
	h.basePrompts["gpt-5"] = "base"
	for i, input := range []string{`[{"role":"user","content":"one"}]`, `[{"role":"user","content":"one"},{"role":"assistant","content":"reply"},{"role":"user","content":"two"}]`} {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		req := httptest.NewRequestWithContext(ctx, "POST", "/v1/responses", strings.NewReader(`{"model":"gpt-5","prompt_cache_key":"fixed","client_metadata":{"turn_id":"same-turn"},"input":`+input+`}`))
		rec := httptest.NewRecorder()
		h.handleResponses(rec, req)
		cancel()
		if i == 1 && !retry {
			wantStatus, wantCode := 400, "content_policy_violation"
			if strings.Contains(frame, "previous_response_id") {
				wantStatus, wantCode = 502, "codex_history_conflict"
				if strings.Contains(rec.Body.String(), "private") || rec.Header().Get("X-Apiary-No-Retry") != "1" || !strings.Contains(rec.Header().Get("X-Apiary-Usage"), "in=12,") {
					t.Fatal(rec.Header(), rec.Body)
				}
			}
			if strings.Contains(frame, "invalid_encrypted_content") {
				wantCode = "invalid_encrypted_content"
			}
			if rec.Code != wantStatus || !strings.Contains(rec.Body.String(), wantCode) || opens.Load() != 1 || creates.Load() != 2 {
				t.Fatalf("final refusal %d %s, %d connections, %d tries", rec.Code, rec.Body.String(), opens.Load(), creates.Load())
			}
			return
		}
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), "reply") {
			t.Fatal(rec.Code, rec.Body.String())
		}
	}
	if opens.Load() != 2 || creates.Load() != 3 {
		t.Fatalf("%d connections, %d tries", opens.Load(), creates.Load())
	}
}

func TestSocketDisconnectOnReuse(t *testing.T) {
	const first = `[{"role":"user","content":"one"}]`
	const full = `[{"role":"user","content":"one"},{"role":"assistant","content":"reply"},{"role":"user","content":"two"}]`
	for _, tc := range []struct {
		name                 string
		closeIdle, failFresh bool
	}{
		{"idle close then reconnect", true, false},
		{"delta EOF then HTTP", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var opens, posts atomic.Int32
			type request struct {
				Input    []map[string]string
				Previous string `json:"previous_response_id"`
			}
			checkReplay := func(q request) {
				if q.Previous != "" || len(q.Input) != 3 || q.Input[0]["content"] != "one" || q.Input[1]["content"] != "reply" || q.Input[2]["content"] != "two" {
					t.Errorf("expected full history, got %+v", q)
				}
			}
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var q request
				if r.Method == "POST" {
					posts.Add(1)
					if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
						t.Error(err)
					}
					checkReplay(q)
					fmt.Fprint(w, "http reply")
					return
				}
				up := websocket.Upgrader{}
				c, err := up.Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer c.Close()
				n := opens.Add(1)
				if err := c.ReadJSON(&q); err != nil {
					t.Error(err)
					return
				}
				if n == 1 {
					c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"r1","output":[{"role":"assistant","content":"reply"}]}}`))
					if !tc.closeIdle {
						if err := c.ReadJSON(&q); err != nil || q.Previous != "r1" || len(q.Input) != 1 {
							t.Errorf("expected delta before EOF, got %+v, %v", q, err)
						}
					}
					return
				}
				checkReplay(q)
				if !tc.failFresh {
					c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"r2","output":[]}}`))
				}
			}))
			defer srv.Close()
			h := socketWorker(t, srv)
			if _, _, body := testUpstream(t, h, first); !strings.Contains(body, "r1") {
				t.Fatal(body)
			}
			status, _, body := testUpstream(t, h, full)
			want, wantPosts := "r2", int32(0)
			if tc.failFresh {
				want, wantPosts = "http reply", 1
			}
			if status != 200 || !strings.Contains(body, want) || opens.Load() != 2 || posts.Load() != wantPosts {
				t.Fatalf("WS=%d HTTP=%d status=%d body=%s", opens.Load(), posts.Load(), status, body)
			}
		})
	}
}

func TestSocketCancellationStopsFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		up := websocket.Upgrader{}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		if _, _, err := c.ReadMessage(); err == nil {
			cancel()
		}
	}))
	defer srv.Close()
	h := socketWorker(t, srv)
	resp, err := h.doUpstream(ctx, "one", []byte(`{"stream":true,"input":[]}`), "s", "s", "", nil, nil)
	if resp != nil {
		resp.Body.Close()
		t.Fatal("unexpected response")
	}
	if err != context.Canceled || requests.Load() != 1 {
		t.Fatal(err, requests.Load())
	}
}

func TestSocketQuotaBeforeErrorAndCancellation(t *testing.T) {
	for _, tc := range []struct{ name, end string }{
		{"quota", `{"type":"error","status":429,"error":{"code":"usage_limit_reached"},"headers":{"x-codex-secondary-used-percent":"33"}}`},
		{"cancelled", `{"type":"response.cancelled","response":{"id":"r1","status":"cancelled"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				up := websocket.Upgrader{}
				c, err := up.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer c.Close()
				if _, _, err = c.ReadMessage(); err != nil {
					return
				}
				c.WriteMessage(websocket.TextMessage, []byte(`{"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":100,"window_minutes":300,"resets_at":1996900000},"secondary":{"used_percent":10}}}`))
				c.WriteMessage(websocket.TextMessage, []byte(tc.end))
			}))
			defer srv.Close()
			code, h, body := testUpstream(t, socketWorker(t, srv), `[{"role":"user","content":"hello"}]`)
			if tc.name == "cancelled" {
				if code != 200 || !strings.Contains(body, "response.cancelled") || strings.Contains(body, "response.failed") {
					t.Fatal(code, body)
				}
				return
			}
			q := ParseCodexLimitHeaders(h, time.Now())
			if code != 429 || q == nil || q.Quota5hUsedPct != 100 || q.Reset5hAt != time.Unix(1996900000, 0).UTC().Format(time.RFC3339) || q.Quota7dUsedPct != 33 {
				t.Fatal(code, q, body)
			}
		})
	}
}

func TestSocketReplayComparison(t *testing.T) {
	const user = `{"role":"user","content":"question","metadata":{"session":"a"},"internal_chat_message_metadata_passthrough":{"id":"hop"}}`
	const message = `{"type":"message","role":"assistant","phase":"final_answer","content":[{"type":"output_text","text":"answer"}],"metadata":{"turn_id":"t"}}`
	const call = `{"type":"function_call","name":"run","call_id":"c","arguments":"{\"input\":\"a&b\",\"n\":9007199254740993}"}`
	const custom = `{"type":"custom_tool_call","name":"run","call_id":"c2","input":"a b","metadata":{"turn_id":"tc"}}`
	const history = "[" + user + "," + message + "," + call + "," + custom + `,{"role":"user","content":"more"}]`
	decode := func(raw string) []any {
		t.Helper()
		var items []any
		if err := json.Unmarshal([]byte(raw), &items); err != nil {
			t.Fatal(err)
		}
		return items
	}
	original := decode(history)
	before, _ := json.Marshal(original)
	var socket codexSocket
	socket.remember("prev", original[:1], original[1:4])
	if after, _ := json.Marshal(original); string(after) != string(before) {
		t.Fatal("changed previous turn")
	}
	for _, tc := range []struct {
		from, to string
		match    bool
	}{
		{`"hop"`, `"other"`, true},
		{`"phase":"final_answer",`, "", true},
		{`"final_answer"`, `"commentary"`, true},
		{`,"metadata":{"turn_id":"t"}`, "", true},
		{`"metadata":{"turn_id":"tc"}`, `"metadata":null`, true},
		{`{\"input\":\"a&b\",\"n\":9007199254740993}`, `{ \"n\":9007199254740993, \"input\":\"a\\u0026b\" }`, true},
		{`"session":"a"`, `"session":"b"`, false},
		{`"turn_id":"t"`, `"turn_id":"other"`, false},
		{`"turn_id":"t"`, "", false},
		{`"text":"answer"`, `"text":"answer","internal_chat_message_metadata_passthrough":true`, false},
		{`"text":"answer"`, `"text":"edited"`, false},
		{`"call_id":"c"`, `"call_id":"d"`, false},
		{`"name":"run"`, `"name":"other"`, false},
		{`9007199254740993`, `9007199254740992`, false},
		{`9007199254740993}`, `9007199254740993} 1`, false},
		{`"a b"`, `"a  b"`, false},
	} {
		replay := decode(strings.Replace(history, tc.from, tc.to, 1))
		before, _ := json.Marshal(replay)
		delta := socket.delta(replay)
		if (delta != nil) != tc.match || tc.match && len(delta) != 1 {
			t.Errorf("%s -> %s: delta size %d", tc.from, tc.to, len(delta))
		}
		if after, _ := json.Marshal(replay); string(after) != string(before) {
			t.Fatal("changed replay")
		}
	}
	for _, raw := range []string{
		`{"type":"message","metadata":{"turn_id":"t","other":null}}`,
		`{"type":"message","metadata":{"turn_id":""}}`,
		`{"type":"message","metadata":{"turn_id":42}}`,
	} {
		socket.remember("prev", original[:1], decode("["+raw+"]"))
		if socket.delta(decode("["+user+`,{"type":"message"},{"role":"user"}]`)) != nil {
			t.Errorf("accepted removed metadata: %s", raw)
		}
	}
	socket.remember("prev", original[:2], original[2:4])
	if socket.delta(decode(strings.Replace(history, `"phase":"final_answer",`, "", 1))) != nil {
		t.Error("accepted an edit in the previous input")
	}
}

func TestSocketFirstErrorVetoesRetry(t *testing.T) {
	for _, body := range []string{
		`{"type":"error","status":400,"noRetry":true,"error":{"code":"previous_response_not_found"}}`,
		`{"type":"error","status":400,"error":{"noRetry":true,"code":"previous_response_not_found"}}`,
		`{"type":"error","status":400,"error":{"headers":{"x-should-retry":"false"},"code":"previous_response_not_found"}}`,
		`{"type":"error","status":400,"headers":{"X-Should-Retry":"false"},"error":{"headers":{"x-should-retry":"true"},"code":"websocket_connection_limit_reached"}}`,
	} {
		var calls atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if r.Method == "POST" {
				t.Error("unexpected HTTP fallback")
				return
			}
			ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer ws.Close()
			if _, _, err := ws.ReadMessage(); err != nil {
				t.Error(err)
				return
			}
			if err := ws.WriteMessage(websocket.TextMessage, []byte(body)); err != nil {
				t.Error(err)
			}
		}))
		status, header, got := testUpstream(t, socketWorker(t, server), `[{"role":"user","content":"hi"}]`)
		server.Close()
		if calls.Load() != 1 || status != 400 || !retryVetoed(header) || got != body {
			t.Fatal(calls.Load(), status, header, got)
		}
	}
}

func TestCodexRequestHeaderParity(t *testing.T) {
	var wsBeta, wsHint, httpBeta, httpHint, usageOriginator, usageUA, modelsOriginator string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/backend-api/codex/responses":
			if websocket.IsWebSocketUpgrade(r) {
				wsBeta = r.Header.Get("OpenAI-Beta")
				wsHint = r.Header.Get("x-codex-routing-hint")
				// Reject WS upgrade so doUpstream falls back to HTTP POST in the same turn.
				w.WriteHeader(http.StatusUpgradeRequired)
				return
			}
			httpBeta = r.Header.Get("OpenAI-Beta")
			httpHint = r.Header.Get("x-codex-routing-hint")
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\"}}\n\n")
		case "/backend-api/wham/usage":
			usageOriginator = r.Header.Get("originator")
			usageUA = r.Header.Get("User-Agent")
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"plan_type":"pro","rate_limit":{"allowed":true}}`)
		case "/backend-api/codex/models":
			modelsOriginator = r.Header.Get("originator")
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"models":[{"slug":"gpt-6-astra"}]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	h := socketWorker(t, srv)
	h.cfg.CodexBaseURL = srv.URL + "/backend-api/codex"
	h.tm.cfg.CodexBaseURL = h.cfg.CodexBaseURL

	body := []byte(`{"model":"gpt-6-astra","service_tier":"priority","stream":true,"input":[{"role":"user","content":"hi"}]}`)
	resp, err := h.doUpstream(context.Background(), "s1", body, "", "", "", make(http.Header), &Credentials{
		AccessToken: "tok",
		AccountID:   "acct-1",
	})
	if err != nil {
		t.Fatalf("doUpstream: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()

	if wsBeta != "responses_websockets=2026-02-06" {
		t.Fatalf("WS OpenAI-Beta = %q, want responses_websockets=2026-02-06", wsBeta)
	}
	if httpBeta != "" {
		t.Fatalf("HTTP OpenAI-Beta = %q, want empty", httpBeta)
	}
	wantHint := "model=gpt-6-astra;tier=priority"
	if wsHint != wantHint || httpHint != wantHint {
		t.Fatalf("x-codex-routing-hint mismatch: ws=%q http=%q want=%q", wsHint, httpHint, wantHint)
	}

	if _, status, err := FetchUsage(context.Background(), h.cfg, h.tm); err != nil || status != http.StatusOK {
		t.Fatalf("FetchUsage: status=%d err=%v", status, err)
	}
	if usageOriginator != "" {
		t.Fatalf("/wham/usage originator = %q, want empty", usageOriginator)
	}
	if !strings.HasPrefix(usageUA, "codex_cli_rs/") {
		t.Fatalf("/wham/usage User-Agent = %q, want codex_cli_rs/...", usageUA)
	}

	if _, status, err := h.fetchModels(context.Background(), true, false); err != nil || status != http.StatusOK {
		t.Fatalf("fetchModels: status=%d err=%v", status, err)
	}
	if modelsOriginator != "codex_cli_rs" {
		t.Fatalf("/codex/models originator = %q, want codex_cli_rs", modelsOriginator)
	}
}
