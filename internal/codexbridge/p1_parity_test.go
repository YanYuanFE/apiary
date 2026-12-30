package codexbridge

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gorilla/websocket"
)

func TestNonLiteDoesNotDuplicateBaseInstructionsInInput(t *testing.T) {
	const basePrompt = "You are Codex, based on GPT-5.\nFollow repository conventions carefully."

	cases := []struct {
		name      string
		model     string
		body      string
		wantCount int
	}{
		{
			name:  "gpt-5.5 developer string content already carries base prompt",
			model: "gpt-5.5",
			body: `{"model":"gpt-5.5","input":[` +
				`{"type":"message","role":"developer","content":"You are Codex, based on GPT-5.\nFollow repository conventions carefully."},` +
				`{"type":"message","role":"user","content":"hello"}]}`,
			wantCount: 1,
		},
		{
			name:  "gpt-5.5 developer input_text part already carries base prompt",
			model: "gpt-5.5",
			body: `{"model":"gpt-5.5","input":[` +
				`{"type":"message","role":"developer","content":[{"type":"input_text","text":"You are Codex, based on GPT-5.\nFollow repository conventions carefully."}]},` +
				`{"type":"message","role":"user","content":"hello"}]}`,
			wantCount: 1,
		},
		{
			name:  "gpt-6.2-sol non-lite developer message already carries base prompt",
			model: "gpt-6.2-sol",
			body: `{"model":"gpt-6.2-sol","input":[` +
				`{"type":"message","role":"developer","content":"You are Codex, based on GPT-5.\nFollow repository conventions carefully."},` +
				`{"type":"message","role":"user","content":"hello"}]}`,
			wantCount: 1,
		},
		{
			name:      "gpt-5.5 user-only input still injects base prompt once",
			model:     "gpt-5.5",
			body:      `{"model":"gpt-5.5","input":[{"type":"message","role":"user","content":"hello"}]}`,
			wantCount: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			_ = SaveCredentials(dir, &Credentials{AccessToken: "tok", AccountID: "acct-inst"})
			h := NewWorkerHandler(Config{AccountID: "hv-inst", VolumeDir: dir})
			defer h.Close()
			h.basePrompts[tc.model] = basePrompt

			prepared, err := h.prepareResponsesRequest(context.Background(), "", []byte(tc.body))
			if err != nil {
				t.Fatalf("prepareResponsesRequest: %v", err)
			}
			gotCount := strings.Count(string(prepared.body), "You are Codex, based on GPT-5.")
			if gotCount != tc.wantCount {
				t.Fatalf("base prompt occurrences = %d, want %d\nbody=%s", gotCount, tc.wantCount, string(prepared.body))
			}
		})
	}
}

func TestWebSocketHonorsRetryAfterWithoutImmediateRetry(t *testing.T) {
	t.Run("handshake 429 and 503 with Retry-After do not immediately fallback to HTTP", func(t *testing.T) {
		for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
			var wsCalls, httpCalls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if websocket.IsWebSocketUpgrade(r) {
					wsCalls.Add(1)
					w.Header().Set("Retry-After", "120")
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(status)
					_, _ = w.Write([]byte(`{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"slow down"}}`))
					return
				}
				httpCalls.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			h := socketWorker(t, srv)
			h.basePrompts["gpt-5.4"] = "base"
			req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","stream":true,"input":"hi"}`))
			rec := httptest.NewRecorder()
			h.handleResponses(rec, req)

			if rec.Code != status {
				t.Fatalf("status=%d, want %d (body=%s)", rec.Code, status, rec.Body.String())
			}
			if got := rec.Header().Get("Retry-After"); got != "120" {
				t.Fatalf("Retry-After = %q, want 120", got)
			}
			if wsCalls.Load() != 1 || httpCalls.Load() != 0 {
				t.Fatalf("calls ws=%d http=%d, want ws=1 http=0", wsCalls.Load(), httpCalls.Load())
			}
		}
	})

	t.Run("reused WS 429 with Retry-After does not open fresh WS or HTTP retry", func(t *testing.T) {
		const okReply = `{"type":"response.completed","response":{"id":"resp_1","output":[{"type":"message","role":"assistant","content":"ok"}]}}`
		var wsUpgrades, httpCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !websocket.IsWebSocketUpgrade(r) {
				httpCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				return
			}
			wsUpgrades.Add(1)
			up := websocket.Upgrader{}
			c, err := up.Upgrade(w, r, nil)
			if err != nil {
				t.Errorf("upgrade: %v", err)
				return
			}
			defer c.Close()
			for turn := 1; ; turn++ {
				if _, _, err := c.ReadMessage(); err != nil {
					return
				}
				if turn == 1 {
					_ = c.WriteMessage(websocket.TextMessage, []byte(okReply))
					continue
				}
				_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"error","status_code":429,"headers":{"Retry-After":"120"},"error":{"code":"usage_limit_reached","message":"wait 120s"}}`))
				return
			}
		}))
		defer srv.Close()

		h := socketWorker(t, srv)
		h.basePrompts["gpt-5.4"] = "base"

		// Turn 1 populates the idle socket pool.
		req1 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","stream":true,"prompt_cache_key":"reuse-ra","input":[{"role":"user","content":"turn 1"}]}`))
		rec1 := httptest.NewRecorder()
		h.handleResponses(rec1, req1)
		if rec1.Code != http.StatusOK {
			t.Fatalf("turn 1 status=%d body=%s", rec1.Code, rec1.Body.String())
		}

		// Turn 2 reuses the socket, receives 429 + Retry-After: 120 -> must NOT open a second WS or fallback HTTP.
		req2 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","stream":true,"prompt_cache_key":"reuse-ra","input":[{"role":"user","content":"turn 1"},{"role":"assistant","content":"ok"},{"role":"user","content":"turn 2"}]}`))
		rec2 := httptest.NewRecorder()
		h.handleResponses(rec2, req2)
		if rec2.Code != http.StatusTooManyRequests {
			t.Fatalf("turn 2 status=%d, want 429 (body=%s)", rec2.Code, rec2.Body.String())
		}
		if got := rec2.Header().Get("Retry-After"); got != "120" {
			t.Fatalf("turn 2 Retry-After = %q, want 120", got)
		}
		if wsUpgrades.Load() != 1 || httpCalls.Load() != 0 {
			t.Fatalf("wsUpgrades=%d httpCalls=%d, want 1 and 0", wsUpgrades.Load(), httpCalls.Load())
		}
	})
}

func TestTurnStateLifecycleMatchesOfficialOnceLock(t *testing.T) {
	t.Run("first state wins within turn and does not bleed into a new turn", func(t *testing.T) {
		h := NewWorkerHandler(Config{AccountID: "hv-ts", VolumeDir: t.TempDir()})
		defer h.Close()

		turn1 := "thr-1\x00turn-1"
		turn2 := "thr-1\x00turn-2"

		h.saveTurnState("gw-a", turn1, "state-first")
		h.saveTurnState("gw-a", turn1, "state-second")

		if got := h.loadTurnState("gw-a", turn1, ""); got != "state-first" {
			t.Fatalf("same turn got %q, want state-first (OnceLock first value)", got)
		}
		if got := h.loadTurnState("gw-a", turn1, "state-second"); got != "state-first" {
			t.Fatalf("same turn with second incoming state got %q, want state-first", got)
		}
		// New turn explicitly supplying turn1's state must NOT inherit it.
		if got := h.loadTurnState("gw-a", turn2, "state-first"); got != "" {
			t.Fatalf("new turn reused previous turn's state: got %q, want empty", got)
		}
	})

	t.Run("captures codex.response.metadata received after response.created on WS", func(t *testing.T) {
		seen := make(chan string, 4)
		var callNum atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !websocket.IsWebSocketUpgrade(r) {
				t.Errorf("unexpected HTTP fallback")
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			up := websocket.Upgrader{}
			c, err := up.Upgrade(w, r, nil)
			if err != nil {
				t.Errorf("upgrade: %v", err)
				return
			}
			defer c.Close()
			for {
				var q struct {
					Meta map[string]any `json:"client_metadata"`
				}
				if err := c.ReadJSON(&q); err != nil {
					return
				}
				n := callNum.Add(1)
				state, _ := q.Meta["x-codex-turn-state"].(string)
				seen <- state
				_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.created","response":{"id":"resp_late","status":"in_progress"}}`))
				if n == 1 {
					// Metadata arrives AFTER response.created (outside prelude loop).
					_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"codex.response.metadata","headers":{"x-codex-turn-state":"state-after-created"}}`))
					// Second metadata in same turn must NOT overwrite the first.
					_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"codex.response.metadata","headers":{"x-codex-turn-state":"state-second-ignored"}}`))
				}
				_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp_late","status":"completed","output":[{"type":"message","role":"assistant","content":"ok"}]}}`))
			}
		}))
		defer srv.Close()

		h := socketWorker(t, srv)
		h.basePrompts["gpt-5.4"] = "base"

		send := func(turnID, incomingState string) {
			t.Helper()
			metaObj := map[string]any{"thread_id": "thr-late", "turn_id": turnID}
			if incomingState != "" {
				metaObj["x-codex-turn-state"] = incomingState
			}
			metaJSON, _ := json.Marshal(metaObj)
			body := `{"model":"gpt-5.4","stream":true,"prompt_cache_key":"conv-late","client_metadata":` + string(metaJSON) + `,"input":"hi"}`
			req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
			req.Header.Set("X-Apiary-Gateway-Key-Id", "gw-late")
			rec := httptest.NewRecorder()
			h.handleResponses(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
			_, _ = io.ReadAll(rec.Result().Body)
		}

		// 1. First call in turn-1: no initial state, captures "state-after-created" after response.created.
		send("turn-1", "")
		if got := <-seen; got != "" {
			t.Fatalf("call 1 state = %q, want empty", got)
		}
		// 2. Follow-up call in same turn-1: must send "state-after-created" (not overwritten by second metadata).
		send("turn-1", "")
		if got := <-seen; got != "state-after-created" {
			t.Fatalf("call 2 state = %q, want state-after-created", got)
		}
		// 3. New turn-2 explicitly carrying turn-1's state: must NOT reuse it.
		send("turn-2", "state-after-created")
		if got := <-seen; got != "" {
			t.Fatalf("call 3 (new turn) state = %q, want empty", got)
		}
	})
}
