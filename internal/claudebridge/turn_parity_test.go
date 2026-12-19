package claudebridge

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestClaudeTerminalState(t *testing.T) {
	turn := parseCanonicalTurn("/v1/messages", []byte(`{"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"c","content":"ok"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"YWJj"}}]}]}`))
	if len(turn.Images) != 1 || turn.latest != "" || !strings.Contains(string(turn.ToolResults[0].Payload), `"mimeType":"image/png"`) {
		t.Fatal(turn)
	}
	for _, kind := range []string{"cut", "duplicate", "length"} {
		t.Run(kind, func(t *testing.T) {
			s := &TUISession{IsRealClaude: true, txEventCh: make(chan transcriptEvent, 4), tapEventCh: make(chan tapEvent, 4)}
			if kind == "cut" {
				s.tapEventCh <- *parseTapLine([]byte(`{"s":1,"e":{"type":"content_block_delta","delta":{"type":"text_delta","text":"partial"}}}`))
				if ev := parseTapLine([]byte(`{"s":1,"end":"cut"}`)); ev != nil {
					s.tapEventCh <- *ev
				}
			} else {
				s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"msg","stop_reason":"max_tokens","content":[{"type":"text","text":"hello"}]}}`))
			}
			if kind != "duplicate" {
				s.parseTranscriptRow([]byte(`{"type":"system","subtype":"turn_duration"}`))
			}
			sent := false
			res, err := s.collectFromTranscript(t.Context(), func(x string) {
				if kind == "duplicate" && !sent {
					sent = true
					s.tapEventCh <- tapEvent{kind: "text_delta", text: "hello"}
					s.txEventCh <- transcriptEvent{kind: "done"}
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			if kind == "cut" {
				if res.APIStatus != 502 || res.StopReason == "end_turn" {
					t.Fatal(res)
				}
			} else if res.Text != "hello" || res.StopReason != "max_tokens" {
				t.Fatal(res)
			}
		})
	}
}
func TestPrintMissingResultAndSchemaRejection(t *testing.T) {
	cli := filepath.Join(t.TempDir(), "mock")
	h := NewWorkerHandler(WorkerConfig{ClaudeBin: cli, DefaultMode: ModePrintFallback})
	defer h.Close()
	for _, script := range []string{
		`echo '{"type":"assistant","message":{"stop_reason":null,"content":[{"type":"text","text":"partial"}]}}'`,
		`echo '--json-schema is not a valid JSON Schema' >&2
 exit 1`} {
		if err := os.WriteFile(cli, []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		req := `{"stream":true,"messages":[{"role":"user","content":"test"}]}`
		if strings.Contains(script, "json-schema") {
			req = `{"messages":[{"role":"user","content":"test"}],"output_config":{"format":{"type":"json_schema","schema":{"type":"object"}}}}`
		}
		h.handleMessages(rec, httptest.NewRequest("POST", "/v1/messages", strings.NewReader(req)))
		if strings.Contains(script, "json-schema") {
			if rec.Code != 400 || !strings.Contains(rec.Body.String(), "invalid_json_schema") {
				t.Fatal(rec.Code, rec.Body.String())
			}
		} else if !strings.Contains(rec.Body.String(), "partial") || strings.Contains(rec.Body.String(), "message_stop") || !strings.Contains(rec.Body.String(), "event: error") {
			t.Fatal(rec.Body.String())
		}
	}
}
func TestParkedTurnBranch(t *testing.T) {
	first := parseCanonicalTurn("/v1/messages", []byte(`{"messages":[{"role":"user","content":"first"}]}`))
	s := &TUISession{heard: first.heard}
	for _, prefix := range []string{"first", "edited"} {
		result := parseCanonicalTurn("/v1/messages", []byte(fmt.Sprintf(`{"messages":[{"role":"user","content":%q},{"role":"assistant","content":[{"type":"tool_use","id":"a","name":"note","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"ok"},{"type":"text","text":"Attached image(s) from tool result:"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"YWJj"}}]},{"role":"user","content":"follow up"}]}`, prefix)))
		if s.follows(result) != (prefix == "first") || len(result.ToolResults) != 1 || result.latest != "follow up" || !strings.Contains(string(result.ToolResults[0].Payload), piToolImages) {
			t.Fatal(prefix, result)
		}
	}
}

func TestParallelResultsSingleCollector(t *testing.T) {
	h := NewWorkerHandler(WorkerConfig{MaxActive: 1, MaxParked: 2, IdleWindow: 20 * time.Millisecond})
	defer h.Close()
	cli := filepath.Join(t.TempDir(), "mock")
	if err := os.WriteFile(cli, []byte("#!/bin/sh\nwhile read -r line; do echo answer; done\n"), 0700); err != nil {
		t.Fatal(err)
	}
	s, err := h.tuiPool.AcquireOrStart(t.Context(), cli, "", "", "live", "sonnet", nil)
	if err != nil {
		t.Fatal(err)
	}
	s.pending = newParallelResults([]ToolCallEvent{{CallID: "a"}, {CallID: "b"}})
	s.ReleaseTurn()
	a, _ := h.pool.ParkLease("a", "live", nil, nil)
	b, _ := h.pool.ParkLease("b", "live", nil, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	replies := make(chan *httptest.ResponseRecorder, 2)
	for _, id := range []string{"a", "b"} {
		go func() {
			req := httptest.NewRequestWithContext(ctx, "POST", "/v1/messages", strings.NewReader(fmt.Sprintf(`{"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":%q,"content":%q}]}]}`, id, "ok-"+id)))
			req.Header.Set("X-Apiary-Session-Id", "live")
			w := httptest.NewRecorder()
			h.handleMessages(w, req)
			replies <- w
		}()
	}
	for _, pc := range []*ParkedCall{a, b} {
		r, err := pc.Wait(ctx)
		if err != nil || !strings.Contains(string(r), "ok-"+pc.CallID) {
			t.Fatal(pc.CallID, string(r), err)
		}
	}
	s.ptyChunkCh <- "answer"
	for range 2 {
		select {
		case w := <-replies:
			if w.Code != 200 || !strings.Contains(w.Body.String(), "answer") {
				t.Fatal(w.Code, w.Body.String())
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if active, parked := h.pool.Stats(); active != 0 || parked != 0 {
		t.Fatal(active, parked)
	}
}

func TestBatchCancellationPreservesParkedState(t *testing.T) {
	s := &TUISession{pending: newParallelResults([]ToolCallEvent{{CallID: "a"}, {CallID: "b"}})}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	turn := CanonicalTurn{ToolResults: []ToolResultInput{{ToolUseID: "a"}}}
	if _, _, err := s.joinResults(ctx, &turn); err != errPartialBatch {
		t.Fatal(err)
	}
	turn.ToolResults = append(turn.ToolResults, ToolResultInput{ToolUseID: "b"})
	p, owner, err := s.joinResults(t.Context(), &turn)
	if err != nil || !owner || len(p.results) != 2 {
		t.Fatal(err, p)
	}
}

func TestClaudeQuotaFailure(t *testing.T) {
	for _, stream := range []bool{false, true} {
		s := &TUISession{SessionID: "quota", IsRealClaude: true, txEventCh: make(chan transcriptEvent, 2), tapEventCh: make(chan tapEvent, 1)}
		s.tapEventCh <- tapEvent{kind: "quota", quota: &UsageReport{Quota5hUsedPct: 100, Reset5hAt: "2030-09-01T10:00:00Z"}}
		if stream {
			s.txEventCh <- transcriptEvent{kind: "text", text: "partial"}
		}
		s.txEventCh <- transcriptEvent{kind: "error", errText: "limit", errStatus: 429}
		w := httptest.NewRecorder()
		new(WorkerHandler).respondFromTUITurn(t.Context(), w, CanonicalTurn{Stream: stream, Endpoint: EndpointMessages}, "quota", s, nil, true)
		if !strings.Contains(w.Body.String(), "usage_limit_reached") || !strings.Contains(w.Header().Get("X-Apiary-Quota")+w.Body.String(), "2030-09-01") {
			t.Fatal(w.Header(), w.Body.String())
		}
	}
	if claudeFailureCode(&TurnResult{APIStatus: 429, APIError: "rate limited"}) != "rate_limit_error" {
		t.Fatal("short rate limit advanced drain")
	}
}

func TestInteractiveFallbackScope(t *testing.T) {
	h := new(WorkerHandler)
	turn := CanonicalTurn{Endpoint: EndpointMessages, System: "agent one"}
	for _, tc := range []struct {
		msg  string
		want bool
	}{
		{"Third-party apps now draw from your extra usage", true},
		{"Third-party apps now draw from extra usage", true},
		{"content_policy_violation", false},
		{"invalid request", false},
	} {
		s := &TUISession{IsRealClaude: true, txEventCh: make(chan transcriptEvent, 1)}
		s.txEventCh <- transcriptEvent{kind: "error", errText: tc.msg, errStatus: 400}
		w := httptest.NewRecorder()
		_, fallback := h.respondFromTUITurn(t.Context(), w, turn, "test", s, nil, false)
		if fallback != tc.want || fallback && w.Body.Len() != 0 {
			t.Fatal(tc.msg, w.Body.String())
		}
	}
	if !h.preferPrint(turn) || h.preferPrint(CanonicalTurn{System: "agent two"}) {
		t.Fatal("mode preference not scoped")
	}
	h.printOnly.Store(printKey(turn), time.Now().Add(-time.Minute))
	if h.preferPrint(turn) {
		t.Fatal("expired preference")
	}
}

func TestParallelToolFailureShared(t *testing.T) {
	for _, status := range []int{429, 502} {
		p := newParallelResults([]ToolCallEvent{{CallID: "a"}, {CallID: "b"}})
		s := &TUISession{SessionID: "live", IsRealClaude: true, txEventCh: make(chan transcriptEvent, 1), pending: p}
		s.txEventCh <- transcriptEvent{kind: "error", errText: "upstream error", errStatus: status}
		owner, sibling := httptest.NewRecorder(), httptest.NewRecorder()
		turn := CanonicalTurn{Endpoint: EndpointMessages, batch: p}
		new(WorkerHandler).respondFromTUITurn(t.Context(), owner, turn, "live", s, nil, true)
		s.completeBatch(p)
		p.reply(t.Context(), sibling, turn, "live")
		if owner.Code != status || sibling.Code != status || owner.Body.String() != sibling.Body.String() {
			t.Fatalf("owner=%d %s sibling=%d %s", owner.Code, owner.Body.String(), sibling.Code, sibling.Body.String())
		}
	}
}

func TestClaudeEmptyRefusalAndContextLimit(t *testing.T) {
	for _, tc := range []struct{ stop, detail string }{
		{"refusal", "content_filter"},
		{"model_context_window_exceeded", "max_output_tokens"},
	} {
		for _, stream := range []bool{false, true} {
			s := &TUISession{SessionID: "s", IsRealClaude: true, txEventCh: make(chan transcriptEvent, 2)}
			s.parseTranscriptRow([]byte(fmt.Sprintf(`{"type":"assistant","message":{"id":"msg","stop_reason":%q,"content":[]}}`, tc.stop)))
			s.parseTranscriptRow([]byte(`{"type":"system","subtype":"turn_duration"}`))
			w := httptest.NewRecorder()
			new(WorkerHandler).respondFromTUITurn(t.Context(), w, CanonicalTurn{Endpoint: EndpointResponses, Stream: stream}, "s", s, nil, true)
			if w.Code != 200 || !strings.Contains(w.Body.String(), `"reason":"`+tc.detail+`"`) || stream && !strings.Contains(w.Body.String(), "event: response.incomplete") {
				t.Fatal(tc.stop, stream, w.Code, w.Body.String())
			}
		}
	}
}

func TestParallelResultsFollowNextToolRound(t *testing.T) {
	const start = `{"role":"user","content":"ask"},{"role":"assistant","content":[{"type":"tool_use","id":"a","name":"x","input":{}},{"type":"tool_use","id":"b","name":"x","input":{}}]}`
	const a = `{"type":"tool_result","tool_use_id":"a","content":"A"}`
	const b = `{"type":"tool_result","tool_use_id":"b","content":"B"}`
	const next = `,{"role":"assistant","content":[{"type":"tool_use","id":"c","name":"x","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"c","content":"C"}]}`
	turn := func(s string) CanonicalTurn {
		return parseCanonicalTurn("/v1/messages", []byte(`{"messages":[`+s+`]}`))
	}
	user := func(block string) string { return `,{"role":"user","content":[` + block + `]}` }
	s := &TUISession{pending: newParallelResults([]ToolCallEvent{{CallID: "a"}, {CallID: "b"}})}
	owner := make(chan CanonicalTurn, 2)
	for _, part := range []string{b, a} {
		go func() {
			cur := turn(start + user(part))
			if _, ok, err := s.joinResults(t.Context(), &cur); err != nil {
				t.Error(err)
			} else if ok {
				owner <- cur
			}
		}()
	}
	select {
	case got := <-owner:
		s.mu.Lock()
		s.heard = got.heard
		s.mu.Unlock()
	case <-time.After(3 * time.Second):
		t.Fatal("no collector")
	}
	for _, results := range []string{user(a + "," + b), user(b) + user(a)} {
		full := start + results + next
		if !s.follows(turn(full)) || s.follows(turn(strings.Replace(full, "ask", "edited", 1))) || s.follows(turn(strings.Replace(full, `"A"`, `"edited"`, 1))) {
			t.Fatal(full)
		}
	}
}

func TestExpiredResultOnlyRequestCannotStartAColdTurn(t *testing.T) {
	h := NewWorkerHandler(WorkerConfig{MaxActive: 1})
	defer h.Close()
	r := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(`{"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"partial"}]}]}`))
	r.Header.Set("X-Apiary-Session-Id", "expired")
	r.Header.Set("X-Apiary-Live-Only", "1")
	w := httptest.NewRecorder()
	h.handleMessages(w, r)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "tool_batch_mismatch") {
		t.Fatal(w.Code, w.Body.String())
	}
	if running, parked := h.pool.Stats(); running != 0 || parked != 0 {
		t.Fatal(running, parked)
	}
}
