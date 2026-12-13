package claudebridge

import (
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func transcriptSession() *TUISession {
	return &TUISession{
		SessionID: "session", IsRealClaude: true, acceptingTools: true,
		txEventCh: make(chan transcriptEvent, 16), tapEventCh: make(chan tapEvent, 32),
		toolCallCh: make(chan ToolCallEvent, 8), done: make(chan struct{}),
	}
}

func parkRead(t *testing.T, s *TUISession, p *SlotPool, id, args string) *ParkedCall {
	t.Helper()
	pc, err := s.parkCallback(p, ToolCallEvent{CallID: id, Name: "Read", Arguments: []byte(args)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return pc
}

func assertCallResult(t *testing.T, pc *ParkedCall, want string) {
	t.Helper()
	got, err := pc.Wait(t.Context())
	if err != nil || string(got) != want {
		t.Fatalf("%s got %q %v", pc.CallID, got, err)
	}
}

func TestSerialMCPReceivesParallelResults(t *testing.T) {
	for _, timing := range []string{"before client", "after client", "reverse callbacks"} {
		t.Run(timing, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := NewSlotPool(1, 2, time.Minute)
				s := transcriptSession()
				s.setToolNames([]mcpTool{{Name: "Read"}})
				s.activeLease, _ = p.AcquireLease()
				s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"msg","stop_reason":"tool_use","content":[
				{"type":"tool_use","id":"a","name":"mcp__apiary_tools__Read","input":{"p":1}},
				{"type":"tool_use","id":"native","name":"WebSearch","input":{}},
				{"type":"tool_use","id":"other","name":"mcp__apiary_tools__Other","input":{}},
				{"type":"tool_use","id":"b","name":"mcp__apiary_tools__Read","input":{"p":2}}
			]}}`))
				var b *ParkedCall
				if timing == "reverse callbacks" {
					b = parkRead(t, s, p, "b", "")
				}
				a := parkRead(t, s, p, "a", `{"p":1}`)
				r, err := s.collectFromTranscript(t.Context(), nil)
				if err != nil || len(r.ToolCalls) != 2 || r.ToolCalls[0].CallID != "a" || r.ToolCalls[1].CallID != "b" || r.ToolCalls[1].Name != "Read" || string(r.ToolCalls[1].Arguments) != `{"p":2}` {
					t.Fatal(r, err)
				}
				if active, parked := p.Stats(); active != 0 || parked != 2 {
					t.Fatal(active, parked)
				}
				for _, call := range []ToolCallEvent{{CallID: "unknown", Name: "Read"}, {CallID: "b", Name: "Other"}} {
					if _, err := s.parkCallback(p, call, nil); !errors.Is(err, errTurnNotWaiting) {
						t.Fatal("unexpected callback admitted", call, err)
					}
				}
				if timing == "before client" {
					b = parkRead(t, s, p, "b", "")
				}
				_, lease, err := p.WakeupBatch([]ToolResultInput{{ToolUseID: "b", Payload: []byte("B")}, {ToolUseID: "a", Payload: []byte("A")}})
				if err != nil {
					t.Fatal(err)
				}
				assertCallResult(t, a, "A")
				if timing == "after client" {
					if !s.acceptsCallback() {
						t.Fatal("serial callback no longer accepted")
					}
					s.activeLease = lease
					s.UpdateTools([]mcpTool{})
					// The resumed turn no longer offers Read. Only b's own
					// earlier declaration can still deliver a result.
					h := WorkerHandler{pool: p, tuiPool: &TUISessionPool{sessions: map[string]*TUISession{"session": s}}}
					r := httptest.NewRequest("POST", "/_internal/mcp-call?session_id=session", strings.NewReader(`{"name":"Read","_meta":{"claudecode/toolUseId":"b"}}`))
					w := httptest.NewRecorder()
					h.handleMCPCall(w, r)
					if w.Code != 200 || w.Body.String() != "B" {
						t.Fatalf("late callback: %d %s", w.Code, w.Body.String())
					}
				} else {
					assertCallResult(t, b, "B")
				}
				if s.acceptsCallback() || len(s.toolCallCh) != 0 {
					t.Fatal("callback was reported a second time")
				}
				if active, parked := p.Stats(); active != 1 || parked != 0 {
					t.Fatal(active, parked)
				}
				lease.Release()
			})
		})
	}
}

func TestOmittedInputCanWaitForFirstResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewSlotPool(1, 2, time.Minute)
		s := transcriptSession()
		s.setToolNames([]mcpTool{{Name: "Read"}})
		s.activeLease, _ = p.AcquireLease()
		a := parkRead(t, s, p, "a", `{"p":1}`)
		b := parkRead(t, s, p, "b", "null")
		start := time.Now()
		r, err := s.collectFromTranscript(t.Context(), nil)
		if err != nil || len(r.ToolCalls) != 1 || r.ToolCalls[0].CallID != "a" || time.Since(start) > 1500*time.Millisecond {
			t.Fatal(r, err)
		}
		if _, _, err := p.WakeupBatch([]ToolResultInput{{ToolUseID: "b"}}); !errors.Is(err, ErrParkedNotFound) {
			t.Fatal("accepted an unrevealed result", err)
		}
		_, lease, err := p.WakeupBatch([]ToolResultInput{{ToolUseID: "a", Payload: []byte("A")}})
		if err != nil {
			t.Fatal(err)
		}
		assertCallResult(t, a, "A")
		s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"msg","stop_reason":"tool_use","content":[
			{"type":"tool_use","id":"a","name":"mcp__apiary_tools__Read","input":{"p":1}},
			{"type":"tool_use","id":"b","name":"mcp__apiary_tools__Read","input":{"p":2}}
		]}}`))
		r, err = s.WaitResumedTurn(t.Context(), lease, time.Second, nil)
		lease.Release()
		if err != nil || len(r.ToolCalls) != 1 || r.ToolCalls[0].CallID != "b" || string(r.ToolCalls[0].Arguments) != `{"p":2}` {
			t.Fatal(r, err)
		}
		_, lease, err = p.WakeupBatch([]ToolResultInput{{ToolUseID: "b", Payload: []byte("B")}})
		if err != nil {
			t.Fatal(err)
		}
		assertCallResult(t, b, "B")
		lease.Release()
		if active, parked := p.Stats(); active != 0 || parked != 0 {
			t.Fatal(active, parked)
		}
	})
}

func TestNoLateReplayAfterEarlyCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := transcriptSession()
		s.toolCallCh <- ToolCallEvent{CallID: "a", Name: "Read", Arguments: []byte(`{}`)}
		if r, err := s.collectFromTranscript(t.Context(), nil); err != nil || len(r.ToolCalls) != 1 {
			t.Fatal(r, err)
		}
		s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"late","stop_reason":"tool_use","usage":{"output_tokens":40},"content":[{"type":"text","text":"reading"},{"type":"thinking","thinking":"first","signature":"sig"}]}}`))
		s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"late","stop_reason":"tool_use","usage":{"output_tokens":40},"content":[{"type":"tool_use","id":"a","input":{}}]}}`))
		s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"answer","stop_reason":"end_turn","usage":{"output_tokens":7},"content":[{"type":"text","text":"done"}]}}`))
		s.txEventCh <- transcriptEvent{kind: "done"}
		s.onThinking = func(v string) { t.Fatalf("old thinking emitted %q", v) }
		var wire string
		r, err := s.collectFromTranscript(t.Context(), func(v string) { wire += v })
		if err != nil || r.Text != "done" || r.Text != wire || len(r.blocks) != 1 || r.Usage.OutputTokens != 47 {
			t.Fatal(r, wire, err)
		}
	})
}

func TestSerialCallbacksBeforeOneLateTranscript(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := NewSlotPool(1, 4, time.Minute)
		s := transcriptSession()
		s.setToolNames([]mcpTool{{Name: "Read"}})
		s.activeLease, _ = p.AcquireLease()
		for _, id := range []string{"a", "b", "c"} {
			s.acceptingTools = true
			pc := parkRead(t, s, p, id, `{}`)
			if id == "c" {
				// No tap. The transcript only appears after the client has
				// answered a and b in separate HTTP turns.
				s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"msg","stop_reason":"tool_use","usage":{"output_tokens":40},"content":[
					{"type":"tool_use","id":"a","name":"mcp__apiary_tools__Read","input":{}},
					{"type":"tool_use","id":"b","name":"mcp__apiary_tools__Read","input":{}},
					{"type":"tool_use","id":"c","name":"mcp__apiary_tools__Read","input":{}}
				]}}`))
			}
			r, err := s.collectFromTranscript(t.Context(), nil)
			if err != nil || len(r.ToolCalls) != 1 || r.ToolCalls[0].CallID != id {
				t.Fatalf("callback %s: %+v %v", id, r, err)
			}
			if id == "c" && r.billableUsage().OutputTokens != 40 {
				t.Fatal(r.billableUsage())
			}
			_, s.activeLease, err = p.WakeupBatch([]ToolResultInput{{ToolUseID: id, Payload: []byte(id)}})
			if err != nil {
				t.Fatal(err)
			}
			assertCallResult(t, pc, id)
		}
		s.txEventCh <- transcriptEvent{kind: "text", msgID: "msg", usage: UsageMetrics{OutputTokens: 40}, stopReason: "tool_use"}
		s.txEventCh <- transcriptEvent{kind: "text", msgID: "reply", usage: UsageMetrics{OutputTokens: 7}, text: "done", stopReason: "end_turn"}
		s.txEventCh <- transcriptEvent{kind: "done"}
		r, err := s.collectFromTranscript(t.Context(), nil)
		s.activeLease.Release()
		if err != nil || r.Text != "done" || r.billableUsage().OutputTokens != 7 || len(s.late.told) != 0 {
			t.Fatal(r, err)
		}
		if active, parked := p.Stats(); active != 0 || parked != 0 {
			t.Fatal(active, parked)
		}
	})
}

func TestLateCallLimitWaitsForCallbacksUntilNextMessage(t *testing.T) {
	ids := make([]ToolCallEvent, maxLateCallIDs+1)
	for i := range ids {
		ids[i].CallID = fmt.Sprint(i)
	}
	late := lateMessage{}.afterCalls("old", ids, UsageMetrics{})
	if len(late.told) > maxLateCallIDs || !late.callbacksOnly {
		t.Fatal("unbounded late call tracking")
	}
	long := ToolCallEvent{CallID: strings.Repeat("x", maxLateIDBytes+1)}
	if l := (lateMessage{}).afterCalls("", []ToolCallEvent{long}, UsageMetrics{}); !l.callbacksOnly || len(l.told) != 0 {
		t.Fatal("oversized ID was retained")
	}
	a := ToolCallEvent{CallID: "a", Name: mcpPrefix + "Read", Arguments: []byte(`{}`)}
	b := ToolCallEvent{CallID: "0", Name: mcpPrefix + "Read", Arguments: []byte(`{}`)}
	for _, msg := range []string{"old", "new"} {
		var inputs toolInputTrace
		inputs.record(msg, a)
		inputs.record(msg, b)
		ready, waiting, _ := inputs.batch([]ToolCallEvent{a}, map[string]string{"Read": "Read"}, late)
		want := 1
		if msg == "new" {
			want = 2
		}
		if len(ready) != want || ready[0].CallID != "a" || len(waiting) != 0 {
			t.Fatal(msg, ready, waiting)
		}
	}
	next := late.afterCalls("new", []ToolCallEvent{a}, UsageMetrics{})
	if next.callbacksOnly || len(next.told) != 1 || !next.told["a"] {
		t.Fatal("previous message's call IDs leaked")
	}
}

func TestDuplicateToolResultsAndStaleUnpark(t *testing.T) {
	p := NewSlotPool(1, 2, time.Minute)
	old, _ := p.ParkLease("a", "old", nil, nil)
	p.UnparkIfCurrent("a", old)
	newCall, _ := p.ParkLease("a", "new", nil, nil)
	p.UnparkIfCurrent("a", old)
	if _, _, err := p.WakeupBatch([]ToolResultInput{{ToolUseID: "a"}, {ToolUseID: "a"}}); !errors.Is(err, errPartialBatch) {
		t.Fatal(err)
	}
	if active, parked := p.Stats(); active != 0 || parked != 1 {
		t.Fatal(active, parked)
	}
	_, lease, err := p.WakeupBatch([]ToolResultInput{{ToolUseID: "a", Payload: []byte("ok")}})
	if err != nil {
		t.Fatal(err)
	}
	assertCallResult(t, newCall, "ok")
	lease.Release()
}
