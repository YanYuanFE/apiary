package claudebridge

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func sendTapRows(t *testing.T, s *TUISession, rows ...string) {
	t.Helper()
	for _, raw := range rows {
		ev := parseTapLine([]byte(raw))
		if ev == nil {
			t.Fatalf("unhandled tap event %s", raw)
		}
		s.tapEventCh <- *ev
	}
}

func TestTapKeepsCurrentToolMessageOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := transcriptSession()
		sendTapRows(t, s,
			`{"s":1,"e":{"type":"message_start","message":{"id":"m","usage":{"input_tokens":10}}}}`,
			`{"s":1,"e":{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"a","name":"mcp__apiary_tools__Read","input":{}}}}`,
			`{"s":1,"e":{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"p\":1}"}}}`)
		s.toolCallCh <- ToolCallEvent{CallID: "a", Name: "Read", Arguments: []byte(`{"p":1}`)}
		go func() {
			time.Sleep(900 * time.Millisecond)
			s.tapEventCh <- tapEvent{kind: "content_block_stop", stream: 1}
			time.Sleep(300 * time.Millisecond)
			s.tapEventCh <- tapEvent{kind: "message_delta", stream: 1, stopReason: "tool_use", usage: UsageMetrics{OutputTokens: 40}}
			s.tapEventCh <- tapEvent{kind: "message_stop", stream: 1}
		}()
		r, err := s.collectFromTranscript(t.Context(), nil)
		if err != nil || len(r.ToolCalls) != 1 || r.Usage.OutputTokens != 40 || r.Usage.InputTokens != 10 {
			t.Fatal(r, err)
		}
		s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"m","stop_reason":"tool_use","content":[{"type":"tool_use","id":"a","input":{"p":1}}],"usage":{"input_tokens":10,"output_tokens":40}}}`))
		s.txEventCh <- transcriptEvent{kind: "text", msgID: "reply", text: "done", usage: UsageMetrics{OutputTokens: 7}, stopReason: "end_turn"}
		s.txEventCh <- transcriptEvent{kind: "done"}
		r, err = s.collectFromTranscript(t.Context(), nil)
		if err != nil || len(r.ToolCalls) > 0 || r.Text != "done" || r.billableUsage().OutputTokens != 7 {
			t.Fatal(r, err)
		}
	})
}

func TestReplyBlockOrderAndProgress(t *testing.T) {
	for _, source := range []string{"tap", "transcript"} {
		t.Run(source, func(t *testing.T) {
			s := transcriptSession()
			want := []string{"first", "think", "sig", "hidden", "last"}
			switch source {
			case "tap":
				sendTapRows(t, s,
					`{"s":2,"e":{"type":"message_start","message":{"id":"m"}}}`,
					`{"s":2,"e":{"type":"content_block_delta","delta":{"type":"text_delta","text":"first"}}}`,
					`{"s":2,"e":{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"","estimated_tokens":50}}}`,
					`{"s":2,"e":{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"","estimated_tokens":120}}}`,
					`{"s":2,"e":{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"think"}}}`,
					`{"s":2,"e":{"type":"content_block_delta","delta":{"type":"signature_delta","signature":"sig"}}}`,
					`{"s":2,"e":{"type":"content_block_start","content_block":{"type":"redacted_thinking","data":"hidden"}}}`,
					`{"s":2,"e":{"type":"content_block_delta","delta":{"type":"text_delta","text":"last"}}}`,
					`{"s":2,"e":{"type":"message_delta","delta":{"stop_reason":"end_turn"}}}`,
					`{"s":2,"e":{"type":"message_stop"}}`)
				want = slices.Insert(want, 1, "50", "120")
			case "transcript":
				s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"m","stop_reason":"end_turn","content":[{"type":"text","text":"first"},{"type":"thinking","thinking":"think","signature":"sig"},{"type":"redacted_thinking","data":"hidden"},{"type":"text","text":"last"}]}}`))
			}
			s.txEventCh <- transcriptEvent{kind: "done"}
			var wire []string
			emit := func(v string) { wire = append(wire, v) }
			r, err := s.WaitResumedTurnWithOptions(t.Context(), nil, time.Second, emit, TurnOptions{
				OnThinking: emit, OnSignature: emit, OnRedacted: emit, OnProgress: func(n int) { emit(fmt.Sprint(n)) },
			})
			if err != nil || !slices.Equal(wire, want) || r.Text != "firstlast" || len(r.blocks) != 4 || r.blocks[1].signature != "sig" || r.blocks[2].kind != "redacted_thinking" || r.blocks[2].text != "hidden" {
				t.Fatal(wire, r, err)
			}
		})
	}
	if ev := parseTapLine([]byte(`{"s":1,"e":{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":""}}}`)); ev != nil {
		t.Fatal(ev)
	}
}

func TestTapCutRetryAndBillableUsage(t *testing.T) {
	for _, prior := range []string{"thinking", "text"} {
		t.Run(prior, func(t *testing.T) {
			s := transcriptSession()
			sendTapRows(t, s, `{"s":1,"e":{"type":"message_start","message":{"id":"first","usage":{"input_tokens":2,"cache_creation_input_tokens":467708,"output_tokens":5}}}}`)
			s.tapEventCh <- tapEvent{kind: prior + "_delta", stream: 1, text: "partial"}
			sendTapRows(t, s,
				`{"s":1,"end":"cut"}`,
				`{"s":2,"e":{"type":"message_start","message":{"id":"retry","usage":{"input_tokens":3,"cache_read_input_tokens":467708,"output_tokens":1}}}}`,
				`{"s":2,"e":{"type":"content_block_delta","delta":{"type":"text_delta","text":"answer"}}}`,
				`{"s":2,"e":{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":12000}}}`,
				`{"s":2,"e":{"type":"message_stop"}}`)
			s.txEventCh <- transcriptEvent{kind: "done"}
			r, err := s.collectFromTranscript(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if prior == "text" {
				if r.APIStatus != 502 || strings.Contains(r.Text, "answer") {
					t.Fatalf("retry replayed published words: %+v", r)
				}
				return
			}
			if r.APIStatus >= 400 || r.Text != "answer" || r.StopReason != "end_turn" || r.Usage != (UsageMetrics{InputTokens: 3, OutputTokens: 12005, CacheReadTokens: 467708}) ||
				r.billableUsage() != (UsageMetrics{InputTokens: 5, OutputTokens: 12005, CacheCreationTokens: 467708, CacheReadTokens: 467708}) {
				t.Fatalf("%+v, billed=%+v", r, r.billableUsage())
			}
		})
	}
}

func TestTranscriptUsageUsesLastPrompt(t *testing.T) {
	s := transcriptSession()
	s.txEventCh <- transcriptEvent{kind: "text", msgID: "first", text: "search", stopReason: "tool_use", usage: UsageMetrics{InputTokens: 10, OutputTokens: 5, CacheReadTokens: 55}}
	s.txEventCh <- transcriptEvent{kind: "text", msgID: "last", text: "done", stopReason: "end_turn", usage: UsageMetrics{InputTokens: 30, OutputTokens: 7}}
	s.txEventCh <- transcriptEvent{kind: "done"}
	var wire strings.Builder
	r, err := s.collectFromTranscript(t.Context(), func(delta string) { wire.WriteString(delta) })
	if err != nil || r.Text != wire.String() || r.Usage != (UsageMetrics{InputTokens: 30, OutputTokens: 12}) ||
		r.billableUsage() != (UsageMetrics{InputTokens: 40, OutputTokens: 12, CacheReadTokens: 55}) {
		t.Fatal(r, err)
	}
}
