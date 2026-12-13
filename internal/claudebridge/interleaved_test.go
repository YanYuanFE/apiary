package claudebridge

import (
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
)

func TestClaudeInterleavedTapTranscriptRace(t *testing.T) {
	x := turnTrace{usage: map[string]UsageMetrics{}, streams: map[int]*tappedMessage{}, sources: map[string]*messageSources{}}
	x.applyTap(tapEvent{stream: 1, msgID: "m", kind: "message_start"})
	x.applyTap(tapEvent{stream: 1, kind: "thinking_delta", text: "abc"})
	x.applyTranscript(transcriptEvent{kind: "text", msgID: "m", blocks: []replyBlock{{kind: "thinking", text: "abcdef", signature: "sig"}}})
	x.applyTap(tapEvent{stream: 1, kind: "thinking_delta", text: "def"})
	x.applyTap(tapEvent{stream: 1, kind: "signature_delta", text: "sig"})
	x.applyTap(tapEvent{stream: 1, kind: "content_block_stop"})
	out := x.finish()
	if len(out.blocks) != 1 || out.blocks[0].text != "abcdef" || out.blocks[0].signature != "sig" {
		t.Fatalf("blocks %+v", out.blocks)
	}
}

func TestClaudeInterleavedPartialLateBilling(t *testing.T) {
	for _, reason := range []string{`null`, `"tool_use"`, `"end_turn"`} {
		synctest.Test(t, func(t *testing.T) {
			s := transcriptSession()
			s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"m","stop_reason":` + reason + `,"usage":{"input_tokens":12,"output_tokens":10},"content":[{"type":"text","text":"reading"}]}}`))
			s.toolCallCh <- ToolCallEvent{CallID: "a", Name: "Read", Arguments: []byte(`{}`)}
			r, err := s.collectFromTranscript(t.Context(), nil)
			if err != nil || len(r.ToolCalls) != 1 {
				t.Fatal(r, err)
			}
			s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"m","stop_reason":"tool_use","usage":{"input_tokens":12,"output_tokens":40},"content":[{"type":"tool_use","id":"a","name":"Read","input":{}}]}}`))
			s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"n","stop_reason":"end_turn","usage":{"input_tokens":15,"output_tokens":7},"content":[{"type":"text","text":"done"}]}}`))
			s.txEventCh <- transcriptEvent{kind: "done"}
			r2, err := s.collectFromTranscript(t.Context(), nil)
			if err != nil || r2.Text != "done" {
				t.Fatal(r2, err)
			}
			u, v := r.billableUsage(), r2.billableUsage()
			if u.OutputTokens+v.OutputTokens != 47 || u.InputTokens+v.InputTokens != 27 {
				t.Fatalf("double-billed: first %+v second %+v", u, v)
			}
		})
	}
}

func TestClaudeInterleavedMixedWire(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := transcriptSession()
		w := httptest.NewRecorder()
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			new(WorkerHandler).respondFromTUITurn(t.Context(), w, CanonicalTurn{Stream: true, Endpoint: EndpointMessages}, "s", s, nil, true)
		}()
		sendTapRows(t, s,
			`{"s":1,"e":{"type":"message_start","message":{"id":"m"}}}`,
			`{"s":1,"e":{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"abc"}}}`)
		synctest.Wait()
		s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"m","stop_reason":null,"content":[{"type":"thinking","thinking":"abcdef","signature":"sig"}]}}`))
		synctest.Wait()
		sendTapRows(t, s,
			`{"s":1,"e":{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"def"}}}`,
			`{"s":1,"e":{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig"}}}`,
			`{"s":1,"e":{"type":"content_block_stop","index":0}}`,
			`{"s":1,"e":{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"end"}}}`,
			`{"s":1,"e":{"type":"message_delta","delta":{"stop_reason":"end_turn"}}}`,
			`{"s":1,"e":{"type":"message_stop"}}`)
		synctest.Wait()
		s.parseTranscriptRow([]byte(`{"type":"system","subtype":"turn_duration"}`))
		<-finished
		if strings.Count(w.Body.String(), `"type":"thinking"`) != 1 || strings.Count(w.Body.String(), `"signature":"sig"`) != 1 {
			t.Fatal(w.Body.String())
		}
	})
}

func TestTranscriptBeforeTapAndBetweenSiblings(t *testing.T) {
	// Row one wins the first signed block. The tap starts the second
	// before row two arrives and owns all its remaining deltas.
	s := turnTrace{usage: map[string]UsageMetrics{}, streams: map[int]*tappedMessage{}, sources: map[string]*messageSources{}}
	var wire []string
	emit := func(str string) { wire = append(wire, str) }
	s.thinking, s.signature, s.chunk = emit, emit, emit
	row := func(blocks ...replyBlock) {
		s.applyTranscript(transcriptEvent{kind: "text", msgID: "msg", blocks: blocks})
	}
	tap := func(idx int, kind, text string) {
		s.applyTap(tapEvent{stream: 1, msgID: "msg", index: idx, kind: kind, text: text})
	}
	first := replyBlock{kind: "thinking", text: "one", signature: "s1"}
	second := replyBlock{kind: "thinking", text: "two", signature: "s2"}
	answer := replyBlock{kind: "text", text: "answer"}
	row(first)
	tap(0, "message_start", "")
	tap(0, "thinking_delta", "one")
	tap(0, "signature_delta", "s1")
	tap(0, "content_block_stop", "")
	tap(1, "thinking_delta", "tw")
	row(second, answer)
	tap(1, "thinking_delta", "o")
	tap(1, "signature_delta", "s2")
	tap(1, "content_block_stop", "")
	tap(2, "text_delta", "answer")
	tap(2, "message_stop", "")
	got := s.finish()
	if strings.Join(wire, "") != "ones1twos2answer" || len(got.blocks) != 3 || got.blocks[0] != first || got.blocks[1] != second || got.blocks[2] != answer {
		t.Fatal(wire, got.blocks)
	}
}

func TestLateCallWithDifferentMessageDoesNotDeductPartialUsage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := transcriptSession()
		s.txEventCh <- transcriptEvent{kind: "text", msgID: "prior", pendingStop: true, text: "p", usage: UsageMetrics{InputTokens: 10, OutputTokens: 3}}
		call := ToolCallEvent{CallID: "c", Name: "read", Arguments: []byte(`{}`)}
		s.toolCallCh <- call
		if _, err := s.collectFromTranscript(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		s.txEventCh <- transcriptEvent{kind: "text", msgID: "actual", tools: []ToolCallEvent{call}, stopReason: "tool_use", usage: UsageMetrics{InputTokens: 12, OutputTokens: 4}}
		s.txEventCh <- transcriptEvent{kind: "text", msgID: "answer", stopReason: "end_turn", text: "done", usage: UsageMetrics{InputTokens: 14, OutputTokens: 5}}
		s.txEventCh <- transcriptEvent{kind: "done"}
		got, err := s.collectFromTranscript(t.Context(), nil)
		if err != nil || got.billableUsage() != (UsageMetrics{InputTokens: 26, OutputTokens: 9}) {
			t.Fatal(got, err)
		}
	})
}

func TestLaterAnswerWaitsForEarlierThinkingSignature(t *testing.T) {
	x := turnTrace{usage: map[string]UsageMetrics{}, streams: map[int]*tappedMessage{}, sources: map[string]*messageSources{}}
	x.applyTap(tapEvent{stream: 1, msgID: "m", kind: "message_start"})
	x.applyTap(tapEvent{stream: 1, kind: "thinking_delta", text: "abc"})
	x.applyTranscript(transcriptEvent{kind: "text", msgID: "m", stopReason: "tool_use", blocks: []replyBlock{{kind: "thinking", text: "abcdef", signature: "sig"}}})
	x.applyTranscript(transcriptEvent{kind: "text", msgID: "n", stopReason: "end_turn", blocks: []replyBlock{{kind: "text", text: "answer"}}})
	x.applyTap(tapEvent{stream: 1, kind: "thinking_delta", text: "def"})
	x.applyTap(tapEvent{stream: 1, kind: "signature_delta", text: "sig"})
	x.applyTap(tapEvent{stream: 1, kind: "content_block_stop"})
	x.applyTap(tapEvent{stream: 1, kind: "message_delta", stopReason: "tool_use"})
	x.applyTap(tapEvent{stream: 1, kind: "message_stop"})
	out := x.finish()
	if len(out.blocks) != 2 || out.blocks[0].text != "abcdef" || out.blocks[0].signature != "sig" || out.blocks[1].text != "answer" || out.StopReason != "end_turn" {
		t.Fatalf("blocks %+v", out.blocks)
	}
}
