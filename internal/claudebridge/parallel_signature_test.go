package claudebridge

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestParallelReplySignature(t *testing.T) {
	p := parallelResults{done: make(chan struct{}), result: &TurnResult{Thinking: "thought", ThinkingSig: "abc123", Text: "final"}}
	close(p.done)
	w := httptest.NewRecorder()
	p.reply(t.Context(), w, CanonicalTurn{Endpoint: EndpointMessages, Stream: true}, "id")
	wire := w.Body.String()
	if strings.Count(wire, "signature_delta") != 1 || strings.Index(wire, "abc123") > strings.Index(wire, "content_block_stop") {
		t.Fatal(wire)
	}
}

func TestEmptySignedThinkingKeepsBlockBoundaries(t *testing.T) {
	for _, source := range []string{"transcript", "tap"} {
		t.Run(source, func(t *testing.T) {
			s := transcriptSession()
			if source == "transcript" {
				s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"m","stop_reason":"end_turn","content":[
					{"type":"thinking","thinking":"","signature":"first"},
					{"type":"thinking","thinking":"","signature":"second"},
					{"type":"text","text":"done"}]}}`))
			} else {
				sendTapRows(t, s,
					`{"s":1,"e":{"type":"message_start","message":{"id":"m"}}}`,
					`{"s":1,"e":{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"fir"}}}`,
					`{"s":1,"e":{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"st"}}}`,
					`{"s":1,"e":{"type":"content_block_stop","index":0}}`,
					`{"s":1,"e":{"type":"content_block_start","index":1,"content_block":{"type":"thinking","thinking":"","signature":"second"}}}`,
					`{"s":1,"e":{"type":"content_block_stop","index":1}}`,
					`{"s":1,"e":{"type":"content_block_delta","index":2,"delta":{"type":"text_delta","text":"done"}}}`,
					`{"s":1,"e":{"type":"message_delta","delta":{"stop_reason":"end_turn"}}}`,
					`{"s":1,"e":{"type":"message_stop"}}`)
			}
			s.txEventCh <- transcriptEvent{kind: "done"}
			p := &parallelResults{done: make(chan struct{})}
			turn := CanonicalTurn{Stream: true, Endpoint: EndpointMessages, batch: p}
			owner := httptest.NewRecorder()
			new(WorkerHandler).respondFromTUITurn(t.Context(), owner, turn, "s", s, nil, true)
			if p.result == nil || len(p.result.blocks) != 3 || p.result.blocks[0].signature != "first" || p.result.blocks[1].signature != "second" {
				t.Fatalf("incorrect buffered reply: %+v", p.result)
			}
			close(p.done)
			sibling := httptest.NewRecorder()
			p.reply(t.Context(), sibling, turn, "s")
			for _, rec := range []*httptest.ResponseRecorder{owner, sibling} {
				wire := rec.Body.String()
				if strings.Count(wire, `"type":"thinking"`) != 2 || strings.Count(wire, "event: content_block_stop") != 3 ||
					strings.Index(wire, "signature_delta") < 0 || strings.Index(wire, "signature_delta") > strings.Index(wire, "event: content_block_stop") ||
					strings.Count(wire, `"signature":"second"`) != 1 || strings.Contains(wire, "thinking_delta") {
					t.Fatalf("lost or merged signed blocks: %s", wire)
				}
			}
		})
	}
}

func TestSharedMessagesKeepBlockOrderAndReportUsageOnce(t *testing.T) {
	r := &TurnResult{Usage: UsageMetrics{InputTokens: 17, OutputTokens: 5}, StopReason: "end_turn", blocks: []replyBlock{
		{kind: "text", text: "first"}, {kind: "thinking", estimated: 13, text: "analysis", signature: "sig1"},
		{kind: "redacted_thinking", text: "hidden"}, {kind: "text", text: "last"},
	}}
	for _, stream := range []bool{false, true} {
		p := parallelResults{done: make(chan struct{}), result: r}
		close(p.done)
		w := httptest.NewRecorder()
		p.reply(t.Context(), w, CanonicalTurn{Stream: stream, Endpoint: EndpointMessages}, "session")
		body := w.Body.String()
		if strings.Count(body, `"sig1"`) != 1 {
			t.Fatal(body)
		}
		last := -1
		for _, token := range []string{`"first"`, `"analysis"`, `"hidden"`, `"last"`, `"input_tokens":17`} {
			i := strings.Index(body, token)
			if i <= last {
				t.Fatalf("missing or misplaced %s in %s", token, body)
			}
			last = i
		}
		if stream && (!strings.Contains(body, `"estimated_tokens":13`) || !strings.Contains(body, ": apiary-usage in=0 out=0")) || !stream && w.Header().Get("X-Apiary-Usage") != "in=0,out=0,cc=0,cr=0" {
			t.Fatal(w.Header(), body)
		}
	}
}
