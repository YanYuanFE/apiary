package claudebridge

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestToolCallWaitsForArguments(t *testing.T) {
	for _, source := range []string{"tap", "transcript", "cancel"} {
		t.Run(source, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := &TUISession{IsRealClaude: true, txEventCh: make(chan transcriptEvent, 8), tapEventCh: make(chan tapEvent, 8), toolCallCh: make(chan ToolCallEvent, 4)}
				s.toolCallCh <- ToolCallEvent{CallID: "a", Name: "read", Arguments: []byte(`{"p":1}`)}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				go func() {
					time.Sleep(120 * time.Millisecond)
					s.toolCallCh <- ToolCallEvent{CallID: "b", Name: "read"}
					time.Sleep(800 * time.Millisecond)
					switch source {
					case "transcript":
						s.parseTranscriptRow([]byte(`{"type":"assistant","message":{"id":"m","stop_reason":"tool_use","content":[{"type":"tool_use","name":"read","id":"b","input":{"p":2}}]}}`))
					case "tap":
						for _, line := range []string{`{"s":3,"e":{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"b","name":"read","input":{}}}}`, `{"s":3,"e":{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"p\":"}}}`, `{"s":3,"e":{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"2}"}}}`, `{"s":3,"e":{"type":"content_block_stop","index":1}}`} {
							if e := parseTapLine([]byte(line)); e != nil {
								s.tapEventCh <- *e
							}
						}
					default:
						cancel()
					}
				}()
				res, err := s.collectFromTranscript(ctx, nil)
				if source == "cancel" {
					if !errors.Is(err, context.Canceled) {
						t.Error(res, err)
					}
					return
				}
				if err != nil || len(res.ToolCalls) != 2 || string(res.ToolCalls[1].Arguments) != `{"p":2}` {
					t.Error(res, err)
				}
			})
		})
	}
}
