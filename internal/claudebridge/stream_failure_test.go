package claudebridge

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestClaudePartialFailure(t *testing.T) {
	for _, mode := range []string{"tui", "print", "process exit"} {
		t.Run(mode, func(t *testing.T) {
			rec := httptest.NewRecorder()
			if mode == "tui" {
				s := &TUISession{SessionID: "mock", IsRealClaude: true, txEventCh: make(chan transcriptEvent, 2)}
				s.txEventCh <- transcriptEvent{kind: "text", text: "partial answer"}
				s.txEventCh <- transcriptEvent{kind: "error", errText: "Quota spent", errStatus: 429}
				new(WorkerHandler).respondFromTUITurn(t.Context(), rec, CanonicalTurn{Stream: true, Endpoint: EndpointMessages, Model: "sonnet"}, "mock", s, nil, true)
			} else {
				cli := filepath.Join(t.TempDir(), "mock")
				script := `#!/bin/sh
echo '{"type":"assistant","text":"partial answer"}'
`
				if mode == "print" {
					script += `echo '{"type":"result","is_error":true,"result":"Quota spent","api_error_status":429}'`
				} else {
					script += "exit 1"
				}
				if err := os.WriteFile(cli, []byte(script), 0700); err != nil {
					t.Fatal(err)
				}
				h := NewWorkerHandler(WorkerConfig{ClaudeBin: cli, DefaultMode: ModePrintFallback})
				defer h.Close()
				h.handleMessages(rec, httptest.NewRequest("POST", "/v1/messages", strings.NewReader(`{"stream":true,"messages":[{"role":"user","content":"hello"}]}`)))
			}
			data := rec.Body.String()
			if !strings.Contains(data, "partial answer") || !strings.Contains(data, "event: error") || strings.Contains(data, "message_stop") || strings.Contains(data, "end_turn") {
				t.Fatal(data)
			}
		})
	}
}

func TestClaudeResponsesFailedEnvelope(t *testing.T) {
	rec := httptest.NewRecorder()
	sw := newSSEWriter(rec, EndpointResponses, "sonnet", "s")
	sw.WriteTextDelta("partial")
	sw.Fail(429, "usage_limit_reached", "spent")
	_, tail, _ := strings.Cut(rec.Body.String(), "event: response.failed")
	for _, field := range []string{`"sequence_number":2`, `"model":"sonnet"`, `"id":"resp_` + sw.msgID + `"`, `"created_at":`, `"object":"response"`, `"output":[]`, `"code":"usage_limit_reached"`} {
		if !strings.Contains(tail, field) {
			t.Fatal(field, tail)
		}
	}
}
