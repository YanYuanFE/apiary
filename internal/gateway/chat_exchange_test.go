package gateway

import (
	"encoding/json"
	"github.com/apiary-dev/apiary/internal/provider"
	"strings"
	"testing"
)

func TestChatExchangePairing(t *testing.T) {
	for _, tc := range []struct {
		src        provider.Protocol
		body, want string
	}{
		{provider.ProtocolResponses, `{"input":[{"type":"function_call","call_id":"one","name":"f","arguments":"{}"},{"type":"function_call","call_id":"two","name":"g","arguments":"{}"},{"type":"function_call_output","call_id":"one","output":"ok"},{"role":"user","content":"continue"}]}`, "assistant tool:one tool:two user"},
		{provider.ProtocolChat, `{"extension":9007199254740993,"messages":[{"role":"assistant","tool_calls":[{"id":"one"}]},{"role":"assistant","tool_calls":[{"id":"two"}]},{"role":"system","content":"sys"},{"role":"tool","tool_call_id":"two","content":"2"},{"role":"tool","tool_call_id":"two","content":"duplicate"},{"role":"assistant","reasoning_content":"..."},{"role":"tool","tool_call_id":"one","content":"ok"}]}`, "assistant tool:one tool:two system"},
		{provider.ProtocolChat, `{"messages":[{"role":"user","content":"go"},{"role":"tool","tool_call_id":"unknown","content":"result"}]}`, "user"},
	} {
		b, _, err := TranslateRequestBody(tc.src, provider.ProtocolChat, []byte(tc.body), "")
		var q struct {
			Messages []struct {
				Role, Content string
				ID            string `json:"tool_call_id"`
			}
		}
		if err != nil || json.Unmarshal(b, &q) != nil {
			t.Fatal(string(b), err)
		}
		var got []string
		for _, m := range q.Messages {
			s := m.Role
			if m.ID != "" {
				s += ":" + m.ID
			}
			got = append(got, s)
		}
		if strings.Join(got, " ") != tc.want || strings.Contains(string(b), "duplicate") || strings.Contains(tc.body, "extension") && !strings.Contains(string(b), "9007199254740993") || tc.src == provider.ProtocolResponses && !strings.Contains(string(b), "interrupted") || tc.want == "user" && !strings.Contains(string(b), "result") {
			t.Error(string(b))
		}
	}
}
