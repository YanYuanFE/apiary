package gateway

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

const missingChatIDs = `{"model":"claude-sonnet-4-5","extension":9007199254740993,"messages":[
{"role":"user","content":"go"},
{"role":"assistant","tool_calls":[{"id":"","type":"function","function":{"name":"a","arguments":"{}"}},{"id":null,"type":"function","function":{"name":"b","arguments":"{}"}}]},
{"role":"tool","tool_call_id":"","content":"ONE"},{"role":"tool","content":"TWO"}]}`

func TestMissingChatIDsPreserveParallelAnswers(t *testing.T) {
	// Same placement and argument strings as Magpie's placedCallID.
	want := []string{"call_c287a52b7c876dbe418d90e5", "call_6c96872b2cd795c30405f3de"}
	for _, dst := range []provider.Protocol{provider.ProtocolChat, provider.ProtocolMessages, provider.ProtocolResponses} {
		got, _, err := TranslateRequestBody(provider.ProtocolChat, dst, []byte(missingChatIDs), "")
		if err != nil || !slices.Equal(extractIncomingToolUseIDs(got), want) {
			t.Fatal(dst, err, string(got))
		}
		for _, id := range want {
			if strings.Count(string(got), id) != 2 {
				t.Fatal(dst, string(got))
			}
		}
		if !strings.Contains(string(got), "ONE") || !strings.Contains(string(got), "TWO") || dst == provider.ProtocolChat && !strings.Contains(string(got), "9007199254740993") {
			t.Fatal(dst, string(got))
		}
	}
	// An explicit ID and answer in the middle do not consume an unnamed slot.
	declared := strings.Replace(missingChatIDs, `{"id":null`, `{"id":"keep","function":{"name":"k"}},{"id":null`, 1)
	mixed := strings.Replace(declared, `{"role":"tool","content":"TWO"}`, `{"role":"tool","tool_call_id":"keep","content":"K"},{"role":"tool","content":"TWO"}`, 1)
	repaired := repairChatBody([]byte(mixed), false)
	ids := extractIncomingToolUseIDs(repaired)
	if len(ids) != 3 || ids[0] != want[0] || ids[1] != "keep" || ids[2] == "" || ids[2] == ids[0] {
		t.Fatal(string(repaired))
	}
	valid := "  " + string(repaired)
	out, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolChat, []byte(valid), "")
	if err != nil || string(out) != valid {
		t.Fatal(err, string(out))
	}
}

func TestMissingChatIDsBeforeWakeup(t *testing.T) {
	var session string
	gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, func(ctx context.Context, _ scheduler.Seat, _ *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
		session = getInternalSessionID(ctx)
		if len(extractIncomingToolUseIDs(b)) != 2 {
			t.Error(string(b))
		}
		w.WriteHeader(200)
		return 200, false
	})
	gk, err := gw.Store.LookupGatewayKey(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	const declaration = `{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":[{"type":"text","text":"go"}]},{"role":"assistant","content":[{"type":"tool_use","name":"a","input":{},"id":"a1"},{"type":"tool_use","name":"b","input":{},"id":"b1"}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"a1","content":"ONE"},{"type":"tool_result","tool_use_id":"b1","content":"TWO"}]}]}`
	digest, ids := claudebridge.ToolResultMatch([]byte(declaration), gk.ID, hashSessionAffinityKey(gk.ID, "same-chat"))
	for i, id := range ids {
		gw.registerParkedCall(gk.ID, id, "a", "session", "claude-sonnet-4-5", "a1", time.Minute, toolProof{digest, i})
	}
	rec := parityPost(gw, key, "/v1/chat/completions", missingChatIDs)
	if rec.Code != 200 || session != "session" || len(gw.parkedCalls) != 0 {
		t.Fatal(rec.Code, session, rec.Body.String())
	}
}

func TestMissingChatReplyIDDoesNotCollide(t *testing.T) {
	const wire = `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"a","arguments":"{}"}},{"index":1,"id":"call_1","function":{"name":"b","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}

`
	for _, stream := range []bool{true, false} {
		msg := convertedSSE(provider.ProtocolChat, provider.ProtocolMessages, wire, stream)
		if strings.Count(msg, `"id":"call_`) != 2 || strings.Count(msg, `"id":"call_1"`) != 1 {
			t.Fatal(msg)
		}
		items := translatedOutput(t, convertedSSE(provider.ProtocolChat, provider.ProtocolResponses, wire, stream), stream)
		if len(items) != 2 || items[0]["name"] != "a" || items[0]["call_id"] == "call_1" || items[1]["call_id"] != "call_1" {
			t.Fatal(items)
		}
	}
}

func TestTranslatedReplyIDs(t *testing.T) {
	const messages = `data: {"type":"message_start","message":{"id":"msg_abc"}}

data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"ok"}}

data: {"type":"message_stop"}

`
	for _, stream := range []bool{true, false} {
		for dst, id := range map[provider.Protocol]string{provider.ProtocolChat: "chatcmpl-msg_abc", provider.ProtocolResponses: "resp_msg_abc"} {
			got := convertedSSE(provider.ProtocolMessages, dst, messages, stream)
			if !strings.Contains(got, `"id":"`+id+`"`) || strings.Contains(got, "apiary_") {
				t.Error(dst, got)
			}
		}
	}
}

func TestResponsesCancelledAndOuterError(t *testing.T) {
	const text = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n"
	for _, tc := range []struct{ terminal, code string }{
		{`{"type":"response.cancelled"}`, "upstream_cancelled"},
		{`{"type":"response.done","response":{"status":"cancelled"}}`, "upstream_cancelled"},
		{`{"type":"response.completed","error":{"code":"rate_limit_error","message":"slow down"},"response":{"status":"completed"}}`, "rate_limit_error"},
	} {
		for _, dst := range []provider.Protocol{provider.ProtocolMessages, provider.ProtocolChat} {
			for _, stream := range []bool{true, false} {
				got := convertedSSE(provider.ProtocolResponses, dst, text+"data: "+tc.terminal+"\n\n", stream)
				if !strings.Contains(got, tc.code) || strings.Contains(got, "[DONE]") || strings.Contains(got, "message_stop") || strings.Contains(got, "finish_reason") {
					t.Error(dst, got)
				}
			}
		}
	}
}
