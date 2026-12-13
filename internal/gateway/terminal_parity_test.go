package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
)

func TestHistoryTerminalVariants(t *testing.T) {
	for _, tc := range []struct {
		event, typ, status, socket string
		want                       bool
	}{
		{"response.completed", "", "completed", "", true},
		{"response.completed", "", "completed", "ws", true},
		{"", "response.done", "completed", "", true},
		{"", "response.done", "completed", "ws", true},
		{"response.incomplete", "", "incomplete", "", true},
		{"", "response.incomplete", "incomplete", "ws", false},
		{"response.incomplete", "", "", "ws", false},
		{"", "response.failed", "failed", "", false},
		{"", "response.cancelled", "cancelled", "", false},
		{"response.completed", "response.failed", "failed", "", false},
	} {
		var h responseHistory
		scope := historyScope{key: "one", socket: tc.socket}
		w := historyWriter{ResponseWriter: httptest.NewRecorder(), turn: &historyTurn{scope: scope}}
		w.Header().Set("Content-Type", "text/event-stream")
		raw := fmt.Sprintf("event: response.output_item.done\r\ndata: {\"item\":{\"type\":\"message\",\"content\":\"hello\"}}\r\n\r\nevent: %s\r\ndata: {\"type\":%q,\r\ndata: \"response\":{\"id\":\"r\",\"status\":%q}}", tc.event, tc.typ, tc.status)
		for i := 0; i < len(raw); i += 7 {
			w.Write([]byte(raw[i:min(i+7, len(raw))]))
		}
		w.save(&h)
		b, _, err := h.prepare(scope, []byte(`{"previous_response_id":"r","input":"again"}`), false)
		if (err == nil) != tc.want || tc.want && !strings.Contains(string(b), "hello") {
			t.Errorf("%+v got %s %v", tc, b, err)
		}
	}
}

func TestResponsesArgsReplacement(t *testing.T) {
	raw := `data: {"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc","call_id":"call","name":"read"}}

data: {"type":"response.function_call_arguments.delta","item_id":"fc","delta":"{}"}

data: {"type":"response.function_call_arguments.done","output_index":0,"arguments":"{\"page\":2}"}

data: {"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","id":"fc","call_id":"call","name":"read","arguments":"{\"page\":2,\"more\":true}"}}

data: {"type":"response.completed","response":{"output":[]}}

`
	for _, to := range []provider.Protocol{provider.ProtocolMessages, provider.ProtocolChat} {
		for _, stream := range []bool{true, false} {
			got := convertedSSE(provider.ProtocolResponses, to, raw, stream)
			if strings.Count(got, "page") != 1 || strings.Count(got, "more") != 1 || strings.Contains(got, `"arguments":"{}"`) {
				t.Error(to, stream, got)
			}
		}
	}
}

func TestResponsesOpenArgsStream(t *testing.T) {
	rec := httptest.NewRecorder()
	c := newIRCollector(provider.ProtocolChat, "test", true, rec)
	send := func(s string) { feedSSEEvent(provider.ProtocolResponses, "", []byte(s), c) }
	send(`{"type":"response.output_item.added","item":{"type":"function_call","call_id":"a","name":"f"}}`)
	send(`{"type":"response.function_call_arguments.delta","delta":"{\"name\":\"}x\""}`)
	if !strings.Contains(rec.Body.String(), "name\\") {
		t.Fatal(rec.Body.String())
	}
	send(`{"type":"response.function_call_arguments.delta","delta":"}"}`)
	send(`{"type":"response.output_item.done","item":{"type":"function_call","name":"f","call_id":"a","arguments":"{\"name\":\"}x\",\"n\":1}"}}`)
	send(`{"type":"response.completed","response":{}}`)
	c.finish()
	var got strings.Builder
	for s := range strings.SplitSeq(rec.Body.String(), "\n") {
		var e struct {
			Choices []struct {
				Delta struct {
					Calls []struct{ Function struct{ Arguments string } } `json:"tool_calls"`
				}
			}
		}
		if json.Unmarshal([]byte(strings.TrimPrefix(s, "data: ")), &e) == nil && len(e.Choices) > 0 {
			for _, call := range e.Choices[0].Delta.Calls {
				got.WriteString(call.Function.Arguments)
			}
		}
	}
	if got.String() != `{"name":"}x","n":1}` {
		t.Fatal(rec.Body.String())
	}
}

func TestCacheWritesAcrossProtocols(t *testing.T) {
	const raw = `data: {"type":"response.completed","response":{"status":"completed","output_text":"done","usage":{"input_tokens":130000,"output_tokens":400,"input_tokens_details":{"cached_tokens":113000,"cache_write_tokens":9000},"output_tokens_details":{"reasoning_tokens":50}}}}

`
	const claude = `data: {"type":"message_start","message":{"usage":{"input_tokens":8000,"cache_read_input_tokens":113000,"cache_creation_input_tokens":9000}}}

data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":400}}

data: {"type":"message_stop"}

`
	for _, stream := range []bool{true, false} {
		got := convertedSSE(provider.ProtocolResponses, provider.ProtocolMessages, raw, stream)
		if !strings.Contains(got, `"input_tokens":8000`) || !strings.Contains(got, `"cache_creation_input_tokens":9000`) {
			t.Error(got)
		}
		for _, dst := range []provider.Protocol{provider.ProtocolChat, provider.ProtocolResponses} {
			got := convertedSSE(provider.ProtocolMessages, dst, claude, stream)
			if !strings.Contains(got, `"cache_write_tokens":9000`) || !strings.Contains(got, `"total_tokens":130400`) {
				t.Error(got)
			}
		}
	}
}

func TestNativeStreamCutFailsAndLogs(t *testing.T) {
	for _, tc := range []struct {
		p                 provider.ProviderName
		path, body, delta string
	}{
		{provider.ProviderAgy, "/v1beta/models/gemini-3.8-flash:streamGenerateContent?alt=sse", `{"contents":[{"parts":[{"text":"hi"}]}]}`, `{"id":"c1","choices":[{"delta":{"content":"partial"}}]}`},
		{provider.ProviderAgy, "/v1/chat/completions", `{"model":"gemini-3.8-flash","stream":true,"messages":[{"role":"user","content":"hi"}]}`, `{"id":"c1","choices":[{"delta":{"content":"partial"}}]}`},
		{provider.ProviderClaudeCode, "/v1/messages", `{"model":"claude-sonnet-4-5","stream":true,"max_tokens":60,"messages":[{"role":"user","content":"hi"}]}`, `{"type":"content_block_delta","delta":{"type":"text_delta","text":"partial"}}`},
	} {
		gw, key, _ := parityGateway(t, tc.p, func(ctx context.Context, seat scheduler.Seat, r *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: "+tc.delta+"\n\n")
			return 200, false
		})
		rec := parityPost(gw, key, tc.path, tc.body)
		logs, _, e := gw.Store.QueryRequestLogs(context.Background(), store.RequestLogsFilter{})
		if e != nil || len(logs) < 1 {
			t.Error(e, rec.Body.String())
			continue
		}
		if logs[0].StatusCode != 502 || !strings.Contains(rec.Body.String(), `"error"`) {
			t.Errorf("%s stored=%d TTFT=%d response=%s", tc.path, logs[0].StatusCode, logs[0].TTFTMs, rec.Body.String())
		}
	}
}
func TestPeekRejectsPreludeWithoutPayload(t *testing.T) {
	for _, e := range []string{`{"type":"response.created","response":{"id":"r1"}}`, `{"type":"message_start"}`, `{"choices":[{"delta":{"role":"assistant"}}]}`} {
		if !peekSSEBeforeCommit(strings.NewReader("data: " + e + "\n\n")).failed {
			t.Error("committed leading event", e)
		}
	}
}

func TestResponseEventPayloadTakesPrecedence(t *testing.T) {
	g, k, _ := parityGateway(t, provider.ProviderCodex, func(c context.Context, s scheduler.Seat, r *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: message\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"ok\",\"status\":\"completed\",\"output\":[]}}\n\n")
		return 200, false
	})
	r := parityPost(g, k, "/v1/responses", `{"model":"codex/gpt-5.4","stream":true,"input":"hello"}`)
	if !strings.Contains(r.Body.String(), "response.completed") {
		t.Fatalf("%d %s", r.Code, r.Body.String())
	}
}

func TestHistoryKeepsSparseOutputAndIDOnlyTerminals(t *testing.T) {
	for _, sparse := range []bool{true, false} {
		var history responseHistory
		scope := historyScope{key: "k"}
		_, turn, err := history.prepare(scope, []byte(`{"input":"hi"}`), false)
		if err != nil {
			t.Fatal(err)
		}
		w := historyWriter{ResponseWriter: httptest.NewRecorder(), turn: turn}
		w.Header().Set("Content-Type", "text/event-stream")
		if sparse {
			for _, idx := range []int{12, 4} {
				fmt.Fprintf(&w, "data: {\"type\":\"response.output_item.done\",\"output_index\":%d,\"item\":{\"id\":\"msg%d\"}}\n\n", idx, idx)
			}
		}
		fmt.Fprint(&w, `data: {"type":"response.completed","response":{"id":"r","status":"completed","usage":{"input_tokens":3,"output_tokens":1}}}`)
		w.save(&history)
		body, _, err := history.prepare(scope, []byte(`{"input":"bye","previous_response_id":"r"}`), false)
		out := string(body)
		if err != nil || !strings.Contains(out, `"content":"hi"`) || sparse && (strings.Index(out, "msg4") < 0 || strings.Index(out, "msg4") > strings.Index(out, "msg12")) {
			t.Fatal(out, err)
		}
	}
}
