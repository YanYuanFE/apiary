package gateway

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

func TestTranslatedParallelChatSlots(t *testing.T) {
	const a = `"id":"a","function":{"name":"one","arguments":"{\"a\":1}"}`
	const b = `"id":"b","function":{"name":"two","arguments":"{\"b\":2}"}`
	for _, calls := range []string{
		`[{` + a + `},{` + b + `}]`,
		`[{"index":0,` + a + `},{"index":0,` + b + `}]`,
	} {
		stream := `data: {"choices":[{"delta":{"tool_calls":` + calls + `},"finish_reason":"tool_calls"}]}

`
		for _, dst := range []provider.Protocol{provider.ProtocolMessages, provider.ProtocolResponses} {
			for _, live := range []bool{false, true} {
				got := convertedSSE(provider.ProtocolChat, dst, stream, live)
				if !strings.Contains(got, `"name":"one"`) || !strings.Contains(got, `"name":"two"`) || !strings.Contains(got, ":1}") || !strings.Contains(got, ":2}") || strings.Contains(got, "}{") {
					t.Error(dst, live, got)
				}
			}
		}
	}
}

func TestMessagesIDsAcrossToolCallback(t *testing.T) {
	for _, raw := range []string{"Bash:0#a65b", "call_1", "mp_abc"} {
		wire := fmt.Sprintf(`data: {"id":"chatcmpl-abc","choices":[{"delta":{"tool_calls":[{"id":%q,"function":{"name":"one","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}

`, raw)
		want := "mp_" + base64.RawURLEncoding.EncodeToString([]byte(raw))
		if raw == "call_1" {
			want = raw
		}
		for _, stream := range []bool{true, false} {
			got := convertedSSE(provider.ProtocolChat, provider.ProtocolMessages, wire, stream)
			if !strings.Contains(got, `"id":"msg_abc"`) || !strings.Contains(got, `"id":"`+want+`"`) {
				t.Fatal(got)
			}
		}
		body := []byte(fmt.Sprintf(`{"messages":[{"role":"assistant","content":[{"type":"tool_use","id":%q,"name":"one","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":%q,"content":"ok"}]}],"extra":9007199254740993}`, want, want))
		if ids := extractIncomingToolUseIDs(body); len(ids) != 1 || ids[0] != raw {
			t.Fatal(ids)
		}
		for _, dst := range []provider.Protocol{provider.ProtocolMessages, provider.ProtocolChat, provider.ProtocolResponses} {
			tr := protocolTranslation{liveTools: true}
			got, _, err := tr.request(provider.ProtocolMessages, dst, body, "")
			if err != nil || strings.Count(string(got), fmt.Sprintf("%q", raw)) != 2 || dst == provider.ProtocolMessages && !strings.Contains(string(got), "9007199254740993") {
				t.Error(dst, err, string(got))
			}
		}
	}
}

func TestMessagesExchangeRepairAndLiveSiblings(t *testing.T) {
	const first = `{"input":[{"type":"function_call","name":"f","call_id":"a:1"},{"type":"function_call","name":"g","call_id":"b"},{"type":"function_call_output","call_id":"a:1","output":"A"}`
	for _, tc := range []struct {
		live        bool
		rest        string
		count       int
		interrupted bool
	}{
		{true, "", 1, false}, {false, "", 2, true},
		{false, `,{"type":"function_call_output","call_id":"b","output":"B"},{"type":"function_call_output","call_id":"b","output":"duplicate"}`, 2, false},
	} {
		tr := protocolTranslation{liveTools: tc.live}
		got, _, err := tr.request(provider.ProtocolResponses, provider.ProtocolMessages, []byte(first+tc.rest+"]}"), "")
		s := string(got)
		id := "a:1"
		if !tc.live {
			id = "mp_YTox"
		}
		if err != nil || strings.Count(s, `"role":"user"`) != 1 || strings.Count(s, `"type":"tool_result"`) != tc.count || strings.Count(s, fmt.Sprintf("%q", id)) != 2 || strings.Contains(s, "interrupted") != tc.interrupted || strings.Contains(s, "duplicate") {
			t.Error(err, s)
		}
	}
}

func TestTranslatedThinkingUsage(t *testing.T) {
	const messages = `data: {"type":"message_start","message":{"usage":{"input_tokens":3,"cache_read_input_tokens":5,"cache_creation":{"ephemeral_5m_input_tokens":7,"ephemeral_1h_input_tokens":11}}}}

data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":13,"output_tokens_details":{"thinking_tokens":9}}}

data: {"type":"message_stop"}

`
	const chat = `data: {"choices":[{"delta":{"content":"hello"}}],"usage":{"prompt_tokens":50,"prompt_tokens_details":{"cached_tokens":25,"cache_write_tokens":5}}}

data: {"choices":[{"delta":{},"finish_reason":"stop"}],"usage":{"completion_tokens":12,"completion_tokens_details":{"reasoning_tokens":9}}}

`
	for _, stream := range []bool{true, false} {
		for _, dst := range []provider.Protocol{provider.ProtocolChat, provider.ProtocolResponses} {
			got := convertedSSE(provider.ProtocolMessages, dst, messages, stream)
			if !strings.Contains(got, `"reasoning_tokens":9`) || !strings.Contains(got, `"cache_write_tokens":18`) || !strings.Contains(got, `"total_tokens":39`) {
				t.Error(got)
			}
		}
		got := convertedSSE(provider.ProtocolChat, provider.ProtocolMessages, chat, stream)
		if !strings.Contains(got, `"thinking_tokens":9`) || !strings.Contains(got, `"input_tokens":20`) || strings.Count(got, `"cache_read_input_tokens":25`) != map[bool]int{true: 2, false: 1}[stream] {
			t.Error(got)
		}
	}
}

func TestTranslatedQuietTimeout(t *testing.T) {
	for _, stream := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			r, w := io.Pipe()
			defer w.Close()
			go func() {
				time.Sleep(25 * time.Minute)
				io.WriteString(w, ": ping\n\n")
			}()
			resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: r}
			rec := httptest.NewRecorder()
			start := time.Now()
			TranslateUpstreamResponse(t.Context(), provider.ProtocolResponses, provider.ProtocolMessages, "m", stream, resp, rec, nil, nil, nil)
			got := rec.Body.String()
			if time.Since(start) != 55*time.Minute || strings.Count(got, "upstream_timeout") != 1 || !stream && rec.Code != 504 || stream && !strings.Contains(got, "event: response.failed") {
				t.Fatal(time.Since(start), rec.Code, got)
			}
		})
	}
}

func translatedOutput(t *testing.T, wire string, stream bool) []map[string]any {
	t.Helper()
	var response struct{ Output []map[string]any }
	if !stream {
		if err := json.Unmarshal([]byte(wire), &response); err != nil {
			t.Fatal(err, wire)
		}
		return response.Output
	}
	var done []map[string]any
	for line := range strings.SplitSeq(wire, "\n") {
		raw, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		var event struct {
			Type     string
			Item     map[string]any
			Response struct{ Output []map[string]any }
		}
		if err := json.Unmarshal([]byte(raw), &event); err != nil {
			t.Fatal(err, raw)
		}
		switch event.Type {
		case "response.output_item.done":
			done = append(done, event.Item)
		case "response.completed", "response.incomplete":
			response = event.Response
		}
	}
	if !reflect.DeepEqual(done, response.Output) {
		t.Fatal(wire)
	}
	return response.Output
}

func TestResponsesReasoningAcrossMessagesToolLoop(t *testing.T) {
	const wire = `data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"plan"}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig"}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"A"}}

data: {"type":"content_block_start","index":1,"content_block":{"type":"thinking","thinking":"","signature":"sigB"}}

data: {"type":"content_block_start","index":2,"content_block":{"type":"redacted_thinking","data":"redacted","extra":"keep"}}

data: {"type":"content_block_start","index":3,"content_block":{"type":"tool_use","id":"a","name":"run","input":{}}}

data: {"type":"content_block_stop","index":3}

data: {"type":"message_stop"}

`
	for _, stream := range []bool{true, false} {
		reply := convertedSSE(provider.ProtocolMessages, provider.ProtocolResponses, wire, stream)
		items := translatedOutput(t, reply, stream)
		if len(items) != 4 || items[3]["call_id"] != "a" || stream && strings.Count(reply, "event: response.reasoning_summary_part.added") != 1 {
			t.Fatal(reply)
		}
		for i, item := range items[:3] {
			summary, _ := item["summary"].([]any)
			enc, _ := item["encrypted_content"].(string)
			if !strings.HasPrefix(enc, "magpie-claude1:") || summary == nil || (len(summary) > 0) != (i == 0) {
				t.Fatal(item)
			}
			delete(item, "id")
		}
		items = append(items, map[string]any{"type": "function_call_output", "call_id": "a", "output": "result"})
		body, _ := json.Marshal(map[string]any{"input": items})
		out, _, err := TranslateRequestBody(provider.ProtocolResponses, provider.ProtocolMessages, body, "")
		var q struct {
			Messages []struct{ Content []map[string]any }
		}
		if err != nil || json.Unmarshal(out, &q) != nil || len(q.Messages) != 2 {
			t.Fatal(err, string(out))
		}
		blocks := q.Messages[0].Content
		if len(blocks) != 4 || blocks[0]["thinking"] != "plan" || blocks[0]["signature"] != "sigA" || blocks[1]["thinking"] != "" || blocks[1]["signature"] != "sigB" || blocks[2]["data"] != "redacted" || blocks[2]["extra"] != "keep" || blocks[3]["id"] != "a" {
			t.Fatal(string(out))
		}
		items = append(items, map[string]any{"type": "reasoning", "summary": []any{}, "encrypted_content": "native"})
		body, _ = json.Marshal(map[string]any{"input": items})
		out, _, err = TranslateRequestBody(provider.ProtocolResponses, provider.ProtocolResponses, body, "")
		if err != nil || strings.Contains(string(out), "magpie-claude1:") || !strings.Contains(string(out), "native") || !strings.Contains(string(out), "plan") || strings.Count(string(out), `"type":"reasoning"`) != 2 {
			t.Fatal(err, string(out))
		}
	}
}

func TestTranslatedResponsePhases(t *testing.T) {
	const start = `data: {"choices":[{"delta":{"content":"update"}}]}

data: {"choices":[{"delta":{"reasoning_content":"plan"}}]}

`
	for _, stream := range []bool{true, false} {
		for _, tc := range []struct {
			finish string
			phase  any
		}{
			{`{"delta":{},"finish_reason":"stop"}`, "final_answer"},
			{`{"delta":{},"finish_reason":"length"}`, nil},
			{`{"delta":{"tool_calls":[{"id":"a","function":{"name":"run","arguments":"{}"}}]},"finish_reason":"tool_calls"}`, "commentary"},
		} {
			wire := start + "data: {\"choices\":[" + tc.finish + "]}\n\n"
			got := convertedSSE(provider.ProtocolChat, provider.ProtocolResponses, wire, stream)
			items := translatedOutput(t, got, stream)
			if len(items) < 2 || items[0]["phase"] != tc.phase {
				t.Error(got)
			}
		}
	}
}

func TestNativeResponsePhases(t *testing.T) {
	const msg = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}],"extra":9007199254740993}`
	const reason = `{"type":"reasoning","summary":[]}`
	const preserved = `{"type":"message","phase":"custom"}`
	const reply = `{"object":"response","status":"completed","output":[` + msg + `,` + preserved + `,` + msg + `,` + reason + `]}`
	for _, stream := range []bool{false, true} {
		for _, codex := range []bool{false, true} {
			rec := httptest.NewRecorder()
			w := publicResponsesWriter{telemetryResponseWriter: &telemetryResponseWriter{ResponseWriter: rec, protocol: provider.ProtocolResponses}, native: true, allowExtra: codex}
			data := reply
			w.Header().Set("Content-Type", "application/json")
			if stream {
				w.Header().Set("Content-Type", "text/event-stream")
				data = ": keepalive\n\ndata: {\"type\":\"codex.extra\"}\n\n"
				for _, item := range []string{msg, preserved, msg, reason} {
					data += "id: event\r\nevent: response.output_item.done\r\ndata: {\"type\":\"response.output_item.done\",\r\ndata: \"item\":" + item + "}\r\n\r\n"
				}
				data += "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":" + reply + "}\n\n"
			}
			w.Header().Set("Content-Length", fmt.Sprint(len(data)))
			w.Header().Set("X-Request-Id", "trace")
			w.WriteHeader(http.StatusOK)
			for i := 0; i < len(data); i += 9 {
				if _, err := io.WriteString(&w, data[i:min(len(data), i+9)]); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.finish(); err != nil {
				t.Fatal(err)
			}
			got := rec.Body.String()
			h := rec.Result().Header
			if h.Get("Content-Length") != "" || h.Get("X-Request-Id") != "trace" || !strings.Contains(got, "9007199254740993") || !strings.Contains(got, `"annotations":[]`) || stream && (strings.Contains(got, "codex.extra") != codex || !strings.Contains(got, ": keepalive") || strings.Count(got, "id: event\r\n") != 4) {
				t.Fatal(h, got)
			}
			// The explicit phase may still be a multi-line SSE frame.
			items := translatedOutput(t, strings.ReplaceAll(got, ",\r\ndata: ", ","), stream)
			if len(items) != 4 || items[0]["phase"] != "commentary" || items[1]["phase"] != "custom" || items[2]["phase"] != "final_answer" {
				t.Fatal(got)
			}
		}
	}
}

func TestNativeResponseCutHasNoFinalPhase(t *testing.T) {
	for _, terminal := range []string{"", "response.failed", "response.incomplete", "response.cancelled", "error"} {
		rec := httptest.NewRecorder()
		w := publicResponsesWriter{telemetryResponseWriter: &telemetryResponseWriter{ResponseWriter: rec, protocol: provider.ProtocolResponses}, native: true}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(&w, "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"message\"}}\n\n")
		if terminal != "" {
			fmt.Fprintf(&w, "data: {\"type\":%q}\n\n", terminal)
		}
		if err := w.finish(); err != nil {
			t.Fatal(err)
		}
		got := rec.Body.String()
		if !strings.Contains(got, "response.output_item.done") || !strings.Contains(got, terminal) || strings.Contains(got, "phase") {
			t.Fatal(got)
		}
	}
}

func TestQuietResponseFlushesPendingPhaseBeforeError(t *testing.T) {
	rec := httptest.NewRecorder()
	w := publicResponsesWriter{telemetryResponseWriter: &telemetryResponseWriter{ResponseWriter: rec, protocol: provider.ProtocolResponses}, native: true}
	w.Header().Set("Content-Type", "text/event-stream")
	io.WriteString(&w, "data: {\"type\":\"response.output_item.done\",\"sequence_number\":11,\"item\":{\"type\":\"message\"}}\n\n")
	w.endQuietStream()
	if err := w.finish(); err != nil {
		t.Fatal(err)
	}
	got := rec.Body.String()
	if !strings.Contains(got, `"sequence_number":12`) || !strings.Contains(got, "response.output_item.done") || strings.Index(got, "response.output_item.done") > strings.Index(got, "response.failed") || strings.Contains(got, `"phase"`) || strings.Count(got, "upstream_timeout") != 1 {
		t.Fatal(got)
	}
}
