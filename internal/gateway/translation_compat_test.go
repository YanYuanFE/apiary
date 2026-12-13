package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

func TestTranslatedHeartbeat(t *testing.T) {
	for _, stream := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			r, w := io.Pipe()
			defer r.Close()
			go func() {
				defer w.Close()
				io.WriteString(w, "data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"start\"}}\n\n")
				time.Sleep(31 * time.Second)
				io.WriteString(w, "data: {\"type\":\"message_stop\"}\n\n")
			}()
			resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: r}
			rec := httptest.NewRecorder()
			TranslateUpstreamResponse(t.Context(), provider.ProtocolResponses, provider.ProtocolMessages, "claude", stream, resp, rec, nil, nil, nil)
			body := rec.Body.String()
			if !strings.Contains(body, "start") || !strings.Contains(body, `"status":"completed"`) {
				t.Error(body)
			}
			if stream {
				if strings.Count(body, ": keepalive\n\n") != 2 || strings.Index(body, "start") > strings.Index(body, ": keepalive") ||
					strings.LastIndex(body, ": keepalive") > strings.Index(body, "response.completed") {
					t.Error(body)
				}
			} else if !json.Valid(rec.Body.Bytes()) {
				t.Error(body)
			}
		})
	}
}

func TestTranslatedCancelDuringRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, w := io.Pipe()
		defer w.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			time.Sleep(16 * time.Second)
			cancel()
		}()
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: r}
		rec := httptest.NewRecorder()
		TranslateUpstreamResponse(ctx, provider.ProtocolChat, provider.ProtocolResponses, "gpt", true, resp, rec, nil, nil, nil)
		if rec.Body.String() != ": keepalive\n\n" {
			t.Fatal(rec.Body.String())
		}
	})
}

func TestAgyUsageTranslation(t *testing.T) {
	const wire = `data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}

: apiary-usage in=8 out=4 cc=2 cr=16

data: [DONE]

`
	for _, stream := range []bool{false, true} {
		for _, dst := range []provider.Protocol{provider.ProtocolMessages, provider.ProtocolResponses} {
			for _, sse := range []bool{false, true} {
				rec := httptest.NewRecorder()
				resp := &http.Response{StatusCode: 200, Header: make(http.Header)}
				if sse {
					resp.Header.Set("Content-Type", "text/event-stream")
					resp.Body = io.NopCloser(strings.NewReader(wire))
				} else {
					resp.Header.Set("Content-Type", "application/json")
					resp.Header.Set("X-Apiary-Usage", "in=8,out=4,cc=2,cr=16")
					resp.Body = io.NopCloser(strings.NewReader(`{"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`))
				}
				var got [4]int64
				TranslateUpstreamResponse(t.Context(), dst, provider.ProtocolChat, "agy", stream, resp, rec, nil, func(in, out, cc, cr int64) {
					got = [4]int64{in, out, cc, cr}
				}, nil)
				if got != [4]int64{8, 4, 2, 16} {
					t.Errorf("callback changed native usage: %v", got)
				}
				want := []string{`"input_tokens":8`, `"cache_creation_input_tokens":2`, `"cache_read_input_tokens":16`}
				if dst == provider.ProtocolResponses {
					want = []string{`"input_tokens":26`, `"total_tokens":30`, `"cached_tokens":16`, `"cache_write_tokens":2`}
				}
				for _, k := range want {
					if !strings.Contains(rec.Body.String(), k) {
						t.Fatalf("SSE %v, stream %v, missing %s: %s", sse, stream, k, rec.Body.String())
					}
				}
			}
		}
	}
}

func TestTranslatedChatUsageOnly(t *testing.T) {
	const usage = `data: {"choices":[{"delta":{"role":"assistant","content":""},"finish_reason":null}]}

data: {"choices":[],"usage":{"prompt_tokens":900,"completion_tokens":24}}

data: [DONE]

`
	for _, stream := range []bool{false, true} {
		empty := convertedSSE(provider.ProtocolChat, provider.ProtocolResponses, usage, stream)
		if strings.Contains(empty, "response.completed") || !strings.Contains(empty, "empty reply") {
			t.Error(empty)
		}
		for _, reply := range []string{strings.Replace(usage, `"finish_reason":null`, `"finish_reason":"stop"`, 1), strings.Replace(usage, `"content":""`, `"content":"ok"`, 1)} {
			if got := convertedSSE(provider.ProtocolChat, provider.ProtocolResponses, reply, stream); !strings.Contains(got, `"status":"completed"`) {
				t.Error(got)
			}
		}
	}
}

func TestTranslatedThinkingSignature(t *testing.T) {
	const wire = `data: {"choices":[{"delta":{"reasoning_content":"hmm","content":"ok"},"finish_reason":"stop"}]}

data: [DONE]

`
	for _, stream := range []bool{false, true} {
		got := convertedSSE(provider.ProtocolChat, provider.ProtocolMessages, wire, stream)
		if !strings.Contains(got, `"signature":""`) || !strings.Contains(got, "hmm") {
			t.Error(got)
		}
	}
	got, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolMessages, []byte(`{"messages":[{"role":"assistant","reasoning_content":"hmm","content":"ok"}]}`), "")
	if err != nil || !strings.Contains(string(got), `"signature":""`) {
		t.Fatal(err, string(got))
	}
}

func TestTranslatedStrictTools(t *testing.T) {
	for src, raw := range map[provider.Protocol]string{
		provider.ProtocolChat:     `{"tools":[{"type":"function","function":{"name":"value","parameters":{"type":"object","properties":{"value":{"oneOf":[{"type":"integer"},{"type":"string"}]}}}}},{"type":"function","function":{"name":"explicit","strict":true}}]}`,
		provider.ProtocolMessages: `{"tools":[{"name":"value","input_schema":{"type":"object","properties":{"value":{"oneOf":[{"type":"integer"},{"type":"string"}]}}}},{"name":"explicit","strict":true}]}`,
	} {
		got, _, err := TranslateRequestBody(src, provider.ProtocolResponses, []byte(raw), "")
		var r struct{ Tools []struct{ Strict *bool } }
		if err != nil || json.Unmarshal(got, &r) != nil || len(r.Tools) != 2 || r.Tools[0].Strict == nil || *r.Tools[0].Strict || r.Tools[1].Strict == nil || !*r.Tools[1].Strict || !strings.Contains(string(got), "oneOf") {
			t.Error(src, err, string(got))
		}
	}
}

func TestTranslatedResponseImageReference(t *testing.T) {
	const image = `{"type":"input_image","file_id":"file-abc"}`
	const withImage = `{"role":"user","content":[{"type":"input_text","text":"read"},` + image + `]}`
	const current = `{"input":[` + withImage + `]}`
	native, _, err := TranslateRequestBody(provider.ProtocolResponses, provider.ProtocolResponses, []byte(current), "")
	if err != nil || string(native) != current {
		t.Fatal(err, string(native))
	}
	for _, dst := range []provider.Protocol{provider.ProtocolChat, provider.ProtocolMessages} {
		for _, raw := range []string{current, `{"input":[` + image + `]}`} {
			if got, _, err := TranslateRequestBody(provider.ProtocolResponses, dst, []byte(raw), ""); err == nil || !strings.Contains(err.Error(), "image") {
				t.Fatal(dst, string(got), err)
			}
		}
		for _, raw := range []string{
			`{"input":[` + withImage + `,{"role":"assistant","content":"seen"},{"role":"user","content":"now"}]}`,
			`{"input":[{"type":"function_call","name":"read","call_id":"a","arguments":"{}"},{"type":"function_call_output","call_id":"a","output":[{"type":"input_text","text":"now"},` + image + `]}]}`,
		} {
			got, _, err := TranslateRequestBody(provider.ProtocolResponses, dst, []byte(raw), "")
			if err != nil || !strings.Contains(string(got), "Image omitted") || !strings.Contains(string(got), "now") || strings.Contains(string(got), "file-abc") {
				t.Fatal(dst, err, string(got))
			}
		}
	}
}

func TestTranslatedBillingSeparateFromPublicUsage(t *testing.T) {
	const start = `data: {"type":"message_start","message":{"usage":{"input_tokens":8,"cache_creation_input_tokens":2,"cache_read_input_tokens":16}}}

data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"ok"}}

`
	const end = `data: {"type":"message_delta","usage":{"output_tokens":4},"delta":{"stop_reason":"end_turn"}}

data: {"type":"message_stop"}

`
	for _, private := range []struct {
		report string
		want   [4]int64
	}{
		{"in=0 out=0 cc=0 cr=0", [4]int64{}},
		{"in=3 out=2 cc=1 cr=4", [4]int64{3, 2, 1, 4}},
	} {
		comment := ": apiary-usage " + private.report + "\n\n"
		for _, src := range []string{comment + start + end, start + comment + end, start + end + comment, start + end, `{"type":"message","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":8,"output_tokens":4,"cache_creation_input_tokens":2,"cache_read_input_tokens":16}}`} {
			for _, stream := range []bool{true, false} {
				resp := &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(src))}
				if !strings.HasPrefix(src, "{") {
					resp.Header.Set("Content-Type", "text/event-stream")
				}
				if !strings.Contains(src, "apiary-usage") {
					resp.Header.Set("X-Apiary-Usage", strings.ReplaceAll(private.report, " ", ","))
				}
				var calls int
				var got [4]int64
				rec := httptest.NewRecorder()
				TranslateUpstreamResponse(t.Context(), provider.ProtocolResponses, provider.ProtocolMessages, "claude", stream, resp, rec, nil, func(in, out, cc, cr int64) {
					calls++
					got = [4]int64{in, out, cc, cr}
				}, nil)
				if calls != 1 || got != private.want || !strings.Contains(rec.Body.String(), `"total_tokens":30`) || strings.Contains(rec.Body.String(), "apiary-usage") {
					t.Fatalf("billed %v in %d calls, expected %v, public reply %s", got, calls, private.want, rec.Body.String())
				}
			}
		}
	}
}

func TestTranslatedLiteToolsAndEffort(t *testing.T) {
	const wire = `{"model":"m","reasoning":{"effort":"low"},"input":[
		{"type":"additional_tools","role":"developer","tools":[
			{"type":"tool_search","execution":"client"},
			{"type":"namespace","name":"functions","tools":[{"type":"function","name":"shell"},{"type":"custom","name":"patch"}]},
			{"type":"namespace","name":"notes","tools":[{"type":"function","name":"read"}]}]},
		{"role":"developer","content":"Use the tools."},
		{"role":"user","content":"Look."},
		{"type":"configuration_update","reasoning":{"effort":"medium"}},
		{"type":"function_call","namespace":"functions","name":"shell","call_id":"c1","arguments":"{}"},
		{"type":"function_call_output","call_id":"c1","output":"report.txt"},
		{"type":"configuration_update","reasoning":{"effort":"xhigh"}}]}`
	for _, dst := range []provider.Protocol{provider.ProtocolMessages, provider.ProtocolChat} {
		var tr protocolTranslation
		b, _, err := tr.request(provider.ProtocolResponses, dst, []byte(wire), "")
		if err != nil {
			t.Fatal(err)
		}
		got := string(b)
		for _, want := range []string{"tool_search", "notes__read", "patch", `"name":"shell"`, "xhigh", "Use the tools.", "report.txt"} {
			if !strings.Contains(got, want) {
				t.Errorf("missing %q in %s", want, got)
			}
		}
		if strings.Contains(got, "functions__") || strings.Contains(got, "additional_tools") || tr.tools["patch"].kind != "custom" || tr.tools["notes__read"].namespace != "notes" {
			t.Error(got, tr.tools)
		}
	}
}

func TestTranslatedMessagesWholeAndServerToolInput(t *testing.T) {
	const wire = `data: {"type":"content_block_start","index":0,"content_block":{"type":"server_tool_use","id":"s","name":"web_search","input":{}}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"query\":\"internal\"}"}}

data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"t","name":"read","input":{"path":"report.txt"}}}

data: {"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"path\":\"report.txt\"}"}}

data: {"type":"message_stop"}

`
	for _, stream := range []bool{true, false} {
		got := convertedSSE(provider.ProtocolMessages, provider.ProtocolChat, wire, stream)
		if strings.Contains(got, "internal") || strings.Count(got, "report.txt") != 1 || !strings.Contains(got, `"finish_reason":"tool_calls"`) {
			t.Fatal(got)
		}
	}
}

func TestTranslatedSingleChatChoice(t *testing.T) {
	const wire = `data: {"choices":[{"index":3,"delta":{"reasoning":"thinking once"}},{"index":1,"delta":{"content":"other answer"}}]}

data: {"choices":[{"index":"3","delta":{"content":[{"type":"thinking","thinking":[{"text":"typed thought"}]},{"type":"text","text":"selected answer"}]},"finish_reason":"stop"},{"index":1,"delta":{},"finish_reason":"error"}]}

data: [DONE]

`
	for _, stream := range []bool{true, false} {
		got := convertedSSE(provider.ProtocolChat, provider.ProtocolResponses, wire, stream)
		for _, want := range []string{"thinking once", "typed thought", "selected answer", `"status":"completed"`, `"parallel_tool_calls":true`, `"tool_choice":"auto"`, `"tools":[]`} {
			if !strings.Contains(got, want) || strings.Contains(got, "other answer") {
				t.Fatal(got)
			}
		}
	}
}
