package gateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func TestGeminiPreservesToolInteger(t *testing.T) {
	for _, stream := range []bool{true, false} {
		rec := httptest.NewRecorder()
		a := newGeminiResponseAdapter(t.Context(), rec, "demo", stream, true, false)
		if stream {
			a.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(a, `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"get","arguments":"{\"id\":9007199254740993}"}}]},"finish_reason":"tool_calls"}]}

data: [DONE]

`)
		} else {
			a.Header().Set("Content-Type", "application/json")
			fmt.Fprint(a, `{"choices":[{"index":0,"message":{"tool_calls":[{"id":"call_1","function":{"name":"get","arguments":"{\"id\":9007199254740993}"}}]},"finish_reason":"tool_calls"}]}`)
		}
		a.Finish()
		if !strings.Contains(rec.Body.String(), "9007199254740993") {
			t.Fatal(rec.Body.String())
		}
	}
}

func TestTranslatePreservesQuotaError(t *testing.T) {
	const data = `data: {"choices":[{"delta":{"content":"hello"},"index":0}]}

data: {"type":"error","error":{"code":"agy_quota_reached","type":"rate_limit_error","message":"Individual quota reached","param":"model"}}

`
	for _, proto := range []provider.Protocol{provider.ProtocolResponses, provider.ProtocolMessages} {
		for _, stream := range []bool{false, true} {
			resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(data))}
			rec := httptest.NewRecorder()
			tw := &telemetryResponseWriter{ResponseWriter: rec}
			TranslateUpstreamResponse(t.Context(), proto, provider.ProtocolChat, "agy", stream, resp, tw, nil, nil, nil)
			code, msg := tw.extractError(rec.Code)
			if code != "agy_quota_reached" || !strings.Contains(rec.Body.String(), `"param":"model"`) || classifyStreamFailureStatus(code, msg) != 429 || !stream && rec.Code != 429 {
				t.Errorf("%v %v %d %s", proto, stream, rec.Code, rec.Body.String())
			}
		}
	}
}

func TestPartialClaudeFailureIsNotSaved(t *testing.T) {
	const wire = `data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial answer"}}

event: error
data: {"type":"error","error":{"type":"rate_limit_error","status":429,"message":"Quota spent"}}

`
	for _, stream := range []bool{true, false} {
		gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, func(ctx context.Context, _ scheduler.Seat, _ *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
			resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(wire))}
			TranslateUpstreamResponse(ctx, provider.ProtocolResponses, provider.ProtocolMessages, "claude", stream, resp, w, nil, nil, nil)
			return 200, false
		})
		var recorded int
		gw.OnUpstreamStatus = func(_ context.Context, _, _ string, status int) { recorded = status }
		rec := parityPost(gw, key, "/v1/responses", fmt.Sprintf(`{"model":"claude-sonnet-4-5","input":"answer","stream":%t}`, stream))
		data := rec.Body.String()
		if recorded != 429 || !stream && rec.Code != 429 || stream && !strings.Contains(data, "response.failed") || strings.Contains(data, "response.completed") || !strings.Contains(data, "Quota spent") {
			t.Fatalf("stream %t policy %d HTTP %d %s", stream, recorded, rec.Code, data)
		}
		if stream {
			_, tail, _ := strings.Cut(data, "event: response.failed")
			for _, field := range []string{`"sequence_number":`, `"id":"resp_`, `"model":"claude"`, `"output":[]`, `"created_at":`} {
				if !strings.Contains(tail, field) {
					t.Fatal(field, tail)
				}
			}
		}
		if len(gw.history.byID) != 0 {
			t.Fatal("a failed reply was cached")
		}
	}
}

func TestClaudeStopReasons(t *testing.T) {
	for _, tc := range []struct{ stop, detail, finish string }{
		{"refusal", "content_filter", "content_filter"},
		{"model_context_window_exceeded", "max_output_tokens", "length"},
		{"max_tokens", "max_output_tokens", "length"},
	} {
		wire := fmt.Sprintf(`data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"partial"}}

data: {"type":"message_delta","delta":{"stop_reason":%q}}

data: {"type":"message_stop"}

`, tc.stop)
		for _, stream := range []bool{true, false} {
			got := convertedSSE(provider.ProtocolMessages, provider.ProtocolResponses, wire, stream)
			if !strings.Contains(got, `"incomplete_details":{"reason":"`+tc.detail+`"}`) || !strings.Contains(got, `"status":"incomplete"`) || stream && (!strings.Contains(got, "event: response.incomplete") || strings.Contains(got, "event: response.completed")) {
				t.Errorf("%s: %s", tc.stop, got)
			}
			chat := convertedSSE(provider.ProtocolMessages, provider.ProtocolChat, wire, stream)
			if !strings.Contains(chat, `"finish_reason":"`+tc.finish+`"`) {
				t.Errorf("%s: %s", tc.stop, chat)
			}
		}
	}
}
