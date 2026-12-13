package gateway

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestTelemetryResponseWriterExtractsSSEError(t *testing.T) {
	rec := httptest.NewRecorder()
	tw := &telemetryResponseWriter{
		ResponseWriter: rec,
		startedAt:      time.Now().Add(-15 * time.Millisecond),
	}
	tw.WriteHeader(http.StatusOK)
	_, _ = tw.Write([]byte("event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"server_is_overloaded\",\"message\":\"Our servers are currently overloaded.\"}}}\n\n"))

	// Pure error SSE events must NOT record a TTFT sample.
	if tw.ttftMs != 0 {
		t.Fatalf("expected ttftMs=0 for SSE error-only stream, got %d", tw.ttftMs)
	}
	code, msg := tw.extractError(http.StatusOK)
	if code != "server_is_overloaded" || msg != "Our servers are currently overloaded." {
		t.Fatalf("unexpected extracted SSE error: code=%q msg=%q", code, msg)
	}
}

func TestTelemetryResponseWriterIgnoresKeepaliveAndDetectsChatStreamError(t *testing.T) {
	rec := httptest.NewRecorder()
	rec.Header().Set("Content-Type", "text/event-stream")
	tw := &telemetryResponseWriter{
		ResponseWriter: rec,
		startedAt:      time.Now().Add(-20 * time.Millisecond),
	}
	tw.WriteHeader(http.StatusOK)
	// SSE heartbeat comment must NOT start TTFT.
	_, _ = tw.Write([]byte(": keepalive\n\n"))
	if tw.ttftMs != 0 {
		t.Fatalf("keepalive comment should not record TTFT, got %d", tw.ttftMs)
	}
	// First real content event starts TTFT.
	_, _ = tw.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"))
	if tw.ttftMs < 1 {
		t.Fatalf("expected positive TTFT on first content event, got %d", tw.ttftMs)
	}

	// Chat-translated SSE error without top-level "type" is still captured.
	rec2 := httptest.NewRecorder()
	rec2.Header().Set("Content-Type", "text/event-stream")
	tw2 := &telemetryResponseWriter{
		ResponseWriter: rec2,
		startedAt:      time.Now().Add(-10 * time.Millisecond),
	}
	tw2.WriteHeader(http.StatusOK)
	_, _ = tw2.Write([]byte("data: {\"error\":{\"code\":\"stream_aborted\",\"message\":\"upstream cut off\"}}\n\n"))
	code, msg := tw2.extractError(http.StatusOK)
	if code != "stream_aborted" || msg != "upstream cut off" {
		t.Fatalf("expected chat stream error without type, got code=%q msg=%q", code, msg)
	}
}

func TestTelemetryResponseWriterExtractsHTTPJSONError(t *testing.T) {
	rec := httptest.NewRecorder()
	tw := &telemetryResponseWriter{
		ResponseWriter: rec,
		startedAt:      time.Now().Add(-5 * time.Millisecond),
	}
	tw.WriteHeader(http.StatusTooManyRequests)
	_, _ = tw.Write([]byte(`{"error":{"type":"rate_limit_error","message":"Too many requests"}}`))

	code, msg := tw.extractError(http.StatusTooManyRequests)
	if code != "rate_limit_error" || msg != "Too many requests" {
		t.Fatalf("unexpected extracted HTTP error: code=%q msg=%q", code, msg)
	}
}

func TestTelemetryResponseWriterSplitChunkSSEAndNonSSESafety(t *testing.T) {
	// Split SSE error line across two Write calls.
	rec := httptest.NewRecorder()
	rec.Header().Set("Content-Type", "text/event-stream")
	tw := &telemetryResponseWriter{
		ResponseWriter: rec,
		startedAt:      time.Now().Add(-10 * time.Millisecond),
	}
	tw.WriteHeader(http.StatusOK)
	_, _ = tw.Write([]byte("event: response.failed\ndata: {\"type\":\"response.fai"))
	_, _ = tw.Write([]byte("led\",\"response\":{\"error\":{\"code\":\"server_is_overloaded\",\"message\":\"Overloaded\"}}}\n\n"))
	code, msg := tw.extractError(http.StatusOK)
	if code != "server_is_overloaded" || msg != "Overloaded" {
		t.Fatalf("expected split-chunk SSE error, got code=%q msg=%q", code, msg)
	}

	// Normal JSON response mentioning error strings should NOT trigger SSE error.
	rec2 := httptest.NewRecorder()
	rec2.Header().Set("Content-Type", "application/json")
	tw2 := &telemetryResponseWriter{ResponseWriter: rec2, startedAt: time.Now()}
	tw2.WriteHeader(http.StatusOK)
	_, _ = tw2.Write([]byte(`{"text":"data: {\"type\":\"error\",\"error\":{\"code\":\"fake\",\"message\":\"docs example\"}}"}`))
	if c, m := tw2.extractError(http.StatusOK); c != "" || m != "" {
		t.Fatalf("expected no error for non-SSE JSON response, got code=%q msg=%q", c, m)
	}
}

func TestTimingStartsAtFirstStreamContent(t *testing.T) {
	for _, tc := range []struct{ lead, content string }{
		{`{"type":"response.created","response":{"id":"first"}}`, `{"type":"response.output_text.delta","delta":"hello"}`},
		{`{"type":"message_start","message":{}}`, `{"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"hi"}}`},
		{`{"choices":[{"delta":{"role":"assistant","content":""}}]}`, `{"choices":[{"delta":{"tool_calls":[{"id":"call"}]}}]}`},
	} {
		tw := &telemetryResponseWriter{ResponseWriter: httptest.NewRecorder(), startedAt: time.Now().Add(-time.Second)}
		tw.Header().Set("Content-Type", "text/event-stream")
		tw.Write([]byte("data: " + tc.lead + "\n\n"))
		if tw.gotFirst {
			t.Fatal(tc.lead)
		}
		tw.Write([]byte("data: " + tc.content + "\n\n"))
		if !tw.gotFirst {
			t.Fatal(tc.content)
		}
		tw.Write([]byte("data: " + `{"type":"error","status":429,"code":"agy_quota_reached","message":"spent"}` + "\n\n"))
		if tw.sseStatus != 429 || tw.sseErrCode != "agy_quota_reached" {
			t.Fatal(tw.sseStatus, tw.sseErrCode)
		}
	}
	tw := &telemetryResponseWriter{ResponseWriter: httptest.NewRecorder(), startedAt: time.Now()}
	tw.Write([]byte(`{"content":"buffered"}`))
	if tw.gotFirst {
		t.Fatal("buffered reply counted as TTFT")
	}
}
