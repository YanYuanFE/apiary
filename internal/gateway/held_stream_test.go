package gateway

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

func TestHeldPreludeRetriesThroughComments(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, w := io.Pipe()
		rec := httptest.NewRecorder()
		lead := &heldStream{ResponseWriter: rec, protocol: provider.ProtocolResponses}
		ctx := context.WithValue(t.Context(), heldStreamKey{}, lead)
		go func() {
			defer w.Close()
			io.WriteString(w, "data: {\"type\":\"response.created\",\"response\":{\"id\":\"discard\"}}\n\n")
			time.Sleep(16 * time.Second)
			io.WriteString(w, "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"server_is_overloaded\"}}}\n\n")
		}()
		result := peekSSEBeforeCommitWithTimeout(ctx, r, defaultSSEPeekTTL)
		defer r.Close()
		if !result.failed || result.status != 529 || strings.Count(rec.Body.String(), ": keepalive") != 3 {
			t.Fatal(result, rec.Body.String())
		}
		lead.Header().Set("Content-Type", "text/event-stream")
		lead.WriteHeader(200)
		io.WriteString(lead, "data: {\"type\":\"response.completed\"}\n\n")
		lead.finish()
		if strings.Contains(rec.Body.String(), "discard") || !strings.Contains(rec.Body.String(), "response.completed") {
			t.Fatal(rec.Body.String())
		}
	})
}

func TestHeldPreludeLateFailure(t *testing.T) {
	for proto, kind := range map[provider.Protocol]string{provider.ProtocolResponses: "response.failed", provider.ProtocolMessages: "event: error", provider.ProtocolChat: `"error"`} {
		rec := httptest.NewRecorder()
		lead := &heldStream{ResponseWriter: rec, protocol: proto}
		lead.keepAlive()
		lead.Header().Set("Retry-After", "91")
		writeErr(lead, http.StatusTooManyRequests, "rate_limit_error", "limited", "try later")
		lead.finish()
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), kind) || !strings.Contains(rec.Body.String(), `"resets_in_seconds":91`) || !strings.Contains(rec.Body.String(), "limited") || strings.Contains(rec.Body.String(), "\n\n{") {
			t.Fatal(rec.Body.String())
		}
	}
}

type quietWorkerTransport struct{}

func (quietWorkerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	time.Sleep(9 * time.Second)
	return &http.Response{Request: r, StatusCode: 200, Body: http.NoBody, Header: make(http.Header)}, nil
}

func TestKeepAliveBeforeWorkerHeaders(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := httptest.NewRecorder()
		held := &heldStream{ResponseWriter: rec, protocol: provider.ProtocolMessages}
		req, _ := http.NewRequestWithContext(context.WithValue(t.Context(), heldStreamKey{}, held), "POST", "http://worker/v1/messages", nil)
		resp, err := requestWorker(&http.Client{Transport: quietWorkerTransport{}}, req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if rec.Code != 200 || strings.Count(rec.Body.String(), ": keepalive") != 2 {
			t.Fatal(rec.Body.String())
		}
	})
}

func TestKeepAliveBetweenFramesOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, w := io.Pipe()
		defer r.Close()
		rec := httptest.NewRecorder()
		text := strings.Repeat("x", 40000)
		go func() {
			defer w.Close()
			io.WriteString(w, "event: message\ndata: {\"text\":\""+text)
			time.Sleep(17 * time.Second)
			io.WriteString(w, "\"}\n\n: apiary-usage in=2 out=3")
		}()
		var usage int64
		streamWithKeepalive(t.Context(), rec, r, nil, func(in, out, cc, cr int64) { usage = in + out }, nil)
		if usage != 5 || rec.Body.String() != ": keepalive\n\nevent: message\ndata: {\"text\":\""+text+"\"}\n\n" {
			t.Fatal(usage, rec.Body.Len())
		}
	})
}

func TestSilentNativeStreamReportsTimeoutOnce(t *testing.T) {
	for _, proto := range []provider.Protocol{provider.ProtocolResponses, provider.ProtocolChat, provider.ProtocolMessages} {
		synctest.Test(t, func(t *testing.T) {
			r, pipe := io.Pipe()
			defer pipe.Close()
			defer r.Close()
			rec := httptest.NewRecorder()
			rec.Header().Set("Content-Type", "text/event-stream")
			tw := &telemetryResponseWriter{ResponseWriter: rec, protocol: proto, startedAt: time.Now()}
			tw.WriteHeader(200)
			if proto == provider.ProtocolResponses {
				io.WriteString(tw, "data: {\"type\":\"response.created\",\"sequence_number\":9,\"response\":{\"id\":\"resp1\"}}\n\n")
			}
			streamWithKeepalive(t.Context(), tw, r, nil, nil, nil)
			body := rec.Body.String()
			if tw.sseStatus != 504 || strings.Count(body, "upstream_timeout") != 1 || proto == provider.ProtocolResponses && (!strings.Contains(body, `"sequence_number":10`) || strings.Count(body, "resp1") != 2) {
				t.Fatalf("%s %d %.300s", proto, tw.sseStatus, body[max(0, len(body)-300):])
			}
		})
	}
}
