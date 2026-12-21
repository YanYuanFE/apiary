package gateway

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/gorilla/websocket"
	"github.com/klauspost/compress/zstd"
)

func TestDecodedBodyReservation(t *testing.T) {
	gw := new(Gateway)
	src := bytes.Repeat([]byte("A"), guard.MaxInspectBytes+1)
	var zip bytes.Buffer
	gz := gzip.NewWriter(&zip)
	if _, err := gz.Write(src); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/", &zip)
	req.Header.Set("Content-Encoding", "gzip")
	hold := bodyReservation{gw: gw}
	got, bad := hold.readHTTP(httptest.NewRecorder(), req)
	if bad != nil || !bytes.Equal(got, src) || gw.largeBodyBytes.Load() != int64(len(src)) {
		t.Fatal(bad, len(got), gw.largeBodyBytes.Load())
	}
	// Model another turn filling the remaining space, without allocating it.
	gw.largeBodyBytes.Add(int64(guard.MaxRequestBytes - len(src)))
	other := bodyReservation{gw: gw}
	if _, err := other.Write(src); err != errBodyBusy {
		t.Fatal(err)
	}
	other.release()
	gw.largeBodyBytes.Add(-int64(guard.MaxRequestBytes - len(src)))
	hold.release()
	if gw.largeBodyBytes.Load() != 0 {
		t.Fatal(gw.largeBodyBytes.Load())
	}
	tooLarge := bodyReservation{gw: gw, size: guard.MaxRequestBytes}
	if _, err := tooLarge.Write(src[:1]); err != errBodySize {
		t.Fatal(err)
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	req = httptest.NewRequest("POST", "/", bytes.NewReader(enc.EncodeAll(src[:2048], nil)))
	req.Header.Set("Content-Encoding", "zstd")
	got, bad = other.readHTTP(httptest.NewRecorder(), req)
	if bad != nil || !bytes.Equal(got, src[:2048]) || req.Header.Get("Content-Encoding") != "" {
		t.Fatal(bad, len(got))
	}
}

func TestWebSocketQueuedBodyReleasedOnDisconnect(t *testing.T) {
	started := make(chan struct{})
	gw, key, _ := parityGateway(t, provider.ProviderCodex, func(ctx context.Context, _ scheduler.Seat, _ *http.Request, _ []byte, _ http.ResponseWriter) (int, bool) {
		close(started)
		<-ctx.Done()
		return 499, false
	})
	mux := http.NewServeMux()
	gw.Register(mux)
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { defer close(done); mux.ServeHTTP(w, r) }))
	defer srv.Close()
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/responses", http.Header{"Authorization": {"Bearer " + key}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"gpt-5","input":"first"}`)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("first turn not started")
	}
	if err := c.WriteMessage(websocket.TextMessage, bytes.Repeat([]byte("x"), guard.MaxInspectBytes+1)); err != nil {
		t.Fatal(err)
	}
	// A reply to an unrelated interrupt confirms the previous frame was queued.
	if err := c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.interrupt","response_id":"unrelated"}`)); err != nil {
		t.Fatal(err)
	}
	c.SetReadDeadline(time.Now().Add(10 * time.Second))
	if _, msg, err := c.ReadMessage(); err != nil || !bytes.Contains(msg, []byte("interrupt.failed")) || gw.largeBodyBytes.Load() == 0 {
		t.Fatal(err, string(msg), gw.largeBodyBytes.Load())
	}
	c.Close()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handler still waiting")
	}
	if gw.largeBodyBytes.Load() != 0 {
		t.Fatal(gw.largeBodyBytes.Load())
	}
}

func TestSealedReplayStaysWithinWorkerLimit(t *testing.T) {
	gw := new(Gateway)
	seat := scheduler.Seat{Provider: provider.ProviderCodex, AccountID: "a"}
	ctx := gw.withReasoningCarry(t.Context(), seat, "k", "", "")
	a := ctx.Value(reasoningContextKey{}).(*reasoningAttempt)
	a.observe("rs", map[string]any{"type": "reasoning", "encrypted_content": strings.Repeat("x", guard.MaxInspectBytes-128)})
	id := a.take().attach("call_a")
	a.commit()
	body := []byte(strings.ReplaceAll(`{"messages":[{"role":"assistant","content":[{"type":"tool_use","name":"f","id":"ID","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"ID","content":"ok"}]}]}`, "ID", messagesCallID(id)))
	tr := protocolTranslation{carry: &reasoningAttempt{store: &gw.reasoningCarry, scope: a.scope}}
	got, _, err := tr.request(provider.ProtocolMessages, provider.ProtocolResponses, body, "")
	if err != nil || len(got) > guard.MaxInspectBytes || bytes.Contains(got, []byte("encrypted_content")) || bytes.Count(got, []byte("call_a")) != 2 {
		t.Fatal(len(got), err)
	}
}

func TestHistoryExpansionReservesBeforeMerge(t *testing.T) {
	gw := new(Gateway)
	scope := historyScope{key: "key"}
	chunk := []byte(`{"role":"user","content":"` + strings.Repeat("x", guard.MaxInspectBytes) + `"}`)
	gw.history.put(&historyTurn{scope: scope, input: chunk}, "r", nil)
	body := []byte(`{"model":"agy","previous_response_id":"r","input":"again"}`)
	for _, warm := range []bool{false, true} {
		gw.largeBodyBytes.Store(guard.MaxRequestBytes)
		hold := &bodyReservation{gw: gw}
		if _, _, err := gw.history.prepareReserved(scope, body, warm, hold); err != errBodyBusy {
			t.Fatal(err)
		}
		if hold.charged != 0 || gw.largeBodyBytes.Load() != guard.MaxRequestBytes {
			t.Fatal(hold.charged)
		}
		gw.largeBodyBytes.Store(0)
		if err := hold.reserve(int64(len(chunk))); err != nil {
			t.Fatal(err)
		}
		merged, _, err := gw.history.prepareReserved(scope, body, warm, hold)
		if err != nil || int64(len(merged)) != gw.largeBodyBytes.Load() || !bytes.Contains(merged, []byte("again")) {
			t.Fatal(err, len(merged), gw.largeBodyBytes.Load())
		}
		hold.release()
		if gw.largeBodyBytes.Load() != 0 {
			t.Fatal("leaked reservation")
		}
	}
}

func TestReadHTTPTimeoutClosesKeepAliveConnection(t *testing.T) {
	origTimeout := requestBodyReadTimeout
	requestBodyReadTimeout = 50 * time.Millisecond
	t.Cleanup(func() { requestBodyReadTimeout = origTimeout })

	gw := new(Gateway)
	mux := http.NewServeMux()
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		hold := &bodyReservation{gw: gw}
		defer hold.release()
		if _, fail := hold.readHTTP(w, r); fail != nil {
			writeErr(w, fail.status, "invalid_request_error", fail.code, fail.msg)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/overview", func(w http.ResponseWriter, r *http.Request) {
		if err := r.Context().Err(); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprintf(w, `{"error":%q}`, err.Error())
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// Send partial body, pause past requestBodyReadTimeout so SetReadDeadline fires,
	// then flush the remaining bytes so the TCP stream stays clean if not closed.
	body := `{"model":"gpt-6-luna","input":"hi"}`
	if _, err := fmt.Fprintf(conn, "POST /slow HTTP/1.1\r\nHost: test\r\nContent-Length: %d\r\n\r\n%s", len(body), body[:10]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(90 * time.Millisecond)
	_, _ = conn.Write([]byte(body[10:]))

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	br := bufio.NewReader(conn)
	resp1, err := http.ReadResponse(br, &http.Request{Method: http.MethodPost})
	if err != nil {
		t.Fatalf("read first response: %v", err)
	}
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("resp1 status = %d, want 408", resp1.StatusCode)
	}
	if !resp1.Close {
		t.Fatalf("expected Connection: close on timed-out body read to prevent keep-alive context poisoning")
	}

	// Verify the server actually closed the poisoned socket (not reused for a second request).
	if _, err := fmt.Fprintf(conn, "GET /overview HTTP/1.1\r\nHost: test\r\n\r\n"); err == nil {
		if resp2, rerr := http.ReadResponse(br, &http.Request{Method: http.MethodGet}); rerr == nil {
			_ = resp2.Body.Close()
			t.Fatalf("expected poisoned keep-alive connection to be closed, but got HTTP %d", resp2.StatusCode)
		}
	}
}
