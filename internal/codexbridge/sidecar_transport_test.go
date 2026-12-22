package codexbridge

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/klauspost/compress/zstd"
)

func shortTempUnixSock(t *testing.T, name string) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "codex-sc-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, name)
}

func TestSidecarTransportForwardsHTTPAndDistinguishesTransportErrors(t *testing.T) {
	sockPath := shortTempUnixSock(t, "sc.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var mu sync.Mutex
	var gotMethod, gotTarget, gotProxy, gotAccount, gotCompress, gotFresh string
	var gotBody []byte

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/http", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		gotMethod = r.Header.Get(hdrTransportMethod)
		gotTarget = r.Header.Get(hdrTransportTarget)
		gotProxy = r.Header.Get(hdrTransportProxy)
		gotAccount = r.Header.Get(hdrTransportAccount)
		gotCompress = r.Header.Get(hdrTransportCompress)
		gotFresh = r.Header.Get(hdrTransportFreshConn)
		gotBody = body
		mu.Unlock()

		switch {
		case strings.Contains(r.Header.Get(hdrTransportTarget), "/transport-fail"):
			w.Header().Set(hdrTransportError, "connect_error")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, `{"error":"dial tcp refused"}`)
			return
		case strings.Contains(r.Header.Get(hdrTransportTarget), "/upstream-502"):
			// Genuine upstream HTTP 502 has NO X-Apiary-Transport-Error header and must be returned as *http.Response.
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, `upstream bad gateway`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-Codex-Turn-State", "ts-sidecar")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\"}\n\n")
	})

	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	fallback, err := newCodexTransport("http://127.0.0.1:18100", nil)
	if err != nil {
		t.Fatal(err)
	}
	st := newSidecarTransport(sockPath, "hv-acc-1", "http://127.0.0.1:18100", fallback, false)
	cli := &http.Client{Transport: st, Timeout: 5 * time.Second}

	// 1. Normal streaming POST with zstd delegation to sidecar.
	rawPayload := []byte(`{"model":"gpt-6-astra","stream":true}`)
	req, _ := http.NewRequest(http.MethodPost, "https://chatgpt.com/backend-api/codex/responses", bytes.NewReader(rawPayload))
	prepareCodexHTTPBody(req, rawPayload, cli)
	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("sidecar POST failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("X-Codex-Turn-State") != "ts-sidecar" {
		t.Fatalf("unexpected response: status=%d header=%q", resp.StatusCode, resp.Header.Get("X-Codex-Turn-State"))
	}
	if !strings.Contains(string(body), "response.completed") {
		t.Fatalf("unexpected SSE body: %q", string(body))
	}
	mu.Lock()
	if gotMethod != http.MethodPost ||
		gotTarget != "https://chatgpt.com/backend-api/codex/responses" ||
		gotProxy != "http://127.0.0.1:18100" ||
		!strings.HasPrefix(gotAccount, "hv-acc-1#") ||
		gotCompress != "zstd" ||
		gotFresh != "" ||
		string(gotBody) != string(rawPayload) {
		t.Fatalf("unexpected sidecar headers/body: method=%q target=%q proxy=%q account=%q compress=%q fresh=%q body=%q",
			gotMethod, gotTarget, gotProxy, gotAccount, gotCompress, gotFresh, string(gotBody))
	}
	mu.Unlock()

	// 2. Sidecar transport error (X-Apiary-Transport-Error) must surface as Go error.
	errReq, _ := http.NewRequest(http.MethodGet, "https://chatgpt.com/transport-fail", nil)
	if _, err := cli.Do(errReq); err == nil || !strings.Contains(err.Error(), "connect_error") {
		t.Fatalf("expected sidecar connect_error Go error, got %v", err)
	}

	// 3. Genuine upstream HTTP 502 (no X-Apiary-Transport-Error) must return *http.Response with status 502.
	up502Req, _ := http.NewRequest(http.MethodGet, "https://chatgpt.com/upstream-502", nil)
	upResp, err := cli.Do(up502Req)
	if err != nil {
		t.Fatalf("genuine upstream 502 must not be turned into transport error: %v", err)
	}
	_ = upResp.Body.Close()
	if upResp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", upResp.StatusCode)
	}

	// 4. cloneDisableKeepAlives must send X-Apiary-Transport-Fresh-Conn: 1.
	freshCli := &http.Client{Transport: st.cloneDisableKeepAlives(), Timeout: 5 * time.Second}
	freshReq, _ := http.NewRequest(http.MethodGet, "https://chatgpt.com/wham/usage", nil)
	freshResp, err := freshCli.Do(freshReq)
	if err != nil {
		t.Fatalf("fresh sidecar GET failed: %v", err)
	}
	_ = freshResp.Body.Close()
	mu.Lock()
	if gotFresh != "1" {
		t.Fatalf("expected X-Apiary-Transport-Fresh-Conn=1, got %q", gotFresh)
	}
	mu.Unlock()
}

func TestSidecarTransportFallbackToGoUTLSWhenSocketMissing(t *testing.T) {
	var gotEncoding string
	var gotDecoded string
	var gotProto string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotProto = r.Proto
		gotEncoding = r.Header.Get("Content-Encoding")
		raw, _ := io.ReadAll(r.Body)
		if gotEncoding == "zstd" {
			dec, err := zstd.NewReader(bytes.NewReader(raw))
			if err == nil {
				b, _ := io.ReadAll(dec)
				dec.Close()
				gotDecoded = string(b)
			}
		} else {
			gotDecoded = string(raw)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	fallback, err := newCodexTransport("", pool)
	if err != nil {
		t.Fatal(err)
	}

	// Non-existent unix socket forces immediate dial failure -> must fallback-utls cleanly.
	missingSock := shortTempUnixSock(t, "missing.sock")
	st := newSidecarTransport(missingSock, "hv-fallback-1", "", fallback, false)
	cli := &http.Client{Transport: st, Timeout: 5 * time.Second}

	codexZstdForceForTests.Store(true)
	defer codexZstdForceForTests.Store(false)

	payload := []byte(`{"model":"gpt-6-astra","input":"hello"}`)
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/backend-api/codex/responses", bytes.NewReader(payload))
	prepareCodexHTTPBody(req, payload, cli)
	if req.Header.Get(hdrTransportCompress) != "zstd" {
		t.Fatalf("expected prepareCodexHTTPBody to defer zstd to sidecar, got %q", req.Header.Get(hdrTransportCompress))
	}

	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("fallback-utls failed when sidecar socket missing: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if gotProto != "HTTP/1.1" {
		t.Fatalf("fallback proto = %q, want HTTP/1.1 (Go uTLS)", gotProto)
	}
	if gotEncoding != "zstd" {
		t.Fatalf("fallback Content-Encoding = %q, want zstd", gotEncoding)
	}
	if gotDecoded != string(payload) {
		t.Fatalf("fallback decoded body = %q, want %q", gotDecoded, string(payload))
	}
}

func TestSidecarCanaryAllowlistAndSIWCBypass(t *testing.T) {
	t.Setenv(envCodexTransportSock, "/tmp/fake-codex-transportd.sock")
	t.Setenv(envCodexTransportAccounts, "hv-canary-1, hv-canary-2")

	c1, err := NewHTTPClientForAccount("", "hv-canary-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := c1.Transport.(*sidecarTransport); !ok {
		t.Fatalf("expected allowlisted account to use *sidecarTransport, got %T", c1.Transport)
	}

	c2, err := NewHTTPClientForAccount("", "hv-other-account")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := c2.Transport.(*codexTransport); !ok {
		t.Fatalf("expected non-allowlisted account to stay on *codexTransport, got %T", c2.Transport)
	}

	// Verify SIWC tagged request bypasses sidecar completely (even if sidecar socket is invalid).
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"proto": r.Proto})
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	fallback, err := newCodexTransport("", pool)
	if err != nil {
		t.Fatal(err)
	}
	st := newSidecarTransport(shortTempUnixSock(t, "unused.sock"), "hv-canary-1", "", fallback, false)
	siwcReq, _ := http.NewRequestWithContext(withStandardTransport(context.Background()), http.MethodGet, srv.URL+"/.well-known/jwks.json", nil)
	resp, err := (&http.Client{Transport: st, Timeout: 5 * time.Second}).Do(siwcReq)
	if err != nil {
		t.Fatalf("SIWC request via sidecarTransport failed: %v", err)
	}
	var out struct {
		Proto string `json:"proto"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	_ = resp.Body.Close()
	if out.Proto != "HTTP/2.0" {
		t.Fatalf("SIWC proto = %q, want HTTP/2.0 (bypass sidecar to standard transport)", out.Proto)
	}
}

func findRealRustSidecarBin(t *testing.T) string {
	t.Helper()
	if explicit := strings.TrimSpace(os.Getenv("APIARY_SIDECAR_BIN")); explicit != "" {
		if fi, err := os.Stat(explicit); err == nil && !fi.IsDir() {
			return explicit
		}
		t.Fatalf("APIARY_SIDECAR_BIN=%q does not exist", explicit)
	}
	candidates := []string{
		filepath.Join("..", "..", "transport", "codex-rs", "target", "debug", "apiary-codex-transportd"),
		filepath.Join("..", "..", "transport", "codex-rs", "target", "release", "apiary-codex-transportd"),
		filepath.Join("..", "..", "bin", "apiary-codex-transportd"),
	}
	var best string
	var bestMod time.Time
	for _, p := range candidates {
		if fi, err := os.Stat(p); err == nil && !fi.IsDir() {
			if best == "" || fi.ModTime().After(bestMod) {
				best = p
				bestMod = fi.ModTime()
			}
		}
	}
	if best == "" {
		if strings.TrimSpace(os.Getenv("APIARY_REQUIRE_SIDECAR_E2E")) == "1" {
			t.Fatalf("APIARY_REQUIRE_SIDECAR_E2E=1 but apiary-codex-transportd binary not found in %v", candidates)
		}
		t.Skipf("rust sidecar binary not built (checked %v); run make test-codex-e2e to build and enforce", candidates)
	}
	return best
}

func TestSidecarRealRustBinaryEndToEnd(t *testing.T) {
	rustBin := findRealRustSidecarBin(t)

	var gotZstdHeader string
	var gotDecodedBody string
	var leakedControlHeader bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for k := range r.Header {
			if strings.HasPrefix(strings.ToLower(k), "x-apiary-transport-") {
				leakedControlHeader = true
			}
		}
		gotZstdHeader = r.Header.Get("Content-Encoding")
		raw, _ := io.ReadAll(r.Body)
		if gotZstdHeader == "zstd" {
			dec, err := zstd.NewReader(bytes.NewReader(raw))
			if err == nil {
				b, _ := io.ReadAll(dec)
				dec.Close()
				gotDecodedBody = string(b)
			}
		}
		sse := []byte("data: {\"type\":\"response.created\"}\n\ndata: {\"type\":\"response.completed\"}\n\n")
		enc, _ := zstd.NewWriter(nil)
		compressed := enc.EncodeAll(sse, nil)
		_ = enc.Close()
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Content-Encoding", "zstd")
		w.Header().Set("X-Codex-Turn-State", "ts-rust-e2e")
		_, _ = w.Write(compressed)
	}))
	defer upstream.Close()

	sockPath := shortTempUnixSock(t, "rust.sock")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := exec.CommandContext(ctx, rustBin, "--sock", sockPath)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start rust sidecar: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})

	ready := false
	for i := 0; i < 60; i++ {
		if c, err := net.DialTimeout("unix", sockPath, 100*time.Millisecond); err == nil {
			_ = c.Close()
			ready = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("rust sidecar did not listen on %s in time", sockPath)
	}

	fallback, err := newCodexTransport("", nil)
	if err != nil {
		t.Fatal(err)
	}
	st := newSidecarTransport(sockPath, "hv-rust-e2e", "", fallback, false)
	cli := &http.Client{Transport: st, Timeout: 5 * time.Second}

	codexZstdForceForTests.Store(true)
	defer codexZstdForceForTests.Store(false)

	payload := []byte(`{"model":"gpt-6-astra","stream":true}`)
	req, _ := http.NewRequest(http.MethodPost, upstream.URL+"/backend-api/codex/responses", bytes.NewReader(payload))
	req.Header.Set("originator", "codex_cli_rs")
	prepareCodexHTTPBody(req, payload, cli)

	resp, err := cli.Do(req)
	if err != nil {
		t.Fatalf("Go -> Rust sidecar E2E failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if leakedControlHeader {
		t.Fatal("X-Apiary-Transport-* control header leaked to upstream")
	}
	if gotZstdHeader != "zstd" || gotDecodedBody != string(payload) {
		t.Fatalf("upstream zstd mismatch: header=%q decoded=%q", gotZstdHeader, gotDecodedBody)
	}
	if resp.Header.Get("X-Codex-Turn-State") != "ts-rust-e2e" {
		t.Fatalf("missing upstream response header X-Codex-Turn-State, got %q", resp.Header.Get("X-Codex-Turn-State"))
	}
	if resp.Header.Get("Content-Encoding") != "" {
		t.Fatalf("expected Rust sidecar to strip Content-Encoding after streaming zstd decode, got %q", resp.Header.Get("Content-Encoding"))
	}
	if !strings.Contains(string(body), "response.completed") {
		t.Fatalf("unexpected decoded SSE body: %q", string(body))
	}
}

func TestSidecarWebSocketRealRustBinaryMultiTurnAndFallback(t *testing.T) {
	rustBin := findRealRustSidecarBin(t)

	// 1. Multi-turn Go socketResponse -> Unix Socket -> real Rust tokio-tungstenite -> local WS server.
	upgrader := websocket.Upgrader{EnableCompression: true}
	var mu sync.Mutex
	var wsUpgrades int
	var gotFrames []string
	var gotWSExt string
	var leakedCtrl bool

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for k := range r.Header {
			if strings.HasPrefix(strings.ToLower(k), "x-apiary-transport-") {
				mu.Lock()
				leakedCtrl = true
				mu.Unlock()
			}
		}
		mu.Lock()
		wsUpgrades++
		gotWSExt = r.Header.Get("Sec-WebSocket-Extensions")
		mu.Unlock()

		respHeaders := http.Header{"X-Codex-Turn-State": {"ts-rust-ws-1"}}
		conn, err := upgrader.Upgrade(w, r, respHeaders)
		if err != nil {
			return
		}
		defer conn.Close()
		for turnIdx := 1; turnIdx <= 2; turnIdx++ {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			mu.Lock()
			gotFrames = append(gotFrames, string(raw))
			mu.Unlock()
			respID := "resp_rust_1"
			if turnIdx == 2 {
				respID = "resp_rust_2"
			}
			ev := `{"type":"response.completed","response":{"id":"` + respID + `","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}]}}`
			if err := conn.WriteMessage(websocket.TextMessage, []byte(ev)); err != nil {
				return
			}
		}
	}))
	defer upstream.Close()

	sockPath := shortTempUnixSock(t, "rust-ws.sock")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := exec.CommandContext(ctx, rustBin, "--sock", sockPath)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start rust sidecar: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})
	for i := 0; i < 60; i++ {
		if c, err := net.DialTimeout("unix", sockPath, 100*time.Millisecond); err == nil {
			_ = c.Close()
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	fallback, err := newCodexTransport("", nil)
	if err != nil {
		t.Fatal(err)
	}
	st := newSidecarTransport(sockPath, "hv-rust-ws", "", fallback, false)
	dir := t.TempDir()
	if err := SaveCredentials(dir, &Credentials{AccessToken: "tok", AccountID: "acct-ws"}); err != nil {
		t.Fatal(err)
	}
	h := NewWorkerHandler(Config{
		VolumeDir:    dir,
		CodexBaseURL: upstream.URL + "/backend-api/codex",
		HTTPClient:   &http.Client{Transport: st, Timeout: 5 * time.Second},
	})
	defer h.Close()

	// Turn 1: establishes new upstream WS via Rust sidecar and keeps it pooled via Session-Id.
	turn1Body := []byte(`{"model":"gpt-6-astra","stream":true,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"turn1"}]}]}`)
	req1 := httptest.NewRequest(http.MethodPost, upstream.URL+"/backend-api/codex/responses", bytes.NewReader(turn1Body))
	req1.Header.Set("Authorization", "Bearer tok")
	req1.Header.Set("Chatgpt-Account-Id", "acct-ws")
	req1.Header.Set("Session-Id", "sess-multi-1")
	req1.Header.Set("originator", "codex_cli_rs")
	req1.Header.Set("User-Agent", "codex_cli_rs/0.177.3")
	resp1, err := h.socketResponse(req1, turn1Body, "scope-ws")
	if err != nil || resp1 == nil {
		t.Fatalf("turn 1 via Rust WS sidecar failed: resp=%v err=%v", resp1, err)
	}
	b1, _ := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()
	if resp1.Header.Get("X-Codex-Turn-State") != "ts-rust-ws-1" || !strings.Contains(string(b1), "resp_rust_1") {
		t.Fatalf("unexpected turn 1 reply: header=%q body=%q", resp1.Header.Get("X-Codex-Turn-State"), string(b1))
	}

	// Turn 2: reuses the SAME bridged Rust WS socket and sends previous_response_id delta!
	turn2Body := []byte(`{"model":"gpt-6-astra","stream":true,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"turn1"}]},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]},{"type":"message","role":"user","content":[{"type":"input_text","text":"turn2"}]}]}`)
	req2 := httptest.NewRequest(http.MethodPost, upstream.URL+"/backend-api/codex/responses", bytes.NewReader(turn2Body))
	req2.Header.Set("Authorization", "Bearer tok")
	req2.Header.Set("Chatgpt-Account-Id", "acct-ws")
	req2.Header.Set("Session-Id", "sess-multi-1")
	req2.Header.Set("originator", "codex_cli_rs")
	req2.Header.Set("User-Agent", "codex_cli_rs/0.177.3")
	resp2, err := h.socketResponse(req2, turn2Body, "scope-ws")
	if err != nil || resp2 == nil {
		t.Fatalf("turn 2 via Rust WS sidecar failed: resp=%v err=%v", resp2, err)
	}
	b2, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if !strings.Contains(string(b2), "resp_rust_2") {
		t.Fatalf("unexpected turn 2 reply: %q", string(b2))
	}

	mu.Lock()
	if leakedCtrl {
		t.Fatal("X-Apiary-Transport-* header leaked on WS upgrade")
	}
	if wsUpgrades != 1 {
		t.Fatalf("expected 1 pooled WS upgrade across 2 turns, got %d", wsUpgrades)
	}
	if gotWSExt != "permessage-deflate; client_max_window_bits" {
		t.Fatalf("Sec-WebSocket-Extensions = %q, want official permessage-deflate; client_max_window_bits", gotWSExt)
	}
	if len(gotFrames) != 2 || !strings.Contains(gotFrames[1], `"previous_response_id":"resp_rust_1"`) {
		t.Fatalf("expected turn 2 delta with previous_response_id, got frames=%v", gotFrames)
	}
	mu.Unlock()

	// 2. Fallback-utls when Rust sidecar socket is missing: socketResponse must fall back to Go rustls uTLS.
	tlsWS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp_fb_ws","status":"completed"}}`))
	}))
	defer tlsWS.Close()

	pool := x509.NewCertPool()
	pool.AddCert(tlsWS.Certificate())
	fbTr, err := newCodexTransport("", pool)
	if err != nil {
		t.Fatal(err)
	}
	fbSidecar := newSidecarTransport(shortTempUnixSock(t, "missing-ws.sock"), "hv-fb-ws", "", fbTr, false)
	hFB := NewWorkerHandler(Config{
		VolumeDir:    dir,
		CodexBaseURL: tlsWS.URL + "/backend-api/codex",
		HTTPClient:   &http.Client{Transport: fbSidecar, Timeout: 5 * time.Second},
	})
	defer hFB.Close()

	fbReq := httptest.NewRequest(http.MethodPost, tlsWS.URL+"/backend-api/codex/responses", bytes.NewReader(turn1Body))
	fbReq.Header.Set("Authorization", "Bearer tok")
	fbResp, err := hFB.socketResponse(fbReq, turn1Body, "scope-fb")
	if err != nil || fbResp == nil {
		t.Fatalf("WS fallback-utls failed when sidecar missing: resp=%v err=%v", fbResp, err)
	}
	fbBytes, _ := io.ReadAll(fbResp.Body)
	_ = fbResp.Body.Close()
	if !strings.Contains(string(fbBytes), "resp_fb_ws") {
		t.Fatalf("unexpected WS fallback reply: %q", string(fbBytes))
	}
}

func TestSidecarHTTPPreservesRedirectResponse(t *testing.T) {
	sockPath := shortTempUnixSock(t, "redir.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/http" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Location", "/to")
		w.WriteHeader(http.StatusFound)
	})}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	fallback, err := newCodexTransport("", nil)
	if err != nil {
		t.Fatal(err)
	}
	st := newSidecarTransport(sockPath, "hv-redir", "", fallback, false)
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://chatgpt.com/backend-api/codex/models", nil)
	resp, err := st.RoundTrip(req)
	if err != nil {
		t.Fatalf("RoundTrip: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound || resp.Header.Get("Location") != "/to" {
		t.Fatalf("got status=%d location=%q, want 302 /to", resp.StatusCode, resp.Header.Get("Location"))
	}
	if calls.Load() != 1 {
		t.Fatalf("inner unixClient followed redirect: calls=%d want 1", calls.Load())
	}
}

func TestSidecarCertErrorDoesNotRetryUsage(t *testing.T) {
	sockPath := shortTempUnixSock(t, "cert.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set(hdrTransportError, "tls_cert_error")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"error":"certificate verify failed"}`))
	})}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	fallback, err := newCodexTransport("", nil)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Transport: newSidecarTransport(sockPath, "hv-cert", "", fallback, false)}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://chatgpt.com/backend-api/wham/usage", nil)
	resp, err := getUsage(cli, req)
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("expected certificate error from getUsage")
	}
	if calls.Load() != 1 {
		t.Fatalf("getUsage retried on tls_cert_error: calls=%d want 1", calls.Load())
	}
}

func TestSidecarRealRustBinaryCertErrorAndShutdownFallback(t *testing.T) {
	rustBin := findRealRustSidecarBin(t)

	// 1. Untrusted HTTPS upstream through real Rust sidecar: getUsage must NOT retry on cert failure.
	var tlsAttempts atomic.Int32
	untrusted := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{}`)
	}))
	defer untrusted.Close()
	// Wrap accept count via a separate untrusted TLS listener so we count handshake attempts.
	rawLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer rawLn.Close()
	go func() {
		for {
			c, aerr := rawLn.Accept()
			if aerr != nil {
				return
			}
			tlsAttempts.Add(1)
			go func(conn net.Conn) {
				defer conn.Close()
				up, derr := net.Dial("tcp", untrusted.Listener.Addr().String())
				if derr != nil {
					return
				}
				defer up.Close()
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(up, conn); done <- struct{}{} }()
				go func() { _, _ = io.Copy(conn, up); done <- struct{}{} }()
				<-done
			}(c)
		}
	}()

	// 2. Slow plain HTTP upstream to hold an in-flight request while SIGTERM hits real Rust sidecar.
	slowEntered := make(chan struct{})
	slowRelease := make(chan struct{})
	var releaseOnce sync.Once
	releaseSlow := func() { releaseOnce.Do(func() { close(slowRelease) }) }

	var fallbackHits atomic.Int32
	var fastAcceptEncoding atomic.Value
	slowUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			close(slowEntered)
			<-slowRelease
			_, _ = io.WriteString(w, "slow-ok")
			return
		}
		fallbackHits.Add(1)
		fastAcceptEncoding.Store(r.Header.Get("Accept-Encoding"))
		_, _ = io.WriteString(w, "fallback-ok")
	}))
	// Register Close before releaseSlow so LIFO defer unblocks /slow before closing the server.
	defer slowUpstream.Close()
	defer releaseSlow()

	sockPath := shortTempUnixSock(t, "rust-sigterm.sock")
	cmd := exec.Command(rustBin, "--sock", sockPath)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start rust sidecar: %v", err)
	}
	waitDone := make(chan error, 1)
	go func() {
		defer close(waitDone)
		waitDone <- cmd.Wait()
	}()
	t.Cleanup(func() {
		releaseSlow()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		select {
		case <-waitDone:
		case <-time.After(3 * time.Second):
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c, derr := net.DialTimeout("unix", sockPath, 100*time.Millisecond); derr == nil {
			_ = c.Close()
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	fallback, err := newCodexTransport("", nil)
	if err != nil {
		t.Fatal(err)
	}
	st := newSidecarTransport(sockPath, "hv-real-cert", "", fallback, false)
	cli := &http.Client{Transport: st, Timeout: 5 * time.Second}

	// Verify real Rust tls_cert_error prevents getUsage retry (1 handshake attempt, not 2).
	certReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://"+rawLn.Addr().String()+"/backend-api/wham/usage", nil)
	if resp, gerr := getUsage(cli, certReq); gerr == nil {
		_ = resp.Body.Close()
		t.Fatal("expected TLS cert failure against untrusted test server")
	}
	if got := tlsAttempts.Load(); got != 1 {
		t.Fatalf("real Rust sidecar retried untrusted TLS usage request: attempts=%d want 1", got)
	}

	// Start in-flight slow request on sidecar, then send SIGTERM and verify a new request immediately falls back.
	slowErrCh := make(chan error, 1)
	go func() {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, slowUpstream.URL+"/slow", nil)
		resp, serr := cli.Do(req)
		if serr != nil {
			slowErrCh <- serr
			return
		}
		b, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if string(b) != "slow-ok" {
			slowErrCh <- io.ErrUnexpectedEOF
			return
		}
		slowErrCh <- nil
	}()
	select {
	case <-slowEntered:
	case serr := <-slowErrCh:
		t.Fatalf("slow request failed before entering upstream: %v", serr)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for slow request to enter upstream")
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	// Wait for Rust sidecar to unlink its socket before issuing the fresh request.
	unlinkDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(unlinkDeadline) {
		if _, statErr := os.Stat(sockPath); os.IsNotExist(statErr) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if _, statErr := os.Stat(sockPath); !os.IsNotExist(statErr) {
		t.Fatalf("expected sidecar socket %s to be unlinked immediately on SIGTERM, stat err=%v", sockPath, statErr)
	}

	freshSt := newSidecarTransport(sockPath, "hv-real-fresh", "", fallback, false)
	freshCli := &http.Client{Transport: freshSt, Timeout: 700 * time.Millisecond}
	start := time.Now()
	freshReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, slowUpstream.URL+"/fast", nil)
	freshResp, err := freshCli.Do(freshReq)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("new request during SIGTERM drain failed instead of falling back (elapsed=%v): %v", elapsed, err)
	}
	fbBody, _ := io.ReadAll(freshResp.Body)
	_ = freshResp.Body.Close()
	if string(fbBody) != "fallback-ok" || fallbackHits.Load() != 1 {
		t.Fatalf("unexpected fallback response: %q hits=%d", string(fbBody), fallbackHits.Load())
	}
	// Rust sidecar always sets Accept-Encoding: zstd,gzip; Go fallback transport does not.
	if ae, _ := fastAcceptEncoding.Load().(string); ae == "zstd,gzip" {
		t.Fatalf("/fast unexpectedly routed through Rust sidecar instead of Go fallback (Accept-Encoding=%q)", ae)
	}

	// Release slow request and confirm both in-flight drain and Rust process exit cleanly within timeout.
	releaseSlow()
	select {
	case err := <-slowErrCh:
		if err != nil {
			t.Fatalf("in-flight slow request failed during drain: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for in-flight slow request to drain")
	}
	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("rust sidecar exited with error after drain: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for rust sidecar process to exit after drain")
	}
}

func TestSidecarRealRustBinarySameHiveAccountSwapIsolatesCookies(t *testing.T) {
	rustBin := findRealRustSidecarBin(t)

	var mu sync.Mutex
	var seenCookies []string
	var callIdx int
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		callIdx++
		idx := callIdx
		seenCookies = append(seenCookies, r.Header.Get("Cookie"))
		mu.Unlock()
		if idx == 1 {
			w.Header().Set("Set-Cookie", "__oailb=cookie-acct-A; Path=/")
		}
		_, _ = io.WriteString(w, "ok")
	}))
	defer upstream.Close()

	sockPath := shortTempUnixSock(t, "rust-cookie-swap.sock")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cmd := exec.CommandContext(ctx, rustBin, "--sock", sockPath)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start rust sidecar: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c, derr := net.DialTimeout("unix", sockPath, 100*time.Millisecond); derr == nil {
			_ = c.Close()
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	fallback, err := newCodexTransport("", nil)
	if err != nil {
		t.Fatal(err)
	}
	doReq := func(cli *http.Client, cgAcct string) {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, upstream.URL+"/backend-api/codex/models", nil)
		req.Header.Set("chatgpt-account-id", cgAcct)
		resp, rerr := cli.Do(req)
		if rerr != nil {
			t.Fatalf("request failed: %v", rerr)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
	}

	// Worker gen 1 for hv-swap-1 with Account A receives Cookie A, and keeps it on subsequent requests.
	cliGen1 := &http.Client{Transport: newSidecarTransport(sockPath, "hv-swap-1", "", fallback, false), Timeout: 5 * time.Second}
	doReq(cliGen1, "acct-A")
	doReq(cliGen1, "acct-A")

	// Same worker gen 1 switching chatgpt-account-id to acct-B must NOT inherit Cookie A.
	doReq(cliGen1, "acct-B")

	// Rebuilt worker gen 2 for the SAME hive hv-swap-1 (account swap / reset) must NOT inherit Cookie A even without chatgpt-account-id change.
	cliGen2 := &http.Client{Transport: newSidecarTransport(sockPath, "hv-swap-1", "", fallback, false), Timeout: 5 * time.Second}
	doReq(cliGen2, "acct-A")

	mu.Lock()
	defer mu.Unlock()
	if len(seenCookies) != 4 {
		t.Fatalf("seenCookies = %v, want 4 entries", seenCookies)
	}
	if seenCookies[0] != "" {
		t.Fatalf("req 1 cookie = %q, want empty", seenCookies[0])
	}
	if seenCookies[1] != "__oailb=cookie-acct-A" {
		t.Fatalf("req 2 (same hive+gen+acct-A) cookie = %q, want __oailb=cookie-acct-A", seenCookies[1])
	}
	if seenCookies[2] != "" {
		t.Fatalf("req 3 (same hive, swapped to acct-B) leaked cookie = %q", seenCookies[2])
	}
	if seenCookies[3] != "" {
		t.Fatalf("req 4 (same hive, rebuilt worker gen 2) leaked cookie = %q", seenCookies[3])
	}
}
