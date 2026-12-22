package codexbridge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

type parsedClientHello struct {
	LegacyVersion     uint16
	SupportedVersions []uint16
	PointFormats      []uint8
	PSKModes          []uint8
	CipherSuites      []uint16
	Extensions        []uint16
	Groups            []uint16
	SignatureAlgs     []uint16
	KeyShares         []keyShareInfo
	ALPN              []string
}

type keyShareInfo struct {
	Group uint16
	Len   int
}

func parseRawClientHello(t *testing.T, raw []byte) parsedClientHello {
	t.Helper()
	if len(raw) < 9 || raw[0] != 0x16 {
		t.Fatalf("expected TLS handshake record, got %x", raw[:min(len(raw), 16)])
	}
	recLen := int(binary.BigEndian.Uint16(raw[3:5]))
	body := raw[5 : 5+recLen]
	if body[0] != 0x01 {
		t.Fatalf("expected ClientHello (0x01), got 0x%02x", body[0])
	}
	ch := body[4:]
	off := 0
	out := parsedClientHello{
		LegacyVersion: binary.BigEndian.Uint16(ch[off : off+2]),
	}
	off += 2 + 32 // version + random
	sessLen := int(ch[off])
	off += 1 + sessLen
	csLen := int(binary.BigEndian.Uint16(ch[off : off+2]))
	off += 2
	for i := 0; i < csLen; i += 2 {
		out.CipherSuites = append(out.CipherSuites, binary.BigEndian.Uint16(ch[off+i:off+i+2]))
	}
	off += csLen
	compLen := int(ch[off])
	off += 1 + compLen
	extTotalLen := int(binary.BigEndian.Uint16(ch[off : off+2]))
	off += 2
	extEnd := off + extTotalLen
	for off+4 <= extEnd && off+4 <= len(ch) {
		extID := binary.BigEndian.Uint16(ch[off : off+2])
		extLen := int(binary.BigEndian.Uint16(ch[off+2 : off+4]))
		off += 4
		data := ch[off : off+extLen]
		off += extLen
		out.Extensions = append(out.Extensions, extID)
		switch extID {
		case 0x000a: // supported_groups
			l := int(binary.BigEndian.Uint16(data[0:2]))
			for i := 2; i+2 <= 2+l; i += 2 {
				out.Groups = append(out.Groups, binary.BigEndian.Uint16(data[i:i+2]))
			}
		case 0x000b: // ec_point_formats
			l := int(data[0])
			out.PointFormats = append(out.PointFormats, data[1:1+l]...)
		case 0x000d: // signature_algorithms
			l := int(binary.BigEndian.Uint16(data[0:2]))
			for i := 2; i+2 <= 2+l; i += 2 {
				out.SignatureAlgs = append(out.SignatureAlgs, binary.BigEndian.Uint16(data[i:i+2]))
			}
		case 0x0010: // ALPN
			l := int(binary.BigEndian.Uint16(data[0:2]))
			p := 2
			for p < 2+l {
				pl := int(data[p])
				p++
				out.ALPN = append(out.ALPN, string(data[p:p+pl]))
				p += pl
			}
		case 0x002b: // supported_versions
			l := int(data[0])
			for i := 1; i+2 <= 1+l; i += 2 {
				out.SupportedVersions = append(out.SupportedVersions, binary.BigEndian.Uint16(data[i:i+2]))
			}
		case 0x002d: // psk_key_exchange_modes
			l := int(data[0])
			out.PSKModes = append(out.PSKModes, data[1:1+l]...)
		case 0x0033: // key_share
			l := int(binary.BigEndian.Uint16(data[0:2]))
			p := 2
			for p+4 <= 2+l {
				g := binary.BigEndian.Uint16(data[p : p+2])
				kl := int(binary.BigEndian.Uint16(data[p+2 : p+4]))
				p += 4 + kl
				out.KeyShares = append(out.KeyShares, keyShareInfo{Group: g, Len: kl})
			}
		}
	}
	return out
}

func readOneClientHelloRecord(t *testing.T, br *bufio.Reader) []byte {
	t.Helper()
	hdr := make([]byte, 5)
	if _, err := io.ReadFull(br, hdr); err != nil {
		t.Fatalf("read TLS header: %v", err)
	}
	recLen := int(binary.BigEndian.Uint16(hdr[3:5]))
	payload := make([]byte, recLen)
	if _, err := io.ReadFull(br, payload); err != nil {
		t.Fatalf("read TLS payload: %v", err)
	}
	return append(hdr, payload...)
}

func TestCodexHTTPClientHelloMatchesOfficialLinuxOpenSSL(t *testing.T) {
	wantCiphers := []uint16{
		4866, 4867, 4865, 49196, 49200, 159, 52393, 52392, 52394, 49195, 49199, 158, 49188,
		49192, 107, 49187, 49191, 103, 49162, 49172, 57, 49161, 49171, 51, 157, 156, 61, 60,
		53, 47,
	}
	wantExts := []uint16{65281, 0, 11, 10, 35, 22, 23, 13, 43, 45, 51}
	wantGroups := []uint16{4588, 29, 23, 30, 24, 25, 256, 257}
	wantSigAlgs := []uint16{
		2309, 2310, 2308, 1027, 1283, 1539, 2055, 2056, 2074, 2075, 2076, 2057, 2058, 2059,
		2052, 2053, 2054, 1025, 1281, 1537, 771, 769, 770, 1026, 1282, 1538,
	}
	wantKeyShares := []keyShareInfo{{Group: 4588, Len: 1216}, {Group: 29, Len: 32}}

	checkHello := func(t *testing.T, got parsedClientHello) {
		t.Helper()
		if got.LegacyVersion != 0x0303 {
			t.Fatalf("legacy_version = 0x%04x, want 0x0303", got.LegacyVersion)
		}
		if !slices.Equal(got.SupportedVersions, []uint16{0x0304, 0x0303}) {
			t.Fatalf("supported_versions = %v, want [0x0304 0x0303]", got.SupportedVersions)
		}
		if !slices.Equal(got.PointFormats, []uint8{0}) {
			t.Fatalf("point_formats = %v, want [0]", got.PointFormats)
		}
		if !slices.Equal(got.PSKModes, []uint8{1}) {
			t.Fatalf("psk_modes = %v, want [1]", got.PSKModes)
		}
		if !slices.Equal(got.CipherSuites, wantCiphers) {
			t.Fatalf("cipher_suites = %v, want %v", got.CipherSuites, wantCiphers)
		}
		if !slices.Equal(got.Extensions, wantExts) {
			t.Fatalf("extensions = %v, want %v", got.Extensions, wantExts)
		}
		if !slices.Equal(got.Groups, wantGroups) {
			t.Fatalf("groups = %v, want %v", got.Groups, wantGroups)
		}
		if !slices.Equal(got.SignatureAlgs, wantSigAlgs) {
			t.Fatalf("signature_algorithms = %v, want %v", got.SignatureAlgs, wantSigAlgs)
		}
		if !slices.Equal(got.KeyShares, wantKeyShares) {
			t.Fatalf("key_shares = %+v, want %+v", got.KeyShares, wantKeyShares)
		}
		if len(got.ALPN) != 0 {
			t.Fatalf("ALPN = %v, want empty (HTTP/1.1)", got.ALPN)
		}
	}

	t.Run("direct", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		helloCh := make(chan parsedClientHello, 1)
		go func() {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			raw := readOneClientHelloRecord(t, bufio.NewReader(c))
			helloCh <- parseRawClientHello(t, raw)
		}()

		cli, err := NewHTTPClientWithTimeout("", 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_, port, _ := net.SplitHostPort(ln.Addr().String())
		_, _ = cli.Get("https://localhost:" + port + "/backend-api/codex/models")
		checkHello(t, <-helloCh)
	})

	t.Run("via_http_connect_proxy", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		helloCh := make(chan parsedClientHello, 1)
		connectTargetCh := make(chan string, 1)
		go func() {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
			br := bufio.NewReader(c)
			req, err := http.ReadRequest(br)
			if err != nil || req.Method != http.MethodConnect {
				return
			}
			if ua := req.Header.Get("User-Agent"); ua != "" {
				t.Errorf("unexpected CONNECT User-Agent leak: %q", ua)
			}
			connectTargetCh <- req.Host
			_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
			raw := readOneClientHelloRecord(t, br)
			helloCh <- parseRawClientHello(t, raw)
		}()

		cli, err := NewHTTPClientWithTimeout("http://"+ln.Addr().String(), 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = cli.Get("https://chatgpt.com/backend-api/codex/models")
		if target := <-connectTargetCh; target != "chatgpt.com:443" {
			t.Fatalf("CONNECT target = %q, want chatgpt.com:443", target)
		}
		checkHello(t, <-helloCh)
	})
}

func TestCodexWebSocketClientHelloMatchesOfficialRustls(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	helloCh := make(chan parsedClientHello, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		br := bufio.NewReader(c)
		req, err := http.ReadRequest(br)
		if err != nil || req.Method != http.MethodConnect {
			return
		}
		_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
		raw := readOneClientHelloRecord(t, br)
		helloCh <- parseRawClientHello(t, raw)
	}()

	tr, err := newCodexTransport("http://"+ln.Addr().String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := SaveCredentials(dir, &Credentials{AccessToken: "tok", AccountID: "acct-1"}); err != nil {
		t.Fatal(err)
	}
	h := NewWorkerHandler(Config{
		VolumeDir:    dir,
		CodexBaseURL: "https://chatgpt.com/backend-api/codex",
		HTTPClient:   &http.Client{Transport: tr, Timeout: 3 * time.Second},
	})
	defer h.Close()

	reqBody := []byte(`{"model":"gpt-6-astra","stream":true,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}]}`)
	req := httptest.NewRequest(http.MethodPost, "https://chatgpt.com/backend-api/codex/responses", bytes.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer tok")
	_, _ = h.socketResponse(req, reqBody, "test-scope")

	var got parsedClientHello
	select {
	case got = <-helloCh:
	case <-time.After(3 * time.Second):
		t.Fatal("socketResponse did not dial WebSocket via codexTransport uTLS dialer")
	}

	wantCiphers := []uint16{4866, 4865, 4867, 49196, 49195, 52393, 49200, 49199, 52392, 255}
	wantExtsSorted := []uint16{0, 5, 10, 11, 13, 23, 35, 43, 45, 51}
	wantGroups := []uint16{4588, 29, 23, 24}
	wantSigAlgs := []uint16{1283, 1027, 1539, 2055, 2054, 2053, 2052, 1537, 1281, 1025, 2308, 2309, 2310}
	wantKeyShares := []keyShareInfo{{Group: 4588, Len: 1216}, {Group: 29, Len: 32}}

	if !slices.Equal(got.CipherSuites, wantCiphers) {
		t.Fatalf("ws cipher_suites = %v, want %v", got.CipherSuites, wantCiphers)
	}
	gotExts := slices.Clone(got.Extensions)
	slices.Sort(gotExts)
	if !slices.Equal(gotExts, wantExtsSorted) {
		t.Fatalf("ws extensions (sorted) = %v, want %v", gotExts, wantExtsSorted)
	}
	if !slices.Equal(got.Groups, wantGroups) {
		t.Fatalf("ws groups = %v, want %v", got.Groups, wantGroups)
	}
	if !slices.Equal(got.SignatureAlgs, wantSigAlgs) {
		t.Fatalf("ws signature_algorithms = %v, want %v", got.SignatureAlgs, wantSigAlgs)
	}
	if !slices.Equal(got.KeyShares, wantKeyShares) {
		t.Fatalf("ws key_shares = %+v, want %+v", got.KeyShares, wantKeyShares)
	}
	if len(got.ALPN) != 0 {
		t.Fatalf("ws ALPN = %v, want empty", got.ALPN)
	}
}

func TestCodexUTLSEndToEndHTTP1AndWebSocketWithOrderedJSON(t *testing.T) {
	upgrader := websocket.Upgrader{EnableCompression: true}
	var gotWSFrame []byte
	var gotHTTPProto string
	var gotHTTPCurve tls.CurveID
	var gotWSCurve tls.CurveID

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			if r.TLS != nil {
				gotWSCurve = r.TLS.CurveID
			}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			gotWSFrame = append([]byte(nil), raw...)
			_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp_1","status":"completed"}}`))
			return
		}
		gotHTTPProto = r.Proto
		if r.TLS != nil {
			gotHTTPCurve = r.TLS.CurveID
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"models":[{"slug":"gpt-6-astra","visibility":"list"}]}`)
	}))
	// Offer both h2 and http/1.1 on the server; client MUST still speak HTTP/1.1 (no h2 ALPN).
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	// Spin up a real local HTTP CONNECT tunnel in front of the TLS server to verify proxied uTLS end-to-end.
	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer proxyLn.Close()
	go func() {
		for {
			c, err := proxyLn.Accept()
			if err != nil {
				return
			}
			go func(clientConn net.Conn) {
				defer clientConn.Close()
				br := bufio.NewReader(clientConn)
				req, err := http.ReadRequest(br)
				if err != nil || req.Method != http.MethodConnect {
					return
				}
				up, err := net.Dial("tcp", req.Host)
				if err != nil {
					return
				}
				defer up.Close()
				_, _ = io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n")
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(up, br); done <- struct{}{} }()
				go func() { _, _ = io.Copy(clientConn, up); done <- struct{}{} }()
				<-done
			}(c)
		}
	}()

	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	tr, err := newCodexTransport("http://"+proxyLn.Addr().String(), pool)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Transport: tr, Timeout: 5 * time.Second}

	// 1. Real TLS 1.3 HTTP/1.1 request through CONNECT proxy.
	resp, err := cli.Get(srv.URL + "/backend-api/codex/models")
	if err != nil {
		t.Fatalf("uTLS HTTP GET failed: %v", err)
	}
	_ = resp.Body.Close()
	if gotHTTPProto != "HTTP/1.1" {
		t.Fatalf("upstream observed proto = %q, want HTTP/1.1", gotHTTPProto)
	}
	if gotHTTPCurve != tls.X25519MLKEM768 && gotHTTPCurve != tls.X25519 {
		t.Fatalf("unexpected HTTP negotiated curve: %v", gotHTTPCurve)
	}

	// 2. Real TLS 1.3 WebSocket response.create turn through CONNECT proxy + ordered JSON check.
	dir := t.TempDir()
	if err := SaveCredentials(dir, &Credentials{AccessToken: "tok", AccountID: "acct-1"}); err != nil {
		t.Fatal(err)
	}
	h := NewWorkerHandler(Config{
		VolumeDir:    dir,
		CodexBaseURL: srv.URL + "/backend-api/codex",
		HTTPClient:   cli,
	})
	defer h.Close()

	body := []byte(`{
		"stream": true,
		"prompt_cache_key": "conv-1",
		"store": false,
		"tools": [],
		"instructions": "be brief",
		"model": "gpt-6-astra",
		"reasoning": {"effort":"medium"},
		"input": [{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}],
		"parallel_tool_calls": true,
		"include": ["reasoning.encrypted_content"],
		"tool_choice": "auto",
		"z_extra": 1
	}`)
	req := httptest.NewRequest(http.MethodPost, srv.URL+"/backend-api/codex/responses", bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("X-Codex-Turn-State", "turn-state-1")
	wsResp, err := h.socketResponse(req, body, "scope-1")
	if err != nil {
		t.Fatalf("uTLS socketResponse failed: %v", err)
	}
	if wsResp == nil {
		t.Fatal("expected non-nil WebSocket response, got nil (fell back to HTTP)")
	}
	_, _ = io.ReadAll(wsResp.Body)
	_ = wsResp.Body.Close()

	if gotWSCurve != tls.X25519MLKEM768 && gotWSCurve != tls.X25519 {
		t.Fatalf("unexpected WebSocket negotiated curve: %v", gotWSCurve)
	}

	keys := topLevelJSONKeys(t, gotWSFrame)
	wantKeys := []string{
		"type",
		"model",
		"instructions",
		"input",
		"tools",
		"tool_choice",
		"parallel_tool_calls",
		"reasoning",
		"store",
		"stream",
		"include",
		"prompt_cache_key",
		"client_metadata",
		"z_extra",
	}
	if !slices.Equal(keys, wantKeys) {
		t.Fatalf("response.create JSON key order = %v, want %v", keys, wantKeys)
	}

	// 3. Verify getUsage retry preserves uTLS transport with DisableKeepAlives=true.
	usageReq, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL+"/wham/usage", nil)
	if u, err := url.Parse(srv.URL); err != nil || u.Scheme != "https" {
		t.Fatalf("unexpected srv URL %q", srv.URL)
	}
	cloned := tr.cloneDisableKeepAlives()
	if !cloned.base.DisableKeepAlives {
		t.Fatal("expected cloned codexTransport to have DisableKeepAlives=true")
	}
	if tr.base.WriteBufferSize != 64<<10 || cloned.base.WriteBufferSize != 64<<10 {
		t.Fatalf("WriteBufferSize = %d / %d, want %d", tr.base.WriteBufferSize, cloned.base.WriteBufferSize, 64<<10)
	}
	uResp, err := (&http.Client{Transport: cloned}).Do(usageReq)
	if err != nil {
		t.Fatalf("cloned uTLS transport GET failed: %v", err)
	}
	_ = uResp.Body.Close()
}

func topLevelJSONKeys(t *testing.T, raw []byte) []string {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		t.Fatalf("expected JSON object, got %v err=%v raw=%s", tok, err, string(raw))
	}
	var keys []string
	for dec.More() {
		kTok, err := dec.Token()
		if err != nil {
			t.Fatalf("read key: %v", err)
		}
		key, ok := kTok.(string)
		if !ok {
			t.Fatalf("expected string key, got %T", kTok)
		}
		keys = append(keys, key)
		var discard json.RawMessage
		if err := dec.Decode(&discard); err != nil {
			t.Fatalf("skip value for %s: %v", key, err)
		}
	}
	return keys
}

func TestCodexTLSHandshakeTimeoutClosesStalledConnection(t *testing.T) {
	// 1. Stalled peer accepts TCP and reads ClientHello without sending ServerHello.
	// Even when http.Client times out earlier (and net/http detaches req cancel from dialCtx),
	// the independent handshakeTimeout must close the underlying TCP connection promptly.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	peerClosed := make(chan time.Duration, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		start := time.Now()
		buf := make([]byte, 2048)
		for {
			_, rerr := c.Read(buf)
			if rerr != nil {
				peerClosed <- time.Since(start)
				return
			}
		}
	}()

	tr, err := newCodexTransport("", nil)
	if err != nil {
		t.Fatal(err)
	}
	tr.dialer.handshakeTimeout = 180 * time.Millisecond
	cli := &http.Client{Transport: tr, Timeout: 60 * time.Millisecond}

	_, port, _ := net.SplitHostPort(ln.Addr().String())
	_, reqErr := cli.Get("https://localhost:" + port + "/backend-api/codex/models")
	if reqErr == nil {
		t.Fatal("expected request timeout against stalled TLS peer")
	}

	select {
	case elapsed := <-peerClosed:
		if elapsed > 2*time.Second {
			t.Fatalf("stalled TLS connection stayed open for %v (expected ~180ms)", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stalled TLS connection leaked past handshakeTimeout after request cancellation")
	}

	// 2. Handshake timeout must NOT truncate normal streaming responses lasting longer than handshakeTimeout.
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, _ := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: part1\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		time.Sleep(260 * time.Millisecond)
		_, _ = io.WriteString(w, "data: part2\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer srv.Close()

	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	streamTr, err := newCodexTransport("", pool)
	if err != nil {
		t.Fatal(err)
	}
	streamTr.dialer.handshakeTimeout = 120 * time.Millisecond
	streamCli := &http.Client{Transport: streamTr}

	resp, err := streamCli.Get(srv.URL + "/backend-api/codex/responses")
	if err != nil {
		t.Fatalf("streaming GET failed: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading stream longer than handshakeTimeout failed: %v", err)
	}
	if !strings.Contains(string(body), "part1") || !strings.Contains(string(body), "part2") {
		t.Fatalf("unexpected stream body: %q", string(body))
	}
}

func TestCodexHTTPConnectProxyAuthSpecialChars(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer srv.Close()

	const wantUser = "user@corp"
	const wantPass = "p@ss/w%rd:123"
	wantHeader := "Basic " + base64.StdEncoding.EncodeToString([]byte(wantUser+":"+wantPass))

	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer proxyLn.Close()

	var gotAuth string
	var authMu sync.Mutex
	go func() {
		for {
			c, err := proxyLn.Accept()
			if err != nil {
				return
			}
			go func(clientConn net.Conn) {
				defer clientConn.Close()
				br := bufio.NewReader(clientConn)
				req, err := http.ReadRequest(br)
				if err != nil || req.Method != http.MethodConnect {
					return
				}
				auth := req.Header.Get("Proxy-Authorization")
				authMu.Lock()
				gotAuth = auth
				authMu.Unlock()
				if auth != wantHeader {
					_, _ = io.WriteString(clientConn, "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n")
					return
				}
				up, err := net.Dial("tcp", req.Host)
				if err != nil {
					_, _ = io.WriteString(clientConn, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
					return
				}
				defer up.Close()
				_, _ = io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n")
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(up, br); done <- struct{}{} }()
				go func() { _, _ = io.Copy(clientConn, up); done <- struct{}{} }()
				<-done
			}(c)
		}
	}()

	proxyURL := &url.URL{
		Scheme: "http",
		User:   url.UserPassword(wantUser, wantPass),
		Host:   proxyLn.Addr().String(),
	}
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	tr, err := newCodexTransport(proxyURL.String(), pool)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Transport: tr, Timeout: 5 * time.Second}
	resp, err := cli.Get(srv.URL + "/backend-api/codex/models")
	if err != nil {
		authMu.Lock()
		seen := gotAuth
		authMu.Unlock()
		t.Fatalf("proxy CONNECT with special-char password failed: %v (got Proxy-Authorization=%q want=%q)", err, seen, wantHeader)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	// RFC 7617 also requires the trailing colon when password is omitted (e.g. http://tokenonly@proxy).
	wantHeader = "Basic " + base64.StdEncoding.EncodeToString([]byte("tokenonly:"))
	userOnlyProxy := &url.URL{
		Scheme: "http",
		User:   url.User("tokenonly"),
		Host:   proxyLn.Addr().String(),
	}
	trUserOnly, err := newCodexTransport(userOnlyProxy.String(), pool)
	if err != nil {
		t.Fatal(err)
	}
	resp2, err := (&http.Client{Transport: trUserOnly, Timeout: 5 * time.Second}).Get(srv.URL + "/backend-api/codex/models")
	if err != nil {
		authMu.Lock()
		seen := gotAuth
		authMu.Unlock()
		t.Fatalf("proxy CONNECT with username-only auth failed: %v (got Proxy-Authorization=%q want=%q)", err, seen, wantHeader)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("username-only status = %d, want 200", resp2.StatusCode)
	}
}

func TestCodexSOCKS5HandshakeTimeoutClosesStalledConnection(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	peerClosed := make(chan time.Duration, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		start := time.Now()
		buf := make([]byte, 256)
		for {
			if _, rerr := c.Read(buf); rerr != nil {
				peerClosed <- time.Since(start)
				return
			}
		}
	}()

	tr, err := newCodexTransport("socks5://"+ln.Addr().String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	tr.dialer.baseDial.Timeout = 160 * time.Millisecond
	cli := &http.Client{Transport: tr, Timeout: 60 * time.Millisecond}
	_, reqErr := cli.Get("https://chatgpt.com/backend-api/codex/models")
	if reqErr == nil {
		t.Fatal("expected request error against stalled SOCKS5 proxy")
	}
	select {
	case elapsed := <-peerClosed:
		if elapsed > 2*time.Second {
			t.Fatalf("stalled SOCKS5 connection stayed open for %v (expected ~160ms)", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("stalled SOCKS5 proxy connection leaked past connect timeout")
	}
}

func TestCodexTransportDispatchesSIWCAPIHostToStandardHTTP2(t *testing.T) {
	var mu sync.Mutex
	var gotProtos []string
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotProtos = append(gotProtos, r.Host+"="+r.Proto)
		mu.Unlock()
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	// Proxy routes both chatgpt.com:443 and api.openai.com:443 to our local h2 TLS server.
	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer proxyLn.Close()
	srvAddr := srv.Listener.Addr().String()
	go func() {
		for {
			c, err := proxyLn.Accept()
			if err != nil {
				return
			}
			go func(clientConn net.Conn) {
				defer clientConn.Close()
				br := bufio.NewReader(clientConn)
				req, err := http.ReadRequest(br)
				if err != nil || req.Method != http.MethodConnect {
					return
				}
				up, err := net.Dial("tcp", srvAddr)
				if err != nil {
					return
				}
				defer up.Close()
				_, _ = io.WriteString(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n")
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(up, br); done <- struct{}{} }()
				go func() { _, _ = io.Copy(clientConn, up); done <- struct{}{} }()
				<-done
			}(c)
		}
	}()

	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	tr, err := newCodexTransport("http://"+proxyLn.Addr().String(), pool)
	if err != nil {
		t.Fatal(err)
	}
	// Allow test cert (signed for 127.0.0.1/example.com) when dialing virtual hostnames.
	tr.standard.TLSClientConfig.InsecureSkipVerify = true

	// Verify api.openai.com uses standard HTTP/2 transport.
	cli := &http.Client{Transport: tr, Timeout: 5 * time.Second}
	resp, err := cli.Get("https://api.openai.com/v1/models")
	if err != nil {
		t.Fatalf("SIWC api.openai.com GET failed: %v", err)
	}
	_ = resp.Body.Close()

	// Verify SIWC OAuth/refresh/JWKS requests tagged with withStandardTransport also use standard HTTP/2.
	siwcAuthReq, _ := http.NewRequestWithContext(withStandardTransport(context.Background()), http.MethodGet, "https://auth.openai.com/.well-known/jwks.json", nil)
	respSIWCAuth, err := cli.Do(siwcAuthReq)
	if err != nil {
		t.Fatalf("SIWC auth.openai.com GET failed: %v", err)
	}
	_ = respSIWCAuth.Body.Close()

	// Verify codexBackend host (localhost) uses HTTP/1.1 uTLS transport.
	resp2, err := cli.Get(srv.URL + "/backend-api/codex/models")
	if err != nil {
		t.Fatalf("Codex backend GET failed: %v", err)
	}
	_ = resp2.Body.Close()

	mu.Lock()
	got := slices.Clone(gotProtos)
	mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("got protos = %v, want 3 entries", got)
	}
	if got[0] != "api.openai.com=HTTP/2.0" {
		t.Fatalf("api.openai.com proto = %q, want api.openai.com=HTTP/2.0", got[0])
	}
	if got[1] != "auth.openai.com=HTTP/2.0" {
		t.Fatalf("auth.openai.com (SIWC) proto = %q, want auth.openai.com=HTTP/2.0", got[1])
	}
	if !strings.HasSuffix(got[2], "=HTTP/1.1") {
		t.Fatalf("codex backend proto = %q, want HTTP/1.1", got[2])
	}
}

func TestCodexTransportConcurrentRequestsAndProxyErrors(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer srv.Close()

	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	tr, err := newCodexTransport("", pool)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Transport: tr, Timeout: 5 * time.Second}

	var wg sync.WaitGroup
	errs := make(chan error, 12)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := cli.Get(srv.URL + "/backend-api/codex/models")
			if err != nil {
				errs <- err
				return
			}
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
		}()
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/backend-api/codex/models", nil)
			if resp, err := cli.Do(req); err == nil {
				_ = resp.Body.Close()
				errs <- context.Canceled
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent codexTransport error: %v", err)
	}
}

func TestCodexTransportIgnoresEnvProxyWhenUnbound(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer srv.Close()

	// Point HTTPS_PROXY at an unreachable address; an unbound codexTransport must dial
	// directly on both Codex (base) and SIWC (standard) paths instead of diverging via env.
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	t.Setenv("https_proxy", "http://127.0.0.1:1")
	t.Setenv("NO_PROXY", "")

	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	tr, err := newCodexTransport("", pool)
	if err != nil {
		t.Fatal(err)
	}
	cli := &http.Client{Transport: tr, Timeout: 3 * time.Second}

	resp1, err := cli.Get(srv.URL + "/backend-api/codex/models")
	if err != nil {
		t.Fatalf("unbound Codex request unexpectedly used env proxy: %v", err)
	}
	_ = resp1.Body.Close()

	siwcReq, _ := http.NewRequestWithContext(withStandardTransport(context.Background()), http.MethodGet, srv.URL+"/.well-known/jwks.json", nil)
	resp2, err := cli.Do(siwcReq)
	if err != nil {
		t.Fatalf("unbound SIWC request unexpectedly used env proxy: %v", err)
	}
	_ = resp2.Body.Close()
}
