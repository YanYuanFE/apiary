package codexbridge

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	utls "github.com/refraction-networking/utls"
	xproxy "golang.org/x/net/proxy"
)

type codexTLSProfile int

const (
	codexTLSProfileHTTP codexTLSProfile = iota
	codexTLSProfileWebSocket
)

const (
	defaultCodexTLSHandshakeTimeout = 10 * time.Second
	defaultCodexConnectTimeout      = 30 * time.Second
)

// codexDialer establishes outbound connections (direct, HTTP CONNECT, or SOCKS5)
// and performs uTLS handshakes mimicking official Linux Codex CLI:
//   - HTTP: vendored OpenSSL 3.x (HTTP/1.1, no ALPN)
//   - WebSocket: rustls 0.23 + aws-lc-rs (no ALPN)
type codexDialer struct {
	proxyURL         *url.URL
	rootCAs          *x509.CertPool
	baseDial         *net.Dialer
	handshakeTimeout time.Duration
}

// codexTransport dispatches Codex Backend / device-auth traffic over HTTP/1.1 + uTLS
// (`base`), while keeping standard OpenAI API hosts such as SIWC's api.openai.com on a
// standard Go HTTP/2 transport (`standard`) over the same account proxy.
// It is recognized by socket.go (to reuse the same proxy + WebSocket uTLS dialer)
// and by usage_get.go (to clone with DisableKeepAlives on transport retry).
type codexTransport struct {
	base     *http.Transport
	standard *http.Transport
	dialer   *codexDialer
}

type standardTransportCtxKey struct{}

// withStandardTransport marks requests (e.g. SIWC OAuth/refresh/JWKS on auth.openai.com)
// to bypass the ChatGPT Backend HTTP/1.1 + uTLS transport and use standard HTTP/2 + crypto/tls.
func withStandardTransport(ctx context.Context) context.Context {
	return context.WithValue(ctx, standardTransportCtxKey{}, true)
}

func useStandardTransport(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(standardTransportCtxKey{}).(bool)
	return v
}

func isStandardOpenAIAPIHost(host string) bool {
	h := strings.ToLower(strings.TrimSpace(host))
	return h == "api.openai.com" || strings.HasSuffix(h, ".api.openai.com")
}

func (t *codexTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if t.standard != nil && req != nil && (useStandardTransport(req.Context()) || (req.URL != nil && isStandardOpenAIAPIHost(req.URL.Hostname()))) {
		return t.standard.RoundTrip(req)
	}
	return t.base.RoundTrip(req)
}

func (t *codexTransport) CloseIdleConnections() {
	t.base.CloseIdleConnections()
	if t.standard != nil {
		t.standard.CloseIdleConnections()
	}
}

func (t *codexTransport) cloneDisableKeepAlives() *codexTransport {
	clonedBase := t.base.Clone()
	clonedBase.DisableKeepAlives = true
	var clonedStd *http.Transport
	if t.standard != nil {
		clonedStd = t.standard.Clone()
		clonedStd.DisableKeepAlives = true
	}
	return &codexTransport{
		base:     clonedBase,
		standard: clonedStd,
		dialer:   t.dialer,
	}
}

// NewHTTPClient builds an HTTP/1.1-only Codex HTTP client with uTLS fingerprinting
// (Linux vendored OpenSSL profile for HTTP and rustls+aws-lc-rs profile for WebSocket).
// Empty proxyURL dials directly.
func NewHTTPClient(proxyURL string) (*http.Client, error) {
	return NewHTTPClientWithTimeout(proxyURL, 0)
}

// NewHTTPClientWithTimeout is like NewHTTPClient with an explicit client timeout
// (used by short-lived auth/revoke calls; streaming inference should use timeout 0).
func NewHTTPClientWithTimeout(proxyURL string, timeout time.Duration) (*http.Client, error) {
	tr, err := newCodexTransport(proxyURL, nil)
	if err != nil {
		return nil, err
	}
	return &http.Client{Transport: tr, Timeout: timeout}, nil
}

func newCodexTransport(proxyURL string, rootCAs *x509.CertPool) (*codexTransport, error) {
	var parsed *url.URL
	if p := strings.TrimSpace(proxyURL); p != "" {
		u, err := url.Parse(p)
		if err != nil {
			return nil, fmt.Errorf("invalid codex proxy url: %w", err)
		}
		parsed = u
	}

	d := &codexDialer{
		proxyURL: parsed,
		rootCAs:  rootCAs,
		baseDial: &net.Dialer{
			Timeout:   defaultCodexConnectTimeout,
			KeepAlive: 30 * time.Second,
		},
		handshakeTimeout: defaultCodexTLSHandshakeTimeout,
	}

	base := http.DefaultTransport.(*http.Transport).Clone()
	base.IdleConnTimeout = 30 * time.Second
	// Match OpenSSL's full-sized TLS records (64KB HTTP write buffer + disabled dynamic record sizing)
	// instead of Go's 4KB buffer + gradual MSS record ramp-up (see Magpie netproxy.wholeRecords).
	base.WriteBufferSize = 64 << 10
	// Official Codex speaks HTTP/1.1 (no h2 ALPN) to ChatGPT's backend.
	base.ForceAttemptHTTP2 = false
	base.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
	// For http:// requests, delegate to net/http's proxy handling (absolute-URI proxy request).
	// For https:// requests, return nil so net/http ALWAYS invokes DialTLSContext, where
	// codexDialer establishes the HTTP CONNECT / SOCKS5 tunnel and runs uTLS instead of
	// net/http's built-in crypto/tls bypass.
	base.Proxy = func(req *http.Request) (*url.URL, error) {
		if parsed != nil && req != nil && req.URL != nil && strings.EqualFold(req.URL.Scheme, "http") {
			return parsed, nil
		}
		return nil, nil
	}
	base.DialContext = d.baseDial.DialContext
	base.DialTLSContext = d.dialHTTPTLS

	standard := http.DefaultTransport.(*http.Transport).Clone()
	standard.IdleConnTimeout = 30 * time.Second
	standard.TLSHandshakeTimeout = defaultCodexTLSHandshakeTimeout
	if parsed != nil {
		standard.Proxy = http.ProxyURL(parsed)
	} else {
		// Match base's explicit-egress semantics: never silently inherit HTTPS_PROXY
		// when no account proxy is bound.
		standard.Proxy = nil
	}
	if rootCAs != nil {
		standard.TLSClientConfig = &tls.Config{RootCAs: rootCAs}
	}

	return &codexTransport{
		base:     base,
		standard: standard,
		dialer:   d,
	}, nil
}

func (d *codexDialer) dialHTTPTLS(ctx context.Context, network, addr string) (net.Conn, error) {
	return d.dialTLS(ctx, network, addr, codexTLSProfileHTTP)
}

func (d *codexDialer) dialWSTLS(ctx context.Context, network, addr string) (net.Conn, error) {
	return d.dialTLS(ctx, network, addr, codexTLSProfileWebSocket)
}

func (d *codexDialer) dialTLS(ctx context.Context, network, addr string, profile codexTLSProfile) (net.Conn, error) {
	rawConn, err := d.dialRaw(ctx, network, addr)
	if err != nil {
		return nil, err
	}

	serverName, _, err := net.SplitHostPort(addr)
	if err != nil {
		serverName = addr
	}

	cfg := &utls.Config{
		ServerName:                  serverName,
		RootCAs:                     d.rootCAs,
		DynamicRecordSizingDisabled: true,
	}
	uconn := utls.UClient(rawConn, cfg, utls.HelloCustom)
	var spec utls.ClientHelloSpec
	switch profile {
	case codexTLSProfileWebSocket:
		spec = codexWebSocketClientHelloSpec()
	default:
		spec = codexLinuxHTTPClientHelloSpec()
	}
	if err := uconn.ApplyPreset(&spec); err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("apply codex uTLS preset: %w", err)
	}
	// net/http ignores Transport.TLSHandshakeTimeout when DialTLSContext is set and strips
	// request cancellation from dialCtx; enforce an independent handshake timeout here so a
	// silent peer/proxy can never leak the connection or goroutine, while leaving the
	// post-handshake connection deadline cleared for long SSE/WebSocket streams.
	hsCtx, cancel := context.WithTimeout(ctx, d.effectiveHandshakeTimeout())
	defer cancel()
	if err := uconn.HandshakeContext(hsCtx); err != nil {
		_ = rawConn.Close()
		return nil, err
	}
	_ = uconn.SetDeadline(time.Time{})
	return uconn, nil
}

func (d *codexDialer) effectiveHandshakeTimeout() time.Duration {
	if d.handshakeTimeout > 0 {
		return d.handshakeTimeout
	}
	return defaultCodexTLSHandshakeTimeout
}

func (d *codexDialer) effectiveConnectTimeout() time.Duration {
	if d.baseDial != nil && d.baseDial.Timeout > 0 {
		return d.baseDial.Timeout
	}
	return defaultCodexConnectTimeout
}

// dialRaw establishes a raw TCP connection to target addr, tunneling through HTTP CONNECT
// or SOCKS5 when proxyURL is configured.
func (d *codexDialer) dialRaw(ctx context.Context, network, addr string) (net.Conn, error) {
	if d.proxyURL == nil {
		return d.baseDial.DialContext(ctx, network, addr)
	}
	scheme := strings.ToLower(strings.TrimSpace(d.proxyURL.Scheme))
	switch scheme {
	case "http", "https":
		return d.dialHTTPConnect(ctx, network, addr, scheme == "https")
	case "socks5", "socks5h":
		dialer, err := xproxy.FromURL(d.proxyURL, d.baseDial)
		if err != nil {
			return nil, fmt.Errorf("build socks5 dialer: %w", err)
		}
		// Bound both TCP connect and SOCKS5 greeting/CONNECT handshake when dialCtx has no deadline.
		socksCtx, cancel := context.WithTimeout(ctx, d.effectiveConnectTimeout())
		defer cancel()
		if cd, ok := dialer.(xproxy.ContextDialer); ok {
			return cd.DialContext(socksCtx, network, addr)
		}
		return dialer.Dial(network, addr)
	default:
		return nil, fmt.Errorf("unsupported codex proxy scheme %q", d.proxyURL.Scheme)
	}
}

func (d *codexDialer) dialHTTPConnect(ctx context.Context, network, targetAddr string, proxyTLS bool) (net.Conn, error) {
	proxyAddr := d.proxyURL.Host
	if _, _, err := net.SplitHostPort(proxyAddr); err != nil {
		if proxyTLS {
			proxyAddr = net.JoinHostPort(proxyAddr, "443")
		} else {
			proxyAddr = net.JoinHostPort(proxyAddr, "80")
		}
	}

	conn, err := d.baseDial.DialContext(ctx, network, proxyAddr)
	if err != nil {
		return nil, err
	}
	if proxyTLS {
		host, _, _ := net.SplitHostPort(proxyAddr)
		tlsConn := tls.Client(conn, &tls.Config{ServerName: host, RootCAs: d.rootCAs})
		hsCtx, cancel := context.WithTimeout(ctx, d.effectiveHandshakeTimeout())
		err := tlsConn.HandshakeContext(hsCtx)
		cancel()
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		_ = tlsConn.SetDeadline(time.Time{})
		conn = tlsConn
	}

	// Ensure CONNECT respects caller cancellation and never hangs past effectiveConnectTimeout.
	// Synchronize AfterFunc completion via afterDone so the cancel callback can never race
	// with clearing the deadline on the returned connection.
	connectDeadline := time.Now().Add(d.effectiveConnectTimeout())
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(connectDeadline) {
		connectDeadline = deadline
	}
	_ = conn.SetDeadline(connectDeadline)
	afterDone := make(chan struct{})
	stopCancel := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
		close(afterDone)
	})
	defer func() {
		if !stopCancel() {
			<-afterDone
		}
		_ = conn.SetDeadline(time.Time{})
	}()

	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: targetAddr},
		Host:   targetAddr,
		Header: http.Header{"User-Agent": {""}},
	}
	if d.proxyURL.User != nil {
		// RFC 7617 Basic auth encodes the unescaped "user:password" pair (including the colon
		// even when password is empty), not url.Userinfo.String().
		pass, _ := d.proxyURL.User.Password()
		rawCreds := d.proxyURL.User.Username() + ":" + pass
		creds := base64.StdEncoding.EncodeToString([]byte(rawCreds))
		req.Header.Set("Proxy-Authorization", "Basic "+creds)
	}
	if err := req.Write(conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("write proxy CONNECT: %w", err)
	}

	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("read proxy CONNECT response: %w", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_ = conn.Close()
		return nil, fmt.Errorf("proxy CONNECT %s failed: %s", targetAddr, resp.Status)
	}
	if br.Buffered() > 0 {
		return &bufferedConn{Conn: conn, r: br}, nil
	}
	return conn, nil
}

type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	return c.r.Read(p)
}

// codexLinuxHTTPClientHelloSpec mimics official Linux Codex CLI HTTP traffic
// (reqwest 0.12 + native-tls + vendored OpenSSL 3.x, HTTP/1.1 with no ALPN).
// Baseline verified against codex-proxy-rs official_linux_http_hello (Codex 823ea830c0).
func codexLinuxHTTPClientHelloSpec() utls.ClientHelloSpec {
	return utls.ClientHelloSpec{
		TLSVersMin:         utls.VersionTLS12,
		TLSVersMax:         utls.VersionTLS13,
		CompressionMethods: []byte{0x00},
		CipherSuites: []uint16{
			0x1302, // TLS_AES_256_GCM_SHA384
			0x1303, // TLS_CHACHA20_POLY1305_SHA256
			0x1301, // TLS_AES_128_GCM_SHA256
			0xc02c, // TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
			0xc030, // TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384
			0x009f, // TLS_DHE_RSA_WITH_AES_256_GCM_SHA384
			0xcca9, // TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256
			0xcca8, // TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256
			0xccaa, // TLS_DHE_RSA_WITH_CHACHA20_POLY1305_SHA256
			0xc02b, // TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
			0xc02f, // TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256
			0x009e, // TLS_DHE_RSA_WITH_AES_128_GCM_SHA256
			0xc024, // TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA384
			0xc028, // TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA384
			0x006b, // TLS_DHE_RSA_WITH_AES_256_CBC_SHA256
			0xc023, // TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA256
			0xc027, // TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA256
			0x0067, // TLS_DHE_RSA_WITH_AES_128_CBC_SHA256
			0xc00a, // TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA
			0xc014, // TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA
			0x0039, // TLS_DHE_RSA_WITH_AES_256_CBC_SHA
			0xc009, // TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA
			0xc013, // TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA
			0x0033, // TLS_DHE_RSA_WITH_AES_128_CBC_SHA
			0x009d, // TLS_RSA_WITH_AES_256_GCM_SHA384
			0x009c, // TLS_RSA_WITH_AES_128_GCM_SHA256
			0x003d, // TLS_RSA_WITH_AES_256_CBC_SHA256
			0x003c, // TLS_RSA_WITH_AES_128_CBC_SHA256
			0x0035, // TLS_RSA_WITH_AES_256_CBC_SHA
			0x002f, // TLS_RSA_WITH_AES_128_CBC_SHA
		},
		Extensions: []utls.TLSExtension{
			&utls.RenegotiationInfoExtension{Renegotiation: utls.RenegotiateOnceAsClient}, // 65281
			&utls.SNIExtension{},                                                           // 0
			&utls.SupportedPointsExtension{SupportedPoints: []byte{0x00}},                  // 11
			&utls.SupportedCurvesExtension{Curves: []utls.CurveID{                          // 10
				utls.X25519MLKEM768, // 4588
				utls.X25519,         // 29
				utls.CurveP256,      // 23
				utls.CurveID(30),    // X448
				utls.CurveP384,      // 24
				utls.CurveP521,      // 25
				utls.CurveID(256),   // ffdhe2048
				utls.CurveID(257),   // ffdhe3072
			}},
			&utls.SessionTicketExtension{},          // 35
			&utls.GenericExtension{Id: 22},          // 22: encrypt_then_mac
			&utls.ExtendedMasterSecretExtension{},   // 23
			&utls.SignatureAlgorithmsExtension{      // 13
				SupportedSignatureAlgorithms: []utls.SignatureScheme{
					0x0905, 0x0906, 0x0904, // ML-DSA-65, ML-DSA-87, ML-DSA-44
					0x0403, 0x0503, 0x0603, // ECDSA P-256/384/521
					0x0807, 0x0808, // Ed25519, Ed448
					0x081a, 0x081b, 0x081c, // brainpool
					0x0809, 0x080a, 0x080b, // rsa_pss_pss
					0x0804, 0x0805, 0x0806, // rsa_pss_rsae
					0x0401, 0x0501, 0x0601, // rsa_pkcs1
					0x0303, 0x0301, 0x0302, // sha224
					0x0402, 0x0502, 0x0602, // dsa
				},
			},
			&utls.SupportedVersionsExtension{Versions: []uint16{utls.VersionTLS13, utls.VersionTLS12}}, // 43
			&utls.PSKKeyExchangeModesExtension{Modes: []uint8{utls.PskModeDHE}},                        // 45
			&utls.KeyShareExtension{KeyShares: []utls.KeyShare{                                         // 51
				{Group: utls.X25519MLKEM768},
				{Group: utls.X25519},
			}},
		},
	}
}

// codexWebSocketClientHelloSpec mimics official Codex CLI WebSocket traffic
// (tokio-tungstenite + rustls 0.23.46 + aws-lc-rs 1.18.1, prefer-post-quantum, no ALPN).
// Baseline verified against codex-cli 0.155.0 live capture & codex-proxy-rs official_websocket_hello.
func codexWebSocketClientHelloSpec() utls.ClientHelloSpec {
	exts := []utls.TLSExtension{
		&utls.SessionTicketExtension{},                                // 35
		&utls.SupportedCurvesExtension{Curves: []utls.CurveID{         // 10
			utls.X25519MLKEM768, // 4588
			utls.X25519,         // 29
			utls.CurveP256,      // 23
			utls.CurveP384,      // 24
		}},
		&utls.SupportedPointsExtension{SupportedPoints: []byte{0x00}}, // 11
		&utls.PSKKeyExchangeModesExtension{Modes: []uint8{utls.PskModeDHE}}, // 45
		&utls.KeyShareExtension{KeyShares: []utls.KeyShare{            // 51
			{Group: utls.X25519MLKEM768},
			{Group: utls.X25519},
		}},
		&utls.SupportedVersionsExtension{Versions: []uint16{utls.VersionTLS13, utls.VersionTLS12}}, // 43
		&utls.StatusRequestExtension{},        // 5
		&utls.SignatureAlgorithmsExtension{    // 13
			SupportedSignatureAlgorithms: []utls.SignatureScheme{
				0x0503, 0x0403, 0x0603, // ecdsa_secp384r1_sha384, ecdsa_secp256r1_sha256, ecdsa_secp521r1_sha512
				0x0807,                 // ed25519
				0x0806, 0x0805, 0x0804, // rsa_pss_rsae_sha512/384/256
				0x0601, 0x0501, 0x0401, // rsa_pkcs1_sha512/384/256
				0x0904, 0x0905, 0x0906, // ML-DSA-44/65/87 (rustls 0.23.46 + aws-lc-rs 1.18.1)
			},
		},
		&utls.ExtendedMasterSecretExtension{}, // 23
		&utls.SNIExtension{},                  // 0
	}
	// rustls 0.23.46 randomizes extension order per handshake (JA4 sorts extensions, so JA4 stays identical).
	rand.Shuffle(len(exts), func(i, j int) {
		exts[i], exts[j] = exts[j], exts[i]
	})

	return utls.ClientHelloSpec{
		TLSVersMin:         utls.VersionTLS12,
		TLSVersMax:         utls.VersionTLS13,
		CompressionMethods: []byte{0x00},
		CipherSuites: []uint16{
			0x1302, // TLS_AES_256_GCM_SHA384
			0x1301, // TLS_AES_128_GCM_SHA256
			0x1303, // TLS_CHACHA20_POLY1305_SHA256
			0xc02c, // TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
			0xc02b, // TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256
			0xcca9, // TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256
			0xc030, // TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384
			0xc02f, // TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256
			0xcca8, // TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256
			0x00ff, // TLS_EMPTY_RENEGOTIATION_INFO_SCSV
		},
		Extensions: exts,
	}
}
