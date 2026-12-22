package codexbridge

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

const (
	envCodexTransportSock     = "APIARY_CODEX_TRANSPORT_SOCK"
	envCodexTransportAccounts = "APIARY_CODEX_TRANSPORT_ACCOUNTS"

	hdrTransportMethod    = "X-Apiary-Transport-Method"
	hdrTransportTarget    = "X-Apiary-Transport-Target"
	hdrTransportProxy     = "X-Apiary-Transport-Proxy"
	hdrTransportAccount   = "X-Apiary-Transport-Account"
	hdrTransportFreshConn = "X-Apiary-Transport-Fresh-Conn"
	hdrTransportCompress  = "X-Apiary-Transport-Compress"
	hdrTransportError     = "X-Apiary-Transport-Error"
)

type sidecarDialError struct {
	err error
}

func (e *sidecarDialError) Error() string {
	return "dial codex sidecar: " + e.err.Error()
}

func (e *sidecarDialError) Unwrap() error {
	return e.err
}

var lastSidecarFallbackLogUnix atomic.Int64

func logSidecarFallback(accountID string, err error) {
	now := time.Now().Unix()
	prev := lastSidecarFallbackLogUnix.Load()
	if now-prev < 30 || !lastSidecarFallbackLogUnix.CompareAndSwap(prev, now) {
		return
	}
	log.Printf("codex sidecar unreachable for %s, falling back to Go uTLS: %v", accountID, err)
}

// SidecarSocketPathFromEnv returns the configured Rust codex transport sidecar socket path.
func SidecarSocketPathFromEnv() string {
	return strings.TrimSpace(os.Getenv(envCodexTransportSock))
}

// SidecarAllowedForAccount reports whether accountID should route through the Rust sidecar.
// When APIARY_CODEX_TRANSPORT_ACCOUNTS is empty, all accounts are allowed; otherwise only
// listed account IDs are enabled (canary rollout).
func SidecarAllowedForAccount(accountID string) bool {
	raw := strings.TrimSpace(os.Getenv(envCodexTransportAccounts))
	if raw == "" {
		return true
	}
	acc := strings.TrimSpace(accountID)
	if acc == "" {
		return false
	}
	for _, part := range strings.Split(raw, ",") {
		if strings.EqualFold(strings.TrimSpace(part), acc) {
			return true
		}
	}
	return false
}

// sidecarTransport forwards Codex HTTP requests to the local Rust apiary-codex-transportd
// Unix socket, automatically falling back to Go uTLS (`fallback`) only when dialing the
// sidecar socket fails before any bytes are sent upstream (`fallback-utls` policy).
type sidecarTransport struct {
	sockPath   string
	accountID  string
	instanceID string
	proxyURL   string
	freshConn  bool
	unixClient *http.Client
	fallback   *codexTransport
}

// NewHTTPClientForAccount builds an HTTP client for a specific Codex account.
// When APIARY_CODEX_TRANSPORT_SOCK is configured and the account is allowed, HTTP requests
// route through the Rust sidecar with automatic pre-send fallback to Go uTLS; otherwise
// it returns the pure-Go uTLS client directly.
func NewHTTPClientForAccount(proxyURL, accountID string) (*http.Client, error) {
	return newHTTPClientForAccountWithSock(proxyURL, accountID, SidecarSocketPathFromEnv(), SidecarAllowedForAccount(accountID))
}

func newHTTPClientForAccountWithSock(proxyURL, accountID, sockPath string, allowSidecar bool) (*http.Client, error) {
	fallback, err := newCodexTransport(proxyURL, nil)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(sockPath) == "" || !allowSidecar {
		return &http.Client{Transport: fallback}, nil
	}
	return &http.Client{
		Transport: newSidecarTransport(sockPath, accountID, proxyURL, fallback, false),
	}, nil
}

func newSidecarTransport(sockPath, accountID, proxyURL string, fallback *codexTransport, freshConn bool) *sidecarTransport {
	dialer := &net.Dialer{Timeout: 3 * time.Second}
	unixTr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			c, err := dialer.DialContext(ctx, "unix", sockPath)
			if err != nil {
				return nil, &sidecarDialError{err: err}
			}
			return c, nil
		},
		IdleConnTimeout: 60 * time.Second,
		MaxIdleConns:    64,
		Proxy:           nil,
	}
	return &sidecarTransport{
		sockPath:   sockPath,
		accountID:  accountID,
		instanceID: uuid.NewString(),
		proxyURL:   strings.TrimSpace(proxyURL),
		freshConn:  freshConn,
		unixClient: &http.Client{
			Transport: unixTr,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		fallback:   fallback,
	}
}

func (t *sidecarTransport) CloseIdleConnections() {
	if t.unixClient != nil {
		t.unixClient.CloseIdleConnections()
	}
	if t.fallback != nil {
		t.fallback.CloseIdleConnections()
	}
}

func (t *sidecarTransport) cloneDisableKeepAlives() *sidecarTransport {
	return newSidecarTransport(
		t.sockPath,
		t.accountID,
		t.proxyURL,
		t.fallback.cloneDisableKeepAlives(),
		true,
	)
}

func (t *sidecarTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return t.fallback.RoundTrip(req)
	}
	// Keep SIWC (api.openai.com and tagged OAuth/Refresh/JWKS) on the standard Go HTTP/2 transport.
	if useStandardTransport(req.Context()) || isStandardOpenAIAPIHost(req.URL.Hostname()) {
		return t.fallback.RoundTrip(req)
	}
	if !strings.EqualFold(req.URL.Scheme, "http") && !strings.EqualFold(req.URL.Scheme, "https") {
		return t.fallback.RoundTrip(req)
	}

	// Preserve body replayability for pre-send fallback-utls if the sidecar socket cannot be dialed.
	var bodyBytes []byte
	var hasBody bool
	if req.Body != nil && req.Body != http.NoBody {
		b, err := io.ReadAll(req.Body)
		_ = req.Body.Close()
		if err != nil {
			return nil, err
		}
		bodyBytes = b
		hasBody = true
	}

	var sidecarBody io.Reader
	if hasBody {
		sidecarBody = bytes.NewReader(bodyBytes)
	}
	proxyReq, err := http.NewRequestWithContext(req.Context(), http.MethodPost, "http://codex-transportd/v1/http", sidecarBody)
	if err != nil {
		return nil, err
	}
	for k, vals := range req.Header {
		if strings.HasPrefix(strings.ToLower(k), "x-apiary-transport-") {
			continue
		}
		for _, v := range vals {
			proxyReq.Header.Add(k, v)
		}
	}
	proxyReq.Header.Set(hdrTransportMethod, req.Method)
	proxyReq.Header.Set(hdrTransportTarget, req.URL.String())
	if t.proxyURL != "" {
		proxyReq.Header.Set(hdrTransportProxy, t.proxyURL)
	}
	if t.accountID != "" {
		// Scope the Rust client pool & cookie jar by hive ID, transport generation
		// (fresh UUID per worker build/restart), and upstream chatgpt-account-id so
		// replacing the subscription inside a hive never inherits old cookies.
		scope := t.accountID + "#" + t.instanceID
		if cgAcct := strings.TrimSpace(req.Header.Get("chatgpt-account-id")); cgAcct != "" {
			scope += ":" + cgAcct
		}
		proxyReq.Header.Set(hdrTransportAccount, scope)
	}
	if t.freshConn {
		proxyReq.Header.Set(hdrTransportFreshConn, "1")
	}
	if compress := strings.TrimSpace(req.Header.Get(hdrTransportCompress)); compress != "" {
		proxyReq.Header.Set(hdrTransportCompress, compress)
	}
	if hasBody {
		proxyReq.ContentLength = int64(len(bodyBytes))
	}

	resp, err := t.unixClient.Do(proxyReq)
	if err != nil {
		var dialErr *sidecarDialError
		if errors.As(err, &dialErr) && req.Context().Err() == nil {
			// Sidecar socket was unreachable before anything left the host: safely fallback-utls.
			logSidecarFallback(t.accountID, dialErr)
			fbReq := req.Clone(req.Context())
			fbReq.Header.Del(hdrTransportCompress)
			if hasBody {
				if strings.EqualFold(strings.TrimSpace(req.Header.Get(hdrTransportCompress)), "zstd") {
					applyCodexZstdBody(fbReq, bodyBytes)
				} else {
					fbReq.Body = io.NopCloser(bytes.NewReader(bodyBytes))
					fbReq.ContentLength = int64(len(bodyBytes))
					fbReq.GetBody = func() (io.ReadCloser, error) {
						return io.NopCloser(bytes.NewReader(bodyBytes)), nil
					}
				}
			}
			return t.fallback.RoundTrip(fbReq)
		}
		return nil, err
	}

	if errCode := strings.TrimSpace(resp.Header.Get(hdrTransportError)); errCode != "" {
		rawErr, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		msg := strings.TrimSpace(string(rawErr))
		var parsed struct {
			Error string `json:"error"`
		}
		if json.Unmarshal(rawErr, &parsed) == nil && strings.TrimSpace(parsed.Error) != "" {
			msg = strings.TrimSpace(parsed.Error)
		}
		var innerErr error = fmt.Errorf("codex sidecar %s: %s", errCode, msg)
		if errCode == "tls_cert_error" {
			innerErr = &tls.CertificateVerificationError{Err: innerErr}
		}
		return nil, &url.Error{
			Op:  req.Method,
			URL: req.URL.String(),
			Err: innerErr,
		}
	}
	resp.Request = req
	return resp, nil
}

// dialWebSocket dials upstream WSS via the Rust sidecar's GET /v1/ws Unix socket bridge
// (zero compression on localhost; real openai-oss-forks/tokio-tungstenite + rustls +
// permessage-deflate + official 20 lowercase header order on the wire).
// If dialing the local Unix socket fails before anything is sent upstream, it falls back
// automatically to the Go rustls uTLS WebSocket dialer (`fallback-utls`).
func (t *sidecarTransport) dialWebSocket(ctx context.Context, targetWSURL string, header http.Header) (*websocket.Conn, *http.Response, error) {
	netDialer := &net.Dialer{Timeout: 3 * time.Second}
	sidecarDialer := websocket.Dialer{
		NetDialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
			c, err := netDialer.DialContext(dctx, "unix", t.sockPath)
			if err != nil {
				return nil, &sidecarDialError{err: err}
			}
			return c, nil
		},
		HandshakeTimeout:  30 * time.Second,
		EnableCompression: false,
	}

	wsHeader := make(http.Header, len(header)+3)
	for k, vals := range header {
		if strings.HasPrefix(strings.ToLower(k), "x-apiary-transport-") {
			continue
		}
		for _, v := range vals {
			wsHeader.Add(k, v)
		}
	}
	wsHeader.Set(hdrTransportTarget, targetWSURL)
	if t.proxyURL != "" {
		wsHeader.Set(hdrTransportProxy, t.proxyURL)
	}
	if t.accountID != "" {
		wsHeader.Set(hdrTransportAccount, t.accountID)
	}

	conn, handshake, err := sidecarDialer.DialContext(ctx, "ws://codex-transportd/v1/ws", wsHeader)
	if err != nil {
		var dialErr *sidecarDialError
		if errors.As(err, &dialErr) && ctx.Err() == nil {
			logSidecarFallback(t.accountID, dialErr)
			fallbackDialer := websocket.Dialer{
				NetDialContext:    t.fallback.dialer.dialRaw,
				NetDialTLSContext: t.fallback.dialer.dialWSTLS,
				HandshakeTimeout:  30 * time.Second,
				EnableCompression: true,
			}
			return fallbackDialer.DialContext(ctx, targetWSURL, header)
		}
		return nil, handshake, err
	}
	return conn, handshake, nil
}

// prepareCodexHTTPBody delegates zstd level-3 compression to the Rust sidecar (libzstd) when
// active, and falls back to Go zstd compression otherwise. If the sidecar is unreachable before
// send, sidecarTransport.RoundTrip compresses via applyCodexZstdBody during fallback-utls.
func prepareCodexHTTPBody(req *http.Request, body []byte, client *http.Client) {
	if client != nil {
		if _, ok := client.Transport.(*sidecarTransport); ok && len(body) > 0 && isCodexChatGPTResponsesURL(req) {
			if enc := req.Header.Get("Content-Encoding"); enc == "" || strings.EqualFold(enc, "identity") {
				req.Header.Set(hdrTransportCompress, "zstd")
				return
			}
		}
	}
	applyCodexZstdBody(req, body)
}
