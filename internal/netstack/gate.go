package netstack

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/miekg/dns"
)

var (
	ErrGateClosed      = errors.New("egress gate is closed (fail-closed)")
	ErrDisallowedProto = errors.New("disallowed network protocol (IPv4 TCP only)")
	ErrDisallowedDest  = errors.New("disallowed destination address (private/loopback/metadata/ipv6 blocked)")
)

// EgressGate enforces Fail-Closed IPv4-TCP + DoH routing through one dedicated proxy URL
// (supporting both HTTP CONNECT and SOCKS5 RFC 1928/1929).
type EgressGate struct {
	mu          sync.Mutex
	open        bool
	closeReason string
	proxyURL    *url.URL
	dohURL      string
	httpClient  *http.Client
	activeConns map[net.Conn]struct{}
}

const DirectProxySentinel = "direct://"

// NewEgressGate creates a gate that starts CLOSED (fail-closed) until explicitly opened.
// Passing DirectProxySentinel ("direct://") enables direct IPv4-TCP/DoH egress for providers
// that do not mandate a proxy while still enforcing ValidateTarget and gate open/close semantics.
func NewEgressGate(rawProxyURL, dohURL string) (*EgressGate, error) {
	trimmed := strings.TrimSpace(rawProxyURL)
	if trimmed == "" {
		return nil, errors.New("proxyURL is required")
	}
	if dohURL == "" {
		dohURL = "https://cloudflare-dns.com/dns-query"
	}
	if strings.EqualFold(trimmed, DirectProxySentinel) {
		return &EgressGate{
			open:        false,
			closeReason: "initial fail-closed state",
			proxyURL:    nil,
			dohURL:      dohURL,
			httpClient: &http.Client{
				Timeout: 10 * time.Second,
				Transport: &http.Transport{
					DisableKeepAlives:   true,
					TLSHandshakeTimeout: 8 * time.Second,
				},
			},
			activeConns: make(map[net.Conn]struct{}),
		}, nil
	}
	pu, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("parse proxyURL: %w", err)
	}
	scheme := strings.ToLower(pu.Scheme)
	if scheme != "http" && scheme != "https" && scheme != "socks5" && scheme != "socks5h" {
		return nil, fmt.Errorf("unsupported proxy scheme %q", pu.Scheme)
	}
	if dohURL == "" {
		dohURL = "https://cloudflare-dns.com/dns-query"
	}
	return &EgressGate{
		open:        false,
		closeReason: "initial fail-closed state",
		proxyURL:    pu,
		dohURL:      dohURL,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				Proxy:               http.ProxyURL(pu),
				DisableKeepAlives:   true,
				TLSHandshakeTimeout: 8 * time.Second,
			},
		},
		activeConns: make(map[net.Conn]struct{}),
	}, nil
}

func (g *EgressGate) Open() {
	g.mu.Lock()
	g.open = true
	g.closeReason = ""
	g.mu.Unlock()
}

func (g *EgressGate) Close(reason string) {
	g.mu.Lock()
	g.open = false
	g.closeReason = reason
	conns := make([]net.Conn, 0, len(g.activeConns))
	for c := range g.activeConns {
		conns = append(conns, c)
	}
	g.activeConns = make(map[net.Conn]struct{})
	g.mu.Unlock()

	for _, c := range conns {
		_ = c.Close()
	}
}

func (g *EgressGate) IsOpen() (bool, string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.open, g.closeReason
}

// ValidateTarget enforces strict public unicast IPv4 destinations (rejecting IPv6, loopback,
// RFC1918 private LAN, link-local/metadata, CGNAT, benchmarking/fake-ip, and reserved ranges).
func ValidateTarget(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" || port == "" {
		return ErrDisallowedDest
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		low := strings.ToLower(strings.TrimSuffix(host, "."))
		if low == "localhost" || strings.HasSuffix(low, ".local") || strings.HasSuffix(low, ".internal") || strings.HasSuffix(low, ".localhost") {
			return ErrDisallowedDest
		}
		return nil
	}
	ip = ip.Unmap()
	if !ip.Is4() || !ip.IsGlobalUnicast() {
		return ErrDisallowedDest
	}
	if ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsMulticast() {
		return ErrDisallowedDest
	}
	for _, pfx := range blockedIPv4Prefixes {
		if pfx.Contains(ip) {
			return ErrDisallowedDest
		}
	}
	return nil
}

var blockedIPv4Prefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("240.0.0.0/4"),
}

// DialContext dials addr exclusively over IPv4 TCP through the bound HTTP CONNECT or SOCKS5 proxy.
func (g *EgressGate) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	if network != "tcp" && network != "tcp4" {
		return nil, ErrDisallowedProto
	}
	if err := ValidateTarget(addr); err != nil {
		return nil, err
	}
	g.mu.Lock()
	if !g.open {
		reason := g.closeReason
		g.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrGateClosed, reason)
	}
	pu := g.proxyURL
	g.mu.Unlock()

	var conn net.Conn
	var err error
	if pu == nil {
		conn, err = (&net.Dialer{Timeout: 15 * time.Second}).DialContext(ctx, "tcp4", addr)
	} else if strings.EqualFold(pu.Scheme, "socks5") || strings.EqualFold(pu.Scheme, "socks5h") {
		conn, err = dialSOCKS5(ctx, pu, addr)
	} else {
		conn, err = dialHTTPConnect(ctx, pu, addr)
	}
	if err != nil {
		return nil, err
	}

	tracked := &trackedConn{Conn: conn, gate: g}
	g.mu.Lock()
	if !g.open {
		g.mu.Unlock()
		_ = conn.Close()
		return nil, ErrGateClosed
	}
	g.activeConns[tracked] = struct{}{}
	g.mu.Unlock()
	return tracked, nil
}

// ExchangeDNS forwards a DNS query over RFC 8484 DoH strictly through the bound proxy.
func (g *EgressGate) ExchangeDNS(ctx context.Context, query *dns.Msg) (*dns.Msg, error) {
	g.mu.Lock()
	if !g.open {
		reason := g.closeReason
		g.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrGateClosed, reason)
	}
	dohURL := g.dohURL
	client := g.httpClient
	g.mu.Unlock()

	wire, err := query.Pack()
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, dohURL, bytes.NewReader(wire))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/dns-message")
	req.Header.Set("Accept", "application/dns-message")

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("doh HTTP %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	if err != nil {
		return nil, err
	}
	reply := new(dns.Msg)
	if err := reply.Unpack(raw); err != nil {
		return nil, err
	}
	return reply, nil
}

func dialHTTPConnect(ctx context.Context, proxyURL *url.URL, targetAddr string) (net.Conn, error) {
	d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	rawConn, err := d.DialContext(ctx, "tcp", proxyURL.Host)
	if err != nil {
		return nil, fmt.Errorf("dial proxy %s: %w", proxyURL.Host, err)
	}
	conn := rawConn
	if strings.EqualFold(proxyURL.Scheme, "https") {
		tlsConn := tls.Client(rawConn, &tls.Config{
			ServerName: proxyURL.Hostname(),
			MinVersion: tls.VersionTLS12,
		})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = rawConn.Close()
			return nil, fmt.Errorf("tls handshake with https proxy %s: %w", proxyURL.Host, err)
		}
		conn = tlsConn
	}

	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: targetAddr},
		Host:   targetAddr,
		Header: make(http.Header),
	}
	if proxyURL.User != nil {
		pass, _ := proxyURL.User.Password()
		cred := base64.StdEncoding.EncodeToString([]byte(proxyURL.User.Username() + ":" + pass))
		req.Header.Set("Proxy-Authorization", "Basic "+cred)
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	if err := req.Write(conn); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("write CONNECT: %w", err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("read CONNECT response: %w", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_ = conn.Close()
		return nil, fmt.Errorf("proxy CONNECT rejected: HTTP %d", resp.StatusCode)
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

// dialSOCKS5 implements RFC 1928 + RFC 1929 SOCKS5 TCP CONNECT.
func dialSOCKS5(ctx context.Context, proxyURL *url.URL, targetAddr string) (net.Conn, error) {
	host, portStr, err := net.SplitHostPort(targetAddr)
	if err != nil {
		return nil, err
	}
	portNum, err := strconv.Atoi(portStr)
	if err != nil || portNum <= 0 || portNum > 65535 {
		return nil, fmt.Errorf("invalid target port %q", portStr)
	}

	d := &net.Dialer{Timeout: 10 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", proxyURL.Host)
	if err != nil {
		return nil, fmt.Errorf("dial socks5 %s: %w", proxyURL.Host, err)
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}

	// 1. Greeting
	methods := []byte{0x00}
	if proxyURL.User != nil {
		methods = []byte{0x00, 0x02}
	}
	greet := append([]byte{0x05, byte(len(methods))}, methods...)
	if _, err := conn.Write(greet); err != nil {
		_ = conn.Close()
		return nil, err
	}
	var chosen [2]byte
	if _, err := io.ReadFull(conn, chosen[:]); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if chosen[0] != 0x05 || chosen[1] == 0xff {
		_ = conn.Close()
		return nil, errors.New("socks5 rejected auth methods")
	}

	// 2. Username/password subnegotiation (RFC 1929) if requested
	if chosen[1] == 0x02 {
		if proxyURL.User == nil {
			_ = conn.Close()
			return nil, errors.New("socks5 requires credentials")
		}
		user := proxyURL.User.Username()
		pass, _ := proxyURL.User.Password()
		if len(user) > 255 || len(pass) > 255 {
			_ = conn.Close()
			return nil, errors.New("socks5 credentials too long")
		}
		auth := make([]byte, 0, 3+len(user)+len(pass))
		auth = append(auth, 0x01, byte(len(user)))
		auth = append(auth, user...)
		auth = append(auth, byte(len(pass)))
		auth = append(auth, pass...)
		if _, err := conn.Write(auth); err != nil {
			_ = conn.Close()
			return nil, err
		}
		var authResp [2]byte
		if _, err := io.ReadFull(conn, authResp[:]); err != nil || authResp[1] != 0x00 {
			_ = conn.Close()
			return nil, errors.New("socks5 auth failed")
		}
	}

	// 3. CONNECT request (IPv4 or domain)
	req := []byte{0x05, 0x01, 0x00}
	if ip, err := netip.ParseAddr(host); err == nil && ip.Unmap().Is4() {
		a4 := ip.Unmap().As4()
		req = append(req, 0x01)
		req = append(req, a4[:]...)
	} else {
		if len(host) > 255 {
			_ = conn.Close()
			return nil, errors.New("socks5 domain too long")
		}
		req = append(req, 0x03, byte(len(host)))
		req = append(req, host...)
	}
	var portBuf [2]byte
	binary.BigEndian.PutUint16(portBuf[:], uint16(portNum))
	req = append(req, portBuf[:]...)
	if _, err := conn.Write(req); err != nil {
		_ = conn.Close()
		return nil, err
	}

	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if hdr[0] != 0x05 || hdr[1] != 0x00 {
		_ = conn.Close()
		return nil, fmt.Errorf("socks5 connect failed: rep=0x%02x", hdr[1])
	}
	var skipLen int
	switch hdr[3] {
	case 0x01:
		skipLen = 4 + 2
	case 0x03:
		var dlen [1]byte
		if _, err := io.ReadFull(conn, dlen[:]); err != nil {
			_ = conn.Close()
			return nil, err
		}
		skipLen = int(dlen[0]) + 2
	case 0x04:
		skipLen = 16 + 2
	default:
		_ = conn.Close()
		return nil, errors.New("socks5 unknown address type")
	}
	if _, err := io.CopyN(io.Discard, conn, int64(skipLen)); err != nil {
		_ = conn.Close()
		return nil, err
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

type trackedConn struct {
	net.Conn
	gate *EgressGate
	once sync.Once
}

func (c *trackedConn) CloseWrite() error {
	if cw, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return cw.CloseWrite()
	}
	return nil
}

func (c *trackedConn) Close() error {
	var err error
	c.once.Do(func() {
		c.gate.mu.Lock()
		delete(c.gate.activeConns, c)
		c.gate.mu.Unlock()
		err = c.Conn.Close()
	})
	return err
}
