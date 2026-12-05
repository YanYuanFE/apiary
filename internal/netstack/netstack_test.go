package netstack

import (
	"bufio"
	"context"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	mdns "github.com/miekg/dns"
)

func TestEgressGateFailClosedAndDestinationFilter(t *testing.T) {
	// Start a minimal mock HTTP CONNECT proxy that accepts CONNECT and echoes back.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				r := bufio.NewReader(conn)
				line, err := r.ReadString('\n')
				if err != nil || !strings.HasPrefix(line, "CONNECT ") {
					return
				}
				for {
					h, err := r.ReadString('\n')
					if err != nil || strings.TrimSpace(h) == "" {
						break
					}
				}
				_, _ = conn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
				buf := make([]byte, 32)
				_, _ = conn.Read(buf)
			}(c)
		}
	}()

	gate, err := NewEgressGate("http://"+ln.Addr().String(), "")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Starts closed (fail-closed).
	if _, err := gate.DialContext(context.Background(), "tcp4", "1.1.1.1:443"); err == nil {
		t.Fatal("expected initial closed gate to reject dial")
	}

	gate.Open()

	// 2. Rejects UDP, private LAN, loopback, metadata, and IPv6.
	for _, tc := range []struct {
		net  string
		addr string
	}{
		{"udp", "1.1.1.1:53"},
		{"tcp", "127.0.0.1:8080"},
		{"tcp", "10.0.0.1:443"},
		{"tcp", "192.168.1.1:443"},
		{"tcp", "169.254.169.254:80"},
		{"tcp", "0.0.0.0:80"},
		{"tcp", "100.64.0.1:443"},
		{"tcp", "198.18.0.1:443"},
		{"tcp", "240.0.0.1:443"},
		{"tcp", "[2606:4700:4700::1111]:443"},
		{"tcp", "localhost:80"},
	} {
		if _, err := gate.DialContext(context.Background(), tc.net, tc.addr); err == nil {
			t.Fatalf("expected %s %s to be blocked", tc.net, tc.addr)
		}
	}

	// 3. Allows public IPv4 TCP via proxy, then severs active conn on Close().
	conn, err := gate.DialContext(context.Background(), "tcp4", "1.1.1.1:443")
	if err != nil {
		t.Fatalf("expected public IPv4 dial to succeed via proxy: %v", err)
	}
	gate.Close("mihomo shard down")

	_ = conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	buf := make([]byte, 8)
	if _, err := conn.Read(buf); err == nil {
		t.Fatal("expected active connection to be severed after gate.Close")
	}
}

func TestManagerLifecycleAndFrameSocket(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "ap-ns-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.CloseAll()

	st, err := mgr.Create(HiveNetworkConfig{
		AccountID:  "hive-01",
		GuestMAC:   "02:11:22:33:44:55",
		GatewayMAC: "02:11:22:33:44:01",
		ProxyURL:   "http://127.0.0.1:18001",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if st.GateOpen {
		t.Fatal("new hive network gate must start closed")
	}
	if _, err := os.Stat(st.FrameSock); err != nil {
		t.Fatalf("frame socket not created: %v", err)
	}

	if err := mgr.OpenGate("hive-01"); err != nil {
		t.Fatalf("OpenGate: %v", err)
	}
	if err := mgr.CloseGate("hive-01", "probe failed"); err != nil {
		t.Fatalf("CloseGate: %v", err)
	}

	mgr.Destroy("hive-01")
	if _, err := os.Stat(st.FrameSock); !os.IsNotExist(err) {
		t.Fatalf("expected frame socket to be removed on destroy")
	}
}

func TestManagerRejectsTraversalAndPreservesReplacedSocket(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "ap-ns-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	mgr, err := NewManager(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.CloseAll()

	if _, err := mgr.Create(HiveNetworkConfig{
		AccountID:  "../escape",
		GuestMAC:   "02:11:22:33:44:55",
		GatewayMAC: "02:11:22:33:44:01",
		ProxyURL:   "http://127.0.0.1:18001",
	}); err == nil {
		t.Fatal("expected traversal AccountID to be rejected")
	}

	cfg := HiveNetworkConfig{
		AccountID:  "hive-replace",
		GuestMAC:   "02:11:22:33:44:55",
		GatewayMAC: "02:11:22:33:44:01",
		ProxyURL:   "http://127.0.0.1:18001",
	}
	st1, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("first Create: %v", err)
	}
	st2, err := mgr.Create(cfg)
	if err != nil {
		t.Fatalf("second Create (replace): %v", err)
	}
	if _, err := os.Stat(st2.FrameSock); err != nil {
		t.Fatalf("replaced frame socket missing (%s vs %s): %v", st1.FrameSock, st2.FrameSock, err)
	}
}

func TestEgressGateSOCKS5Connect(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, 256)
		// 1. Greeting
		n, err := c.Read(buf)
		if err != nil || n < 3 || buf[0] != 0x05 {
			return
		}
		// Reply: no-auth (0x00)
		_, _ = c.Write([]byte{0x05, 0x00})
		// 2. CONNECT request
		n, err = c.Read(buf)
		if err != nil || n < 7 || buf[0] != 0x05 || buf[1] != 0x01 {
			return
		}
		// Reply: succeeded, IPv4 0.0.0.0:0
		_, _ = c.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		_, _ = c.Read(buf)
	}()

	gate, err := NewEgressGate("socks5://"+ln.Addr().String(), "")
	if err != nil {
		t.Fatal(err)
	}
	gate.Open()
	conn, err := gate.DialContext(context.Background(), "tcp4", "1.1.1.1:443")
	if err != nil {
		t.Fatalf("SOCKS5 dial failed: %v", err)
	}
	_ = conn.Close()
}

func TestGatedDNSFailClosedAndAAAASuppression(t *testing.T) {
	gate, err := NewEgressGate("http://127.0.0.1:19999", "")
	if err != nil {
		t.Fatal(err)
	}

	// 1. A query when gate is closed -> SERVFAIL (zero host DNS leak).
	reqA := new(mdns.Msg)
	reqA.SetQuestion("api.anthropic.com.", mdns.TypeA)
	respA := handleGatedDNS(reqA, gate)
	if respA.Rcode != mdns.RcodeServerFailure {
		t.Fatalf("expected SERVFAIL when gate closed, got rcode=%d", respA.Rcode)
	}

	// 2. AAAA query -> empty NOERROR (IPv4-only enforcement).
	reqAAAA := new(mdns.Msg)
	reqAAAA.SetQuestion("api.anthropic.com.", mdns.TypeAAAA)
	respAAAA := handleGatedDNS(reqAAAA, gate)
	if respAAAA.Rcode != mdns.RcodeSuccess || len(respAAAA.Answer) != 0 {
		t.Fatalf("expected empty NOERROR for AAAA, got rcode=%d answers=%d", respAAAA.Rcode, len(respAAAA.Answer))
	}
}
