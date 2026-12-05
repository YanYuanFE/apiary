package netstack

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"sync"
	"time"

	"github.com/containers/gvisor-tap-vsock/pkg/services/dhcp"
	"github.com/containers/gvisor-tap-vsock/pkg/tap"
	"github.com/containers/gvisor-tap-vsock/pkg/types"
	mdns "github.com/miekg/dns"
	"gvisor.dev/gvisor/pkg/tcpip"
	"gvisor.dev/gvisor/pkg/tcpip/adapters/gonet"
	"gvisor.dev/gvisor/pkg/tcpip/network/arp"
	"gvisor.dev/gvisor/pkg/tcpip/network/ipv4"
	"gvisor.dev/gvisor/pkg/tcpip/stack"
	"gvisor.dev/gvisor/pkg/tcpip/transport/tcp"
	"gvisor.dev/gvisor/pkg/tcpip/transport/udp"
	"gvisor.dev/gvisor/pkg/waiter"
)

const (
	gatedTCPMaxInFlight    = 128
	gatedTCPConnectTimeout = 15 * time.Second
	gatedDNSUpstream       = "1.1.1.1:53"
)

// GatedVirtualNetwork wraps a gVisor user-space TCP/IP stack whose outbound TCP and DNS
// traffic is strictly enforced through EgressGate (Fail-Closed, proxy-only, zero host leak).
// Non-gateway UDP (including QUIC/HTTP3) and ICMP are unconditionally dropped.
type GatedVirtualNetwork struct {
	stack         *stack.Stack
	networkSwitch *tap.Switch
	gate          *EgressGate
	dnsUDPServer  *mdns.Server
	dnsTCPServer  *mdns.Server
	closeOnce     sync.Once
}

func NewGatedVirtualNetwork(cfg *types.Configuration, gate *EgressGate) (*GatedVirtualNetwork, error) {
	if cfg == nil || gate == nil {
		return nil, errors.New("configuration and egress gate are required")
	}

	ipPool, err := tap.NewIPPool(cfg.Subnet)
	if err != nil {
		return nil, fmt.Errorf("parse subnet CIDR: %w", err)
	}
	if err := ipPool.Reserve(cfg.GatewayIP, cfg.GatewayMacAddress); err != nil {
		return nil, fmt.Errorf("reserve gateway IP: %w", err)
	}
	for ip, mac := range cfg.DHCPStaticLeases {
		if err := ipPool.Reserve(ip, mac); err != nil {
			return nil, fmt.Errorf("reserve static lease %s: %w", ip, err)
		}
	}

	mtu := cfg.MTU
	if mtu <= 0 || mtu > math.MaxInt32 {
		mtu = DefaultMTU
	}
	tapEndpoint, err := tap.NewLinkEndpoint(cfg.Debug, uint32(mtu), cfg.GatewayMacAddress, cfg.GatewayIP, cfg.GatewayVirtualIPs)
	if err != nil {
		return nil, fmt.Errorf("create tap endpoint: %w", err)
	}
	networkSwitch := tap.NewSwitch(cfg.Debug)
	tapEndpoint.Connect(networkSwitch)
	networkSwitch.Connect(tapEndpoint)

	s := stack.New(stack.Options{
		NetworkProtocols: []stack.NetworkProtocolFactory{
			ipv4.NewProtocol,
			arp.NewProtocol,
		},
		TransportProtocols: []stack.TransportProtocolFactory{
			tcp.NewProtocol,
			udp.NewProtocol,
		},
	})

	if err := s.CreateNIC(1, tapEndpoint); err != nil {
		s.Close()
		return nil, errors.New(err.String())
	}
	gwIP := net.ParseIP(cfg.GatewayIP).To4()
	if gwIP == nil {
		s.Close()
		return nil, fmt.Errorf("invalid IPv4 gateway IP %q", cfg.GatewayIP)
	}
	if err := s.AddProtocolAddress(1, tcpip.ProtocolAddress{
		Protocol:          ipv4.ProtocolNumber,
		AddressWithPrefix: tcpip.AddrFrom4Slice(gwIP).WithPrefix(),
	}, stack.AddressProperties{}); err != nil {
		s.Close()
		return nil, errors.New(err.String())
	}
	s.SetSpoofing(1, true)
	s.SetPromiscuousMode(1, true)

	_, parsedSubnet, err := net.ParseCIDR(cfg.Subnet)
	if err != nil {
		s.Close()
		return nil, fmt.Errorf("parse subnet: %w", err)
	}
	subnet, err := tcpip.NewSubnet(tcpip.AddrFromSlice(parsedSubnet.IP), tcpip.MaskFromBytes(parsedSubnet.Mask))
	if err != nil {
		s.Close()
		return nil, fmt.Errorf("build gvisor subnet: %w", err)
	}
	s.SetRouteTable([]tcpip.Route{
		{
			Destination: subnet,
			Gateway:     tcpip.Address{},
			NIC:         1,
		},
	})

	// 1. Outbound TCP forwarder: EVERY TCP connection MUST dial through EgressGate.
	tcpFwd := tcp.NewForwarder(s, 0, gatedTCPMaxInFlight, func(r *tcp.ForwarderRequest) {
		dstAddr := net.JoinHostPort(r.ID().LocalAddress.String(), fmt.Sprint(r.ID().LocalPort))
		dialCtx, cancel := context.WithTimeout(context.Background(), gatedTCPConnectTimeout)
		outbound, err := gate.DialContext(dialCtx, "tcp4", dstAddr)
		cancel()
		if err != nil {
			r.Complete(true) // TCP RST immediately (Fail-Closed or blocked destination)
			return
		}

		var wq waiter.Queue
		ep, tcpErr := r.CreateEndpoint(&wq)
		r.Complete(false)
		if tcpErr != nil {
			_ = outbound.Close()
			return
		}
		guestConn := gonet.NewTCPConn(&wq, ep)
		go bridgeTCP(guestConn, outbound)
	})
	s.SetTransportProtocolHandler(tcp.ProtocolNumber, tcpFwd.HandlePacket)

	// 2. Catch-all UDP forwarder: DROP all non-gateway UDP (blocks QUIC/HTTP3 & external DNS bypass).
	// Gateway DNS (gwIP:53) and DHCP (port 67) are explicitly bound below and bypass this catch-all.
	udpDropFwd := udp.NewForwarder(s, func(r *udp.ForwarderRequest) bool {
		// Intentionally drop without creating an endpoint.
		return true
	})
	s.SetTransportProtocolHandler(udp.ProtocolNumber, udpDropFwd.HandlePacket)

	// 3. Local DHCP server on the virtual LAN.
	dhcpSrv, err := dhcp.New(cfg, s, ipPool)
	if err != nil {
		s.Close()
		return nil, fmt.Errorf("init dhcp server: %w", err)
	}
	go func() {
		_ = dhcpSrv.Serve()
	}()

	// 4. Gated DNS server on GatewayIP:53 (UDP + TCP), forwarding exclusively via TCP through EgressGate.
	dnsUDPConn, err := gonet.DialUDP(s, &tcpip.FullAddress{
		NIC:  1,
		Addr: tcpip.AddrFrom4Slice(gwIP),
		Port: 53,
	}, nil, ipv4.ProtocolNumber)
	if err != nil {
		s.Close()
		return nil, fmt.Errorf("bind gated dns udp: %w", err)
	}
	dnsTCPLn, err := gonet.ListenTCP(s, tcpip.FullAddress{
		NIC:  1,
		Addr: tcpip.AddrFrom4Slice(gwIP),
		Port: 53,
	}, ipv4.ProtocolNumber)
	if err != nil {
		_ = dnsUDPConn.Close()
		s.Close()
		return nil, fmt.Errorf("bind gated dns tcp: %w", err)
	}

	dnsHandler := mdns.HandlerFunc(func(w mdns.ResponseWriter, r *mdns.Msg) {
		resp := handleGatedDNS(r, gate)
		_ = w.WriteMsg(resp)
	})
	dnsUDPSrv := &mdns.Server{PacketConn: dnsUDPConn, Handler: dnsHandler}
	dnsTCPSrv := &mdns.Server{Listener: dnsTCPLn, Handler: dnsHandler}
	go func() { _ = dnsUDPSrv.ActivateAndServe() }()
	go func() { _ = dnsTCPSrv.ActivateAndServe() }()

	return &GatedVirtualNetwork{
		stack:         s,
		networkSwitch: networkSwitch,
		gate:          gate,
		dnsUDPServer:  dnsUDPSrv,
		dnsTCPServer:  dnsTCPSrv,
	}, nil
}

func (n *GatedVirtualNetwork) AcceptQemu(ctx context.Context, conn net.Conn) error {
	return n.networkSwitch.Accept(ctx, conn, types.QemuProtocol)
}

func (n *GatedVirtualNetwork) BytesSent() uint64 {
	if n.networkSwitch == nil {
		return 0
	}
	return n.networkSwitch.Sent
}

func (n *GatedVirtualNetwork) BytesReceived() uint64 {
	if n.networkSwitch == nil {
		return 0
	}
	return n.networkSwitch.Received
}

func (n *GatedVirtualNetwork) Close() error {
	n.closeOnce.Do(func() {
		if n.dnsUDPServer != nil {
			_ = n.dnsUDPServer.Shutdown()
		}
		if n.dnsTCPServer != nil {
			_ = n.dnsTCPServer.Shutdown()
		}
		if n.stack != nil {
			n.stack.Close()
		}
	})
	return nil
}

func bridgeTCP(a, b net.Conn) {
	const idleTimeout = 10 * time.Minute
	copyWithIdle := func(dst, src net.Conn) {
		buf := make([]byte, 32<<10)
		for {
			_ = src.SetReadDeadline(time.Now().Add(idleTimeout))
			n, err := src.Read(buf)
			if n > 0 {
				_ = dst.SetWriteDeadline(time.Now().Add(2 * time.Minute))
				if _, werr := dst.Write(buf[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		copyWithIdle(b, a)
		if cw, ok := b.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	}()
	go func() {
		defer wg.Done()
		copyWithIdle(a, b)
		if cw, ok := a.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		}
	}()
	wg.Wait()
	_ = a.Close()
	_ = b.Close()
}

// handleGatedDNS resolves DNS queries over RFC 8484 DoH strictly through EgressGate
// (with proxied TCP-53 fallback) so zero host DNS leaks occur.
// IPv6 (AAAA) queries return empty NOERROR to enforce IPv4-only egress.
func handleGatedDNS(req *mdns.Msg, gate *EgressGate) *mdns.Msg {
	reply := new(mdns.Msg)
	reply.SetReply(req)
	reply.RecursionAvailable = true

	if len(req.Question) == 0 {
		reply.Rcode = mdns.RcodeFormatError
		return reply
	}
	if len(req.Question) > 1 || req.Question[0].Qtype == mdns.TypeANY {
		reply.Rcode = mdns.RcodeRefused
		return reply
	}
	if req.Question[0].Qtype == mdns.TypeAAAA {
		return reply
	}

	dialCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	// Primary: encrypted RFC 8484 DoH over the bound proxy.
	if dohResp, err := gate.ExchangeDNS(dialCtx, req); err == nil && dohResp != nil {
		dohResp.Id = req.Id
		return dohResp
	}

	// Fallback: TCP DNS strictly through EgressGate (never direct).
	conn, err := gate.DialContext(dialCtx, "tcp4", gatedDNSUpstream)
	if err != nil {
		reply.Rcode = mdns.RcodeServerFailure
		return reply
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(8 * time.Second))
	dnsConn := &mdns.Conn{Conn: conn}
	if err := dnsConn.WriteMsg(req); err != nil {
		reply.Rcode = mdns.RcodeServerFailure
		return reply
	}
	upResp, err := dnsConn.ReadMsg()
	if err != nil || upResp == nil {
		reply.Rcode = mdns.RcodeServerFailure
		return reply
	}
	upResp.Id = req.Id
	return upResp
}
