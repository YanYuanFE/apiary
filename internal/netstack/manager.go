package netstack

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sync"

	"github.com/containers/gvisor-tap-vsock/pkg/types"
)

var validAccountIDRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

const (
	DefaultSubnet    = "192.168.64.0/24"
	DefaultGatewayIP = "192.168.64.1"
	DefaultGuestIP   = "192.168.64.2"
	DefaultMTU       = 1500
)

// HiveNetworkConfig describes the isolated virtual network for one Hive Pod.
type HiveNetworkConfig struct {
	AccountID  string `json:"account_id"`
	GuestMAC   string `json:"guest_mac"`
	GatewayMAC string `json:"gateway_mac"`
	ProxyURL   string `json:"proxy_url"`
	DoHURL     string `json:"doh_url,omitempty"`
}

// HiveNetwork owns one Hive Pod's GatedVirtualNetwork, EgressGate, and reconnectable frame Unix socket.
type HiveNetwork struct {
	AccountID  string
	FrameSock  string
	Gate       *EgressGate
	stack      *GatedVirtualNetwork
	listener   net.Listener
	cancel     context.CancelFunc
	done       chan struct{}
}

// HiveNetworkStatus is returned by Manager.List and netd HTTP RPC.
type HiveNetworkStatus struct {
	AccountID   string `json:"account_id"`
	FrameSock   string `json:"frame_sock"`
	GateOpen    bool   `json:"gate_open"`
	CloseReason string `json:"close_reason,omitempty"`
	BytesSent   uint64 `json:"bytes_sent"`
	BytesRecv   uint64 `json:"bytes_recv"`
}

// Manager coordinates per-hive isolated virtual networks inside apiary-netd.
type Manager struct {
	frameDir string
	mu       sync.Mutex
	hives    map[string]*HiveNetwork
}

func NewManager(frameDir string) (*Manager, error) {
	if frameDir == "" {
		return nil, errors.New("frameDir is required")
	}
	if err := os.MkdirAll(frameDir, 0o700); err != nil {
		return nil, fmt.Errorf("mkdir frameDir: %w", err)
	}
	return &Manager{
		frameDir: frameDir,
		hives:    make(map[string]*HiveNetwork),
	}, nil
}

// Create provisions a new isolated VirtualNetwork + Fail-Closed EgressGate + Unix frame socket.
func (m *Manager) Create(cfg HiveNetworkConfig) (*HiveNetworkStatus, error) {
	if !validAccountIDRe.MatchString(cfg.AccountID) {
		return nil, fmt.Errorf("invalid account_id %q", cfg.AccountID)
	}
	if cfg.GuestMAC == "" || cfg.GatewayMAC == "" {
		return nil, errors.New("guest_mac and gateway_mac are required")
	}
	gate, err := NewEgressGate(cfg.ProxyURL, cfg.DoHURL)
	if err != nil {
		return nil, err
	}

	// Shut down any existing network for the same account BEFORE creating the new socket
	// so old.shutdown() never deletes the newly bound Unix socket file.
	m.mu.Lock()
	old := m.hives[cfg.AccountID]
	delete(m.hives, cfg.AccountID)
	m.mu.Unlock()
	if old != nil {
		old.shutdown()
	}

	vnCfg := &types.Configuration{
		MTU:               DefaultMTU,
		Subnet:            DefaultSubnet,
		GatewayIP:         DefaultGatewayIP,
		GatewayMacAddress: cfg.GatewayMAC,
		DHCPStaticLeases:  map[string]string{DefaultGuestIP: cfg.GuestMAC},
		NAT:               map[string]string{},
		Forwards:          map[string]string{},
		Ec2MetadataAccess: false,
	}
	stack, err := NewGatedVirtualNetwork(vnCfg, gate)
	if err != nil {
		return nil, fmt.Errorf("init gated virtualnetwork: %w", err)
	}

	accountFrameDir := filepath.Join(m.frameDir, cfg.AccountID)
	if err := os.MkdirAll(accountFrameDir, 0o770); err != nil {
		_ = stack.Close()
		return nil, fmt.Errorf("mkdir account frame dir: %w", err)
	}
	sockPath := filepath.Join(accountFrameDir, "frame.sock")
	_ = os.Remove(sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		_ = stack.Close()
		return nil, fmt.Errorf("listen frame socket %s: %w", sockPath, err)
	}
	_ = os.Chmod(sockPath, 0o660)

	ctx, cancel := context.WithCancel(context.Background())
	hn := &HiveNetwork{
		AccountID: cfg.AccountID,
		FrameSock: sockPath,
		Gate:      gate,
		stack:     stack,
		listener:  ln,
		cancel:    cancel,
		done:      make(chan struct{}),
	}

	m.mu.Lock()
	m.hives[cfg.AccountID] = hn
	m.mu.Unlock()

	go hn.serveFrames(ctx)
	return hn.status(), nil
}

// serveFrames accepts reconnecting container TAP frame streams on the Unix socket.
func (hn *HiveNetwork) serveFrames(ctx context.Context) {
	defer close(hn.done)
	for {
		conn, err := hn.listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("netstack[%s] accept error: %v", hn.AccountID, err)
			return
		}
		// One active TAP bridge per Hive Pod; AcceptQemu returns when the container restarts/reconnects.
		if err := hn.stack.AcceptQemu(ctx, conn); err != nil && ctx.Err() == nil {
			log.Printf("netstack[%s] frame stream ended (awaiting reconnect): %v", hn.AccountID, err)
		}
		_ = conn.Close()
	}
}

func (hn *HiveNetwork) shutdown() {
	hn.Gate.Close("hive network destroyed")
	hn.cancel()
	_ = hn.listener.Close()
	_ = hn.stack.Close()
	<-hn.done
	_ = os.Remove(hn.FrameSock)
}

func (hn *HiveNetwork) status() *HiveNetworkStatus {
	open, reason := hn.Gate.IsOpen()
	return &HiveNetworkStatus{
		AccountID:   hn.AccountID,
		FrameSock:   hn.FrameSock,
		GateOpen:    open,
		CloseReason: reason,
		BytesSent:   hn.stack.BytesSent(),
		BytesRecv:   hn.stack.BytesReceived(),
	}
}

func (m *Manager) OpenGate(accountID string) error {
	m.mu.Lock()
	hn := m.hives[accountID]
	m.mu.Unlock()
	if hn == nil {
		return fmt.Errorf("hive network %q not found", accountID)
	}
	hn.Gate.Open()
	return nil
}

func (m *Manager) CloseGate(accountID, reason string) error {
	m.mu.Lock()
	hn := m.hives[accountID]
	m.mu.Unlock()
	if hn == nil {
		return fmt.Errorf("hive network %q not found", accountID)
	}
	hn.Gate.Close(reason)
	return nil
}

func (m *Manager) Destroy(accountID string) {
	m.mu.Lock()
	hn := m.hives[accountID]
	delete(m.hives, accountID)
	m.mu.Unlock()
	if hn != nil {
		hn.shutdown()
	}
}

func (m *Manager) List() []HiveNetworkStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]HiveNetworkStatus, 0, len(m.hives))
	for _, hn := range m.hives {
		out = append(out, *hn.status())
	}
	return out
}

func (m *Manager) CloseAll() {
	m.mu.Lock()
	all := make([]*HiveNetwork, 0, len(m.hives))
	for id, hn := range m.hives {
		all = append(all, hn)
		delete(m.hives, id)
	}
	m.mu.Unlock()
	for _, hn := range all {
		hn.shutdown()
	}
}
