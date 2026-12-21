package egress

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/crypto"
	"github.com/apiary-dev/apiary/internal/store"
)

// Manager coordinates decrypted egress proxy specs, Mihomo shard YAML rendering/supervision,
// and periodic + on-demand exit IP/DoH probing using permanently pinned node local_port values.
type Manager struct {
	store      *store.Store
	box        *crypto.Box
	configDir  string
	mihomoBin  string
	supervisor *ShardSupervisor
	remote     *DaemonClient
	probeURL   string
	dohURL     string

	mu            sync.RWMutex
	localPorts    map[string]int // nodeID -> pinned host 127.0.0.1 loopback port
	mihomoRunning bool
}

func NewManager(st *store.Store, box *crypto.Box, configDir, mihomoBin string, onShardDown func(shardID, reason string)) *Manager {
	if mihomoBin == "" {
		mihomoBin = "mihomo"
	}
	return &Manager{
		store:      st,
		box:        box,
		configDir:  configDir,
		mihomoBin:  mihomoBin,
		supervisor: NewShardSupervisor(mihomoBin, configDir, onShardDown),
		probeURL:   DefaultProbeURL,
		dohURL:     DefaultDoHURL,
		localPorts: make(map[string]int),
	}
}

func (m *Manager) SetOnShardUp(fn func(shardID string)) {
	if m.supervisor != nil {
		m.supervisor.SetOnUp(fn)
	}
}

// SetRemoteDaemon switches the manager into remote-egressd mode where a standalone
// apiary-egressd process owns Mihomo shard supervision and fail-closed watchdogs.
func (m *Manager) SetRemoteDaemon(sockPath string) {
	if strings.TrimSpace(sockPath) == "" {
		m.remote = nil
		return
	}
	m.remote = NewDaemonClient(sockPath)
}

func (m *Manager) MihomoRunning() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.mihomoRunning
}

func (m *Manager) hasMihomoBinary() bool {
	if p, err := exec.LookPath(m.mihomoBin); err == nil && p != "" {
		return true
	}
	return false
}

// SyncShards decrypts all persisted egress nodes, uses each node's permanently pinned LocalPort,
// renders per-shard Mihomo YAML files (0600), stops any emptied shards, and reloads active shards.
// When configured with a remote apiary-egressd daemon, shard supervision is delegated over Unix RPC
// and only the local port cache is refreshed from SQLite.
func (m *Manager) SyncShards(ctx context.Context) error {
	if m.remote != nil {
		running, err := m.remote.SyncShards(ctx)
		if err != nil {
			return err
		}
		nodes, err := m.store.ListEgressNodes(ctx)
		if err != nil {
			return err
		}
		newPorts := make(map[string]int, len(nodes))
		for _, n := range nodes {
			if n.LocalPort > 0 {
				newPorts[n.ID] = n.LocalPort
			}
		}
		m.mu.Lock()
		m.localPorts = newPorts
		m.mihomoRunning = running
		m.mu.Unlock()
		return nil
	}

	nodes, err := m.store.ListEgressNodes(ctx)
	if err != nil {
		return err
	}
	byShard := make(map[string][]ShardBinding)
	newPorts := make(map[string]int)

	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	for _, n := range nodes {
		if n.LocalPort <= 0 {
			continue
		}
		raw, err := m.box.Open(n.EncryptedConfig)
		if err != nil {
			log.Printf("egress manager: decrypt node %s failed: %v", n.ID, err)
			continue
		}
		var spec ProxySpec
		if err := json.Unmarshal(raw, &spec); err != nil {
			log.Printf("egress manager: decode node %s failed: %v", n.ID, err)
			continue
		}
		newPorts[n.ID] = n.LocalPort
		shard := n.ShardID
		if shard == "" {
			shard = "shard-0"
		}
		byShard[shard] = append(byShard[shard], ShardBinding{Spec: spec, LocalPort: n.LocalPort})
	}

	// Stop any previously running shard that no longer has any nodes.
	for _, activeShard := range m.supervisor.ShardIDs() {
		if len(byShard[activeShard]) == 0 {
			m.supervisor.StopShard(activeShard)
		}
	}

	mihomoAvail := m.hasMihomoBinary()
	for shardID, bindings := range byShard {
		if mihomoAvail {
			if err := m.supervisor.ApplyShard(shardID, bindings); err != nil {
				return fmt.Errorf("apply mihomo shard %s: %w", shardID, err)
			}
		} else {
			yamlText, err := RenderMihomoShardYAML(bindings)
			if err != nil {
				return err
			}
			shardDir := filepath.Join(m.configDir, shardID)
			if err := os.MkdirAll(shardDir, 0o700); err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(shardDir, "config.yaml"), []byte(yamlText), 0o600); err != nil {
				return err
			}
		}
	}

	m.mu.Lock()
	m.localPorts = newPorts
	m.mihomoRunning = mihomoAvail && len(byShard) > 0
	m.mu.Unlock()
	return nil
}

// ResolveProxyURL returns the effective proxy URL for nodeID:
// - If a Mihomo shard is active on host, returns its pinned loopback mixed listener (http://127.0.0.1:<local_port>).
// - Otherwise falls back to the decrypted direct http/https/socks5 upstream URI.
func (m *Manager) ResolveProxyURL(ctx context.Context, nodeID string) (string, error) {
	m.mu.RLock()
	port, hasPort := m.localPorts[nodeID]
	running := m.mihomoRunning
	m.mu.RUnlock()
	if running && hasPort && port > 0 {
		return fmt.Sprintf("http://127.0.0.1:%d", port), nil
	}
	node, err := m.store.GetEgressNode(ctx, nodeID)
	if err != nil {
		return "", err
	}
	if m.remote != nil && running && node.LocalPort > 0 {
		m.mu.Lock()
		m.localPorts[nodeID] = node.LocalPort
		m.mu.Unlock()
		return fmt.Sprintf("http://127.0.0.1:%d", node.LocalPort), nil
	}
	raw, err := m.box.Open(node.EncryptedConfig)
	if err != nil {
		return "", fmt.Errorf("decrypt egress node %s: %w", nodeID, err)
	}
	var spec ProxySpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		return "", fmt.Errorf("decode egress node %s: %w", nodeID, err)
	}
	if strings.TrimSpace(spec.RawYAML) != "" && spec.Protocol != "http" && spec.Protocol != "https" && spec.Protocol != "socks5" && spec.Protocol != "socks5h" {
		return "", fmt.Errorf("节点 %s 使用 %s 协议，需要宿主机安装并运行 mihomo 内核", nodeID, spec.Protocol)
	}
	return spec.URI(), nil
}

// ProbeNodeByID probes nodeID through its proxy URL and persists the result into SQLite.
func (m *Manager) ProbeNodeByID(ctx context.Context, nodeID string) (*ProbeResult, error) {
	proxyURL, err := m.ResolveProxyURL(ctx, nodeID)
	if err != nil {
		return nil, err
	}
	res, err := ProbeNode(ctx, proxyURL, m.probeURL, m.dohURL)
	if err != nil {
		_ = m.store.UpdateEgressProbe(ctx, nodeID, "", "", "", "", "OFFLINE", 0)
		return nil, err
	}
	if err := m.store.UpdateEgressProbe(ctx, nodeID, res.IP, res.Country, res.Timezone, res.Lang, "HEALTHY", res.LatencyMs); err != nil {
		return res, err
	}
	return res, nil
}

// StartProbeLoop runs bounded-concurrency periodic probes for all persisted egress nodes.
func (m *Manager) StartProbeLoop(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				nodes, err := m.store.ListEgressNodes(ctx)
				if err != nil || len(nodes) == 0 {
					continue
				}
				sem := make(chan struct{}, 6)
				var wg sync.WaitGroup
				for _, n := range nodes {
					if ctx.Err() != nil {
						break
					}
					sem <- struct{}{}
					wg.Add(1)
					go func(id string) {
						defer wg.Done()
						defer func() { <-sem }()
						probeCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
						_, _ = m.ProbeNodeByID(probeCtx, id)
						cancel()
					}(n.ID)
				}
				wg.Wait()
			}
		}
	}()
}

func (m *Manager) StopAll() {
	if m.remote != nil {
		return
	}
	if m.supervisor != nil {
		m.supervisor.StopAll()
	}
}
