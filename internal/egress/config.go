package egress

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"

	"github.com/apiary-dev/apiary/internal/netstack"
	"gopkg.in/yaml.v3"
)

// ProxySpec describes one decrypted upstream proxy node stored on the host.
type ProxySpec struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Protocol string `json:"protocol"` // http | https | socks5 | ss | vless | vmess | trojan | hysteria2 | tuic | anytls
	Server   string `json:"server"`
	Port     int    `json:"port"`
	Username string `json:"username,omitempty"`
	Password string `json:"password,omitempty"`
	RawYAML  string `json:"raw_yaml,omitempty"`
}

var allowedClashProtocols = map[string]bool{
	"vless":     true,
	"vmess":     true,
	"trojan":    true,
	"ss":        true,
	"hysteria2": true,
	"tuic":      true,
	"anytls":    true,
	"socks5":    true,
	"http":      true,
	"https":     true,
}

var forbiddenClashKeys = map[string]bool{
	"private-key-path": true,
	"private-key":      true,
	"client-cert":      true,
	"client-key":       true,
	"ca":               true,
	"ca-str":           true,
	"dialer-proxy":     true,
	"interface-name":   true,
	"routing-mark":     true,
	"plugin":           true,
	"plugin-opts":      true,
	"ip-version":       true,
}

var allowedTopLevelClashKeys = map[string]bool{
	"name":                        true,
	"type":                        true,
	"server":                      true,
	"port":                        true,
	"ports":                       true,
	"uuid":                        true,
	"password":                    true,
	"username":                    true,
	"cipher":                      true,
	"alterId":                     true,
	"udp":                         true,
	"tls":                         true,
	"skip-cert-verify":            true,
	"servername":                  true,
	"sni":                         true,
	"alpn":                        true,
	"fingerprint":                 true,
	"client-fingerprint":          true,
	"flow":                        true,
	"network":                     true,
	"reality-opts":                true,
	"ws-opts":                     true,
	"grpc-opts":                   true,
	"h2-opts":                     true,
	"http-opts":                   true,
	"up":                          true,
	"down":                        true,
	"obfs":                        true,
	"obfs-password":               true,
	"congestion-controller":       true,
	"udp-relay-mode":              true,
	"reduce-rtt":                  true,
	"token":                       true,
	"heartbeat-interval":          true,
	"idle-session-check-interval": true,
	"idle-session-timeout":        true,
	"min-idle-session":            true,
	"packet-encoding":             true,
}

// URI reconstructs the upstream proxy URL (http://, https://, socks5://) from ProxySpec.
func (p ProxySpec) URI() string {
	scheme := strings.ToLower(strings.TrimSpace(p.Protocol))
	if scheme == "" {
		scheme = "http"
	}
	u := &url.URL{
		Scheme: scheme,
		Host:   net.JoinHostPort(p.Server, strconv.Itoa(p.Port)),
	}
	if p.Username != "" || p.Password != "" {
		if p.Password != "" {
			u.User = url.UserPassword(p.Username, p.Password)
		} else {
			u.User = url.User(p.Username)
		}
	}
	return u.String()
}

func checkNoForbiddenYAMLKeys(v any) error {
	switch m := v.(type) {
	case map[string]any:
		for k, val := range m {
			if forbiddenClashKeys[strings.ToLower(strings.TrimSpace(k))] {
				return fmt.Errorf("disallowed security-sensitive field %q in proxy YAML", k)
			}
			if err := checkNoForbiddenYAMLKeys(val); err != nil {
				return err
			}
		}
	case []any:
		for _, item := range m {
			if err := checkNoForbiddenYAMLKeys(item); err != nil {
				return err
			}
		}
	}
	return nil
}

func normalizeYAMLBlock(raw string) string {
	s := strings.ReplaceAll(raw, "\r\n", "\n")
	s = strings.Trim(s, "\n")
	if strings.TrimSpace(s) == "" {
		return ""
	}
	lines := strings.Split(s, "\n")
	minIndent := -1
	for _, ln := range lines {
		if strings.TrimSpace(ln) == "" {
			continue
		}
		expanded := strings.ReplaceAll(ln, "\t", "  ")
		indent := len(expanded) - len(strings.TrimLeft(expanded, " "))
		if minIndent == -1 || indent < minIndent {
			minIndent = indent
		}
	}
	if minIndent <= 0 {
		return s
	}
	for i, ln := range lines {
		if strings.TrimSpace(ln) == "" {
			lines[i] = ""
			continue
		}
		expanded := strings.ReplaceAll(ln, "\t", "  ")
		lines[i] = expanded[minIndent:]
	}
	return strings.Join(lines, "\n")
}

// ParseClashProxyYAML parses and strictly validates a single Clash/Mihomo proxy node YAML snippet,
// enforcing protocol & field whitelists and rejecting private/loopback/metadata upstream addresses.
func ParseClashProxyYAML(id, name, rawYAML string) (ProxySpec, error) {
	trimmed := normalizeYAMLBlock(rawYAML)
	if trimmed == "" {
		return ProxySpec{}, errors.New("proxy YAML is required")
	}

	var parsed any
	if err := yaml.Unmarshal([]byte(trimmed), &parsed); err != nil {
		return ProxySpec{}, fmt.Errorf("parse clash proxy YAML: %w", err)
	}

	var nodeMap map[string]any
	switch v := parsed.(type) {
	case map[string]any:
		if proxies, ok := v["proxies"].([]any); ok && len(proxies) == 1 {
			m, ok := proxies[0].(map[string]any)
			if !ok {
				return ProxySpec{}, errors.New("proxies[0] must be a YAML mapping")
			}
			nodeMap = m
		} else {
			nodeMap = v
		}
	case []any:
		if len(v) != 1 {
			return ProxySpec{}, fmt.Errorf("expected exactly 1 proxy node in YAML list, got %d", len(v))
		}
		m, ok := v[0].(map[string]any)
		if !ok {
			return ProxySpec{}, errors.New("proxy YAML list item must be a mapping")
		}
		nodeMap = m
	default:
		return ProxySpec{}, errors.New("proxy YAML must be a Clash/Mihomo proxy mapping or single-item list")
	}

	if err := checkNoForbiddenYAMLKeys(nodeMap); err != nil {
		return ProxySpec{}, err
	}

	proto := strings.ToLower(strings.TrimSpace(fmt.Sprint(nodeMap["type"])))
	if !allowedClashProtocols[proto] {
		return ProxySpec{}, fmt.Errorf("unsupported or disallowed proxy protocol %q", proto)
	}

	server := strings.TrimSpace(fmt.Sprint(nodeMap["server"]))
	if server == "" || server == "<nil>" {
		return ProxySpec{}, errors.New("missing `server` field in Clash/Mihomo proxy YAML")
	}
	var port int
	switch pv := nodeMap["port"].(type) {
	case int:
		port = pv
	case int64:
		port = int(pv)
	case uint64:
		port = int(pv)
	case float64:
		port = int(pv)
	case string:
		p, err := strconv.Atoi(strings.TrimSpace(pv))
		if err != nil {
			return ProxySpec{}, fmt.Errorf("invalid port %q", pv)
		}
		port = p
	default:
		return ProxySpec{}, errors.New("missing or invalid `port` field in Clash/Mihomo proxy YAML")
	}
	if port <= 0 || port > 65535 {
		return ProxySpec{}, fmt.Errorf("invalid port %d", port)
	}
	if err := netstack.ValidateTarget(net.JoinHostPort(server, strconv.Itoa(port))); err != nil {
		return ProxySpec{}, fmt.Errorf("disallowed proxy server address %s:%d: %w", server, port, err)
	}

	// Keep only whitelisted top-level protocol keys and pin deterministic proxy name.
	cleanMap := make(map[string]any, len(nodeMap))
	for k, val := range nodeMap {
		if allowedTopLevelClashKeys[k] {
			cleanMap[k] = val
		}
	}
	cleanMap["name"] = "node-" + sanitizeYAMLName(id)
	cleanMap["type"] = proto
	cleanMap["server"] = server
	cleanMap["port"] = port

	normalized, err := yaml.Marshal(cleanMap)
	if err != nil {
		return ProxySpec{}, fmt.Errorf("marshal normalized proxy YAML: %w", err)
	}

	if name == "" {
		name = id
	}
	return ProxySpec{
		ID:       id,
		Name:     name,
		Protocol: proto,
		Server:   server,
		Port:     port,
		RawYAML:  strings.TrimSpace(string(normalized)),
	}, nil
}

// ParseProxyURI parses http://, https://, socks5://, or socks5h:// URIs into a ProxySpec.
func ParseProxyURI(id, name, rawURI string) (ProxySpec, error) {
	u, err := url.Parse(strings.TrimSpace(rawURI))
	if err != nil {
		return ProxySpec{}, fmt.Errorf("parse proxy uri: %w", err)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" && scheme != "socks5" && scheme != "socks5h" {
		return ProxySpec{}, fmt.Errorf("unsupported proxy uri scheme %q", u.Scheme)
	}
	host := u.Hostname()
	portStr := u.Port()
	if host == "" || portStr == "" {
		return ProxySpec{}, errors.New("proxy uri must include host and port")
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return ProxySpec{}, fmt.Errorf("invalid proxy port %q", portStr)
	}
	if err := netstack.ValidateTarget(net.JoinHostPort(host, strconv.Itoa(port))); err != nil {
		return ProxySpec{}, fmt.Errorf("disallowed proxy server address %s:%d: %w", host, port, err)
	}
	var user, pass string
	if u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	if scheme == "socks5h" {
		scheme = "socks5"
	}
	return ProxySpec{
		ID:       id,
		Name:     name,
		Protocol: scheme,
		Server:   host,
		Port:     port,
		Username: user,
		Password: pass,
	}, nil
}

// AssignShard deterministically maps a node ID to one Mihomo shard (shard-0 .. shard-N-1).
func AssignShard(nodeID string, shardCount int) string {
	if shardCount <= 1 {
		return "shard-0"
	}
	sum := sha256.Sum256([]byte(nodeID))
	idx := int(binary.BigEndian.Uint32(sum[:4]) % uint32(shardCount))
	return fmt.Sprintf("shard-%d", idx)
}

// ShardBinding pairs a ProxySpec with its dedicated host loopback mixed-listener port.
type ShardBinding struct {
	Spec      ProxySpec
	LocalPort int
}

// RenderMihomoShardYAML generates a minimal, strict Mihomo YAML for one shard.
func RenderMihomoShardYAML(bindings []ShardBinding) (string, error) {
	if len(bindings) == 0 {
		return "", errors.New("shard must have at least one proxy binding")
	}
	var b strings.Builder
	b.WriteString("mode: rule\n")
	b.WriteString("log-level: warning\n")
	b.WriteString("allow-lan: false\n")
	b.WriteString("bind-address: 127.0.0.1\n")
	b.WriteString("ipv6: false\n\n")

	b.WriteString("listeners:\n")
	for _, item := range bindings {
		if item.LocalPort <= 0 || item.LocalPort > 65535 {
			return "", fmt.Errorf("invalid local port %d for node %s", item.LocalPort, item.Spec.ID)
		}
		b.WriteString(fmt.Sprintf("  - name: in-%s\n", sanitizeYAMLName(item.Spec.ID)))
		b.WriteString("    type: mixed\n")
		b.WriteString(fmt.Sprintf("    port: %d\n", item.LocalPort))
		b.WriteString("    listen: 127.0.0.1\n")
		b.WriteString(fmt.Sprintf("    proxy: node-%s\n", sanitizeYAMLName(item.Spec.ID)))
	}

	b.WriteString("\nproxies:\n")
	for _, item := range bindings {
		p := item.Spec
		if strings.TrimSpace(p.RawYAML) != "" {
			lines := strings.Split(strings.TrimSpace(p.RawYAML), "\n")
			for i, line := range lines {
				if i == 0 {
					b.WriteString("  - " + line + "\n")
				} else {
					b.WriteString("    " + line + "\n")
				}
			}
			continue
		}
		proto := p.Protocol
		tlsFlag := false
		if proto == "https" {
			proto = "http"
			tlsFlag = true
		}
		b.WriteString(fmt.Sprintf("  - name: node-%s\n", sanitizeYAMLName(p.ID)))
		b.WriteString(fmt.Sprintf("    type: %s\n", proto))
		b.WriteString(fmt.Sprintf("    server: %q\n", p.Server))
		b.WriteString(fmt.Sprintf("    port: %d\n", p.Port))
		if tlsFlag {
			b.WriteString("    tls: true\n")
		}
		if p.Username != "" {
			b.WriteString(fmt.Sprintf("    username: %q\n", p.Username))
		}
		if p.Password != "" {
			b.WriteString(fmt.Sprintf("    password: %q\n", p.Password))
		}
	}

	b.WriteString("\nrules:\n")
	b.WriteString("  - MATCH,REJECT\n")
	return b.String(), nil
}

func sanitizeYAMLName(s string) string {
	var out strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			out.WriteRune(r)
		}
	}
	if out.Len() == 0 {
		return "unnamed"
	}
	return out.String()
}
