package egress

import (
	"encoding/json"
	"net"
	"net/url"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// MaskedURI returns a credential-redacted display address for the proxy node
// (e.g. socks5://user:***@1.2.3.4:1080 or vless://1.2.3.4:443).
func (p ProxySpec) MaskedURI() string {
	scheme := strings.ToLower(strings.TrimSpace(p.Protocol))
	if scheme == "" {
		scheme = "http"
	}
	host := strings.TrimSpace(p.Server)
	if host == "" || p.Port <= 0 {
		return ""
	}
	hostPort := net.JoinHostPort(host, strconv.Itoa(p.Port))
	if p.Username != "" {
		escapedUser := url.PathEscape(p.Username)
		if p.Password != "" {
			return scheme + "://" + escapedUser + ":***@" + hostPort
		}
		return scheme + "://" + escapedUser + "@" + hostPort
	}
	if p.Password != "" {
		return scheme + "://***@" + hostPort
	}
	return scheme + "://" + hostPort
}

// EditableConfig returns the mode ("uri" or "yaml") and the editable proxy
// URI or YAML string suitable for pre-filling an edit form.
func (p ProxySpec) EditableConfig() (mode string, proxyURI string, proxyYAML string) {
	rawYAML := strings.TrimSpace(p.RawYAML)
	if rawYAML != "" {
		return "yaml", "", formatEditableProxyYAML(rawYAML)
	}
	return "uri", p.URI(), ""
}

func formatEditableProxyYAML(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "{") {
		var node map[string]any
		if json.Unmarshal([]byte(trimmed), &node) == nil && len(node) > 0 {
			if out, err := yaml.Marshal(node); err == nil {
				return strings.TrimSpace(string(out))
			}
		}
	}
	return trimmed
}
