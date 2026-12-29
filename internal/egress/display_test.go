package egress

import (
	"testing"
)

func TestProxySpecMaskedURIAndEditableConfig(t *testing.T) {
	uriSpec := ProxySpec{
		Protocol: "socks5",
		Server:   "203.0.113.10",
		Port:     1080,
		Username: "alice",
		Password: "secret-password",
	}
	if got := uriSpec.MaskedURI(); got != "socks5://alice:***@203.0.113.10:1080" {
		t.Fatalf("unexpected masked URI: %q", got)
	}
	mode, uri, rawYAML := uriSpec.EditableConfig()
	if mode != "uri" || rawYAML != "" || uri != "socks5://alice:secret-password@203.0.113.10:1080" {
		t.Fatalf("unexpected editable URI config: mode=%q uri=%q yaml=%q", mode, uri, rawYAML)
	}

	yamlSpec := ProxySpec{
		Protocol: "vless",
		Server:   "proxy.example.com",
		Port:     443,
		RawYAML:  `{"type":"vless","server":"proxy.example.com","port":443,"uuid":"11111111-2222-3333-4444-555555555555"}`,
	}
	if got := yamlSpec.MaskedURI(); got != "vless://proxy.example.com:443" {
		t.Fatalf("unexpected masked YAML URI: %q", got)
	}
	mode, uri, rawYAML = yamlSpec.EditableConfig()
	if mode != "yaml" || uri != "" || rawYAML == "" {
		t.Fatalf("unexpected editable YAML config: mode=%q uri=%q yaml=%q", mode, uri, rawYAML)
	}
	if rawYAML[0] == '{' {
		t.Fatalf("expected JSON-encoded clash node to be formatted as readable YAML, got %q", rawYAML)
	}

	passOnlySpec := ProxySpec{
		Protocol: "socks5",
		Server:   "203.0.113.11",
		Port:     1080,
		Password: "only-password",
	}
	if got := passOnlySpec.MaskedURI(); got != "socks5://***@203.0.113.11:1080" {
		t.Fatalf("unexpected password-only masked URI: %q", got)
	}
	mode, uri, rawYAML = passOnlySpec.EditableConfig()
	if mode != "uri" || rawYAML != "" || uri != "socks5://:only-password@203.0.113.11:1080" {
		t.Fatalf("unexpected password-only editable URI: mode=%q uri=%q yaml=%q", mode, uri, rawYAML)
	}
}
