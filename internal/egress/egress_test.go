package egress

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/miekg/dns"
)

func TestParseAndRenderMihomoShardYAML(t *testing.T) {
	spec, err := ParseProxyURI("node01", "us-res-01", "socks5://alice:secret@203.0.113.10:1080")
	if err != nil {
		t.Fatalf("ParseProxyURI: %v", err)
	}
	if spec.Protocol != "socks5" || spec.Server != "203.0.113.10" || spec.Port != 1080 || spec.Username != "alice" || spec.Password != "secret" {
		t.Fatalf("unexpected spec: %+v", spec)
	}
	yaml, err := RenderMihomoShardYAML([]ShardBinding{{Spec: spec, LocalPort: 18001}})
	if err != nil {
		t.Fatalf("RenderMihomoShardYAML: %v", err)
	}
	for _, want := range []string{"bind-address: 127.0.0.1", "ipv6: false", "port: 18001", "proxy: node-node01", "MATCH,REJECT"} {
		if !strings.Contains(yaml, want) {
			t.Fatalf("expected %q in rendered yaml:\n%s", want, yaml)
		}
	}
}

func TestProbeNodeViaMockProxy(t *testing.T) {
	// Mock HTTP proxy that serves both the geo endpoint and RFC 8484 DoH directly.
	mockProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "dns-query") {
			reply := new(dns.Msg)
			reply.SetQuestion("api.anthropic.com.", dns.TypeA)
			reply.Response = true
			reply.Rcode = dns.RcodeSuccess
			wire, _ := reply.Pack()
			w.Header().Set("Content-Type", "application/dns-message")
			_, _ = w.Write(wire)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ip":"198.51.100.42","country":"US","timezone":"America/New_York"}`))
	}))
	defer mockProxy.Close()

	res, err := ProbeNode(context.Background(), mockProxy.URL, "http://geo.test/json", "http://doh.test/dns-query")
	if err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	if res.IP != "198.51.100.42" || res.Country != "US" || res.Timezone != "America/New_York" || !res.DoHOK {
		t.Fatalf("unexpected probe result: %+v", res)
	}

	// Fail-closed: empty proxy URL must be rejected.
	if _, err := ProbeNode(context.Background(), "", "http://geo.test/json", "http://doh.test/dns-query"); err == nil {
		t.Fatal("expected empty proxyURL to fail closed")
	}
}

func TestParseClashProxyYAMLAndRender(t *testing.T) {
	flow := `- { name: "Original Name", type: vless, server: 203.0.113.5, port: 443, uuid: 11111111-1111-1111-1111-111111111111, tls: true, network: tcp }`
	spec, err := ParseClashProxyYAML("us-vless-01", "us-vless-01", flow)
	if err != nil {
		t.Fatalf("ParseClashProxyYAML flow: %v", err)
	}
	if spec.Protocol != "vless" || spec.Server != "203.0.113.5" || spec.Port != 443 || spec.RawYAML == "" {
		t.Fatalf("unexpected parsed clash spec: %+v", spec)
	}
	rendered, err := RenderMihomoShardYAML([]ShardBinding{{Spec: spec, LocalPort: 18100}})
	if err != nil {
		t.Fatalf("RenderMihomoShardYAML: %v", err)
	}
	for _, want := range []string{"port: 18100", "proxy: node-us-vless-01", "name: node-us-vless-01", "type: vless", "uuid: 11111111-1111-1111-1111-111111111111"} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("expected %q in rendered shard YAML:\n%s", want, rendered)
		}
	}

	// Security regression: reject forbidden types, local file/plugin keys, and non-public server targets.
	badInputs := []string{
		`- { name: "bypass", type: direct, server: 203.0.113.5, port: 443 }`,
		`- { name: "file-read", type: vless, server: 203.0.113.5, port: 443, private-key-path: /etc/shadow }`,
		`- { name: "hop", type: vless, server: 203.0.113.5, port: 443, dialer-proxy: other }`,
		`- { name: "exec", type: ss, server: 203.0.113.5, port: 443, plugin: v2ray-plugin }`,
		`- { name: "loopback", type: socks5, server: 127.0.0.1, port: 1080 }`,
		`- { name: "cgnat", type: socks5, server: 100.64.0.1, port: 1080 }`,
	}
	for _, raw := range badInputs {
		if _, err := ParseClashProxyYAML("bad", "bad", raw); err == nil {
			t.Fatalf("expected malicious/non-public Clash YAML to be rejected: %s", raw)
		}
	}

	// HTTPS proxy URI must preserve https protocol and render tls: true in Mihomo config.
	httpsSpec, err := ParseProxyURI("https01", "https01", "https://u:p@203.0.113.99:8443")
	if err != nil || httpsSpec.Protocol != "https" {
		t.Fatalf("expected https URI to preserve protocol=https, got %+v err=%v", httpsSpec, err)
	}
	httpsYAML, err := RenderMihomoShardYAML([]ShardBinding{{Spec: httpsSpec, LocalPort: 18105}})
	if err != nil || !strings.Contains(httpsYAML, "tls: true") {
		t.Fatalf("expected tls: true in rendered https proxy YAML:\n%s (err=%v)", httpsYAML, err)
	}
}
