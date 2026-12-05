package egress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/miekg/dns"
)

const (
	DefaultProbeURL = "https://ipinfo.io/json"
	DefaultDoHURL   = "https://cloudflare-dns.com/dns-query"
)

// ProbeResult holds the verified egress exit metadata for one proxy node.
type ProbeResult struct {
	IP        string `json:"ip"`
	Country   string `json:"country"`
	Timezone  string `json:"timezone"`
	Lang      string `json:"lang"`
	LatencyMs int64  `json:"latency_ms"`
	DoHOK     bool   `json:"doh_ok"`
}

// ProbeNode verifies both HTTP egress IP/geo and RFC 8484 DoH reachability strictly
// through proxyURL (never falls back to direct host connectivity).
func ProbeNode(ctx context.Context, proxyURL, probeURL, dohURL string) (*ProbeResult, error) {
	if strings.TrimSpace(proxyURL) == "" {
		return nil, errors.New("proxyURL is required (fail-closed: no direct fallback)")
	}
	pu, err := url.Parse(proxyURL)
	if err != nil {
		return nil, fmt.Errorf("invalid proxyURL: %w", err)
	}
	if probeURL == "" {
		probeURL = DefaultProbeURL
	}
	if dohURL == "" {
		dohURL = DefaultDoHURL
	}

	client := &http.Client{
		Timeout: 12 * time.Second,
		Transport: &http.Transport{
			Proxy:               http.ProxyURL(pu),
			DisableKeepAlives:   true,
			TLSHandshakeTimeout: 8 * time.Second,
		},
	}

	// 1. Probe exit IP & geo metadata.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, probeURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	start := time.Now()
	resp, err := client.Do(req)
	latency := time.Since(start).Milliseconds()
	if err != nil {
		return nil, fmt.Errorf("egress geo probe failed: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("egress geo probe HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return nil, err
	}
	var geo struct {
		IP       string `json:"ip"`
		Country  string `json:"country"`
		Timezone string `json:"timezone"`
	}
	if err := json.Unmarshal(body, &geo); err != nil {
		return nil, fmt.Errorf("decode geo response: %w", err)
	}
	if strings.TrimSpace(geo.IP) == "" {
		return nil, errors.New("geo probe returned empty ip")
	}

	// 2. Verify DoH over the exact same proxy.
	if err := probeDoH(ctx, client, dohURL); err != nil {
		return nil, fmt.Errorf("egress doh probe failed: %w", err)
	}

	return &ProbeResult{
		IP:        strings.TrimSpace(geo.IP),
		Country:   strings.TrimSpace(geo.Country),
		Timezone:  strings.TrimSpace(geo.Timezone),
		Lang:      defaultLangForCountry(geo.Country),
		LatencyMs: latency,
		DoHOK:     true,
	}, nil
}

func probeDoH(ctx context.Context, client *http.Client, dohURL string) error {
	msg := new(dns.Msg)
	msg.SetQuestion("api.anthropic.com.", dns.TypeA)
	wire, err := msg.Pack()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, dohURL, bytes.NewReader(wire))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/dns-message")
	req.Header.Set("Accept", "application/dns-message")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("doh HTTP %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	if err != nil {
		return err
	}
	reply := new(dns.Msg)
	if err := reply.Unpack(raw); err != nil {
		return fmt.Errorf("invalid doh dns wire reply: %w", err)
	}
	if reply.Rcode != dns.RcodeSuccess {
		return fmt.Errorf("doh rcode=%d", reply.Rcode)
	}
	return nil
}

func defaultLangForCountry(country string) string {
	switch strings.ToUpper(strings.TrimSpace(country)) {
	case "JP":
		return "ja_JP.UTF-8"
	case "GB":
		return "en_GB.UTF-8"
	case "DE":
		return "de_DE.UTF-8"
	case "FR":
		return "fr_FR.UTF-8"
	case "SG", "AU", "CA", "US":
		return "en_US.UTF-8"
	default:
		return "en_US.UTF-8"
	}
}
