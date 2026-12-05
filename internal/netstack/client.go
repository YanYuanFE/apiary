package netstack

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"
)

// Client talks to the standalone apiary-netd daemon over its private Unix socket.
type Client struct {
	sockPath string
	http     *http.Client

	cacheMu     sync.Mutex
	cachedAt    time.Time
	cachedHives map[string]HiveNetworkStatus
}

func NewClient(sockPath string) *Client {
	return &Client{
		sockPath: sockPath,
		http: &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, "unix", sockPath)
				},
			},
		},
	}
}

func (c *Client) invalidateCache() {
	if c == nil {
		return
	}
	c.cacheMu.Lock()
	c.cachedHives = nil
	c.cachedAt = time.Time{}
	c.cacheMu.Unlock()
}

func (c *Client) Healthy(ctx context.Context) bool {
	if c == nil || c.sockPath == "" {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://netd/healthz", nil)
	if err != nil {
		return false
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// ListHives fetches the live in-memory network & gate table from apiary-netd.
func (c *Client) ListHives(ctx context.Context) (map[string]HiveNetworkStatus, error) {
	if c == nil || c.sockPath == "" {
		return nil, fmt.Errorf("netd socket not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://netd/hives", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("netd list hives HTTP %d: %s", resp.StatusCode, string(raw))
	}
	var payload struct {
		Items []HiveNetworkStatus `json:"items"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	out := make(map[string]HiveNetworkStatus, len(payload.Items))
	for _, it := range payload.Items {
		out[it.AccountID] = it
	}
	c.cacheMu.Lock()
	c.cachedHives = out
	c.cachedAt = time.Now()
	c.cacheMu.Unlock()
	return out, nil
}

// ListHivesCached returns the live netd network map with a short 2s cache for hot-path scheduling.
func (c *Client) ListHivesCached(ctx context.Context) (map[string]HiveNetworkStatus, bool) {
	if c == nil || c.sockPath == "" {
		return nil, false
	}
	now := time.Now()
	c.cacheMu.Lock()
	if c.cachedHives != nil && now.Sub(c.cachedAt) < 2*time.Second {
		cp := make(map[string]HiveNetworkStatus, len(c.cachedHives))
		for k, v := range c.cachedHives {
			cp[k] = v
		}
		c.cacheMu.Unlock()
		return cp, true
	}
	c.cacheMu.Unlock()

	m, err := c.ListHives(ctx)
	if err != nil {
		return nil, false
	}
	return m, true
}

func (c *Client) CreateHive(ctx context.Context, cfg HiveNetworkConfig) (*HiveNetworkStatus, error) {
	body, err := json.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://netd/hives", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("netd create hive HTTP %d: %s", resp.StatusCode, string(raw))
	}
	var st HiveNetworkStatus
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, err
	}
	c.invalidateCache()
	return &st, nil
}

func (c *Client) OpenGate(ctx context.Context, accountID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://netd/hives/"+accountID+"/open", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return fmt.Errorf("netd open gate HTTP %d: %s", resp.StatusCode, string(raw))
	}
	c.invalidateCache()
	return nil
}

func (c *Client) CloseGate(ctx context.Context, accountID, reason string) error {
	body, _ := json.Marshal(map[string]string{"reason": reason})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://netd/hives/"+accountID+"/close", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return fmt.Errorf("netd close gate HTTP %d: %s", resp.StatusCode, string(raw))
	}
	c.invalidateCache()
	return nil
}

func (c *Client) DestroyHive(ctx context.Context, accountID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, "http://netd/hives/"+accountID, nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		return fmt.Errorf("netd destroy hive HTTP %d: %s", resp.StatusCode, string(raw))
	}
	c.invalidateCache()
	return nil
}
