package egress

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// DaemonClient communicates with a standalone apiary-egressd process over a host Unix socket.
// Decoupling Mihomo shard supervision into apiary-egressd lets apiary-server perform zero-downtime
// blue/green upgrades without port collisions or killing active upstream proxy streams.
type DaemonClient struct {
	sockPath   string
	httpClient *http.Client
}

func NewDaemonClient(sockPath string) *DaemonClient {
	sock := strings.TrimSpace(sockPath)
	return &DaemonClient{
		sockPath: sock,
		httpClient: &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "unix", sock)
				},
			},
			Timeout: 30 * time.Second,
		},
	}
}

func (c *DaemonClient) Health(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://egressd/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("egressd healthz HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

func (c *DaemonClient) SyncShards(ctx context.Context) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://egressd/sync", nil)
	if err != nil {
		return false, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return false, fmt.Errorf("egressd sync (%s): %w", c.sockPath, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 16384))
	var out struct {
		OK            bool   `json:"ok"`
		MihomoRunning bool   `json:"mihomo_running"`
		Error         string `json:"error"`
	}
	_ = json.Unmarshal(body, &out)
	if resp.StatusCode != http.StatusOK || !out.OK {
		msg := strings.TrimSpace(out.Error)
		if msg == "" {
			msg = strings.TrimSpace(string(body))
		}
		return false, fmt.Errorf("egressd sync HTTP %d: %s", resp.StatusCode, msg)
	}
	return out.MihomoRunning, nil
}
