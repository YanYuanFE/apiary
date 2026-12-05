package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

func TestLocalWorkerManagerLifecycle(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "aplw-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	mgr := newLocalWorkerManager()
	defer mgr.CloseAll()

	sock := filepath.Join(dir, "workers", "codex-1", "worker.sock")
	vol := filepath.Join(dir, "volumes", "codex-1")

	if err := mgr.Start(localWorkerSpec{
		AccountID: "codex-1",
		Provider:  provider.ProviderCodex,
		VolumeDir: vol,
		SockPath:  sock,
	}); err != nil {
		t.Fatalf("Start codex local worker: %v", err)
	}
	if !mgr.IsRunning("codex-1") {
		t.Fatalf("expected codex-1 to be running")
	}
	if !mgr.RunningAccountIDs()["codex-1"] {
		t.Fatalf("expected codex-1 in RunningAccountIDs")
	}

	client := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", sock)
			},
		},
	}
	resp, err := client.Get("http://worker/healthz")
	if err != nil {
		t.Fatalf("GET /healthz over unix socket: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	var payload map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode healthz: %v", err)
	}
	if payload["provider"] != string(provider.ProviderCodex) {
		t.Fatalf("expected provider=codex, got %v", payload["provider"])
	}

	mgr.Stop("codex-1")
	if mgr.IsRunning("codex-1") {
		t.Fatalf("expected codex-1 to be stopped")
	}
}
