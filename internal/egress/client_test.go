package egress

import (
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/apiary-dev/apiary/internal/crypto"
	"github.com/apiary-dev/apiary/internal/store"
)

func TestManagerRemoteDaemonSyncAndResolve(t *testing.T) {
	ctx := t.Context()
	tmp := t.TempDir()
	st, err := store.Open(ctx, filepath.Join(tmp, "apiary.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	box, err := crypto.NewBox("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatalf("new box: %v", err)
	}

	enc, err := box.Seal([]byte(`{"protocol":"socks5","host":"1.2.3.4","port":1080}`))
	if err != nil {
		t.Fatalf("seal spec: %v", err)
	}
	if err := st.UpsertEgressNode(ctx, store.EgressNode{
		ID:              "eg-1",
		Name:            "node-1",
		ShardID:         "shard-0",
		LocalPort:       18101,
		Protocol:        "socks5",
		EncryptedConfig: enc,
		Status:          "HEALTHY",
	}, "admin"); err != nil {
		t.Fatalf("create egress node: %v", err)
	}

	sockDir, err := os.MkdirTemp("", "eg-*")
	if err != nil {
		t.Fatalf("mkdirtemp: %v", err)
	}
	defer os.RemoveAll(sockDir)
	sockPath := filepath.Join(sockDir, "d.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer ln.Close()

	var syncCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "mihomo_running": true})
	})
	mux.HandleFunc("/sync", func(w http.ResponseWriter, r *http.Request) {
		syncCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "mihomo_running": true})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	mgr := NewManager(st, box, filepath.Join(tmp, "mihomo"), "nonexistent-mihomo-bin", nil)
	mgr.SetRemoteDaemon(sockPath)

	if err := mgr.SyncShards(ctx); err != nil {
		t.Fatalf("SyncShards via remote daemon: %v", err)
	}
	if syncCalls.Load() != 1 {
		t.Fatalf("expected 1 remote /sync call, got %d", syncCalls.Load())
	}
	if !mgr.MihomoRunning() {
		t.Fatalf("expected MihomoRunning() == true after remote sync")
	}

	n1, err := st.GetEgressNode(ctx, "eg-1")
	if err != nil || n1.LocalPort <= 0 {
		t.Fatalf("get eg-1: %v %+v", err, n1)
	}
	want1 := "http://127.0.0.1:" + strconv.Itoa(n1.LocalPort)
	got, err := mgr.ResolveProxyURL(ctx, "eg-1")
	if err != nil || got != want1 {
		t.Fatalf("ResolveProxyURL(eg-1) = %q, %v; want %s", got, err, want1)
	}

	// Newly persisted node (created by a sibling blue/green server) should still resolve via SQLite fallback.
	if err := st.UpsertEgressNode(ctx, store.EgressNode{
		ID:              "eg-2",
		Name:            "node-2",
		ShardID:         "shard-0",
		Protocol:        "socks5",
		EncryptedConfig: enc,
		Status:          "HEALTHY",
	}, "admin"); err != nil {
		t.Fatalf("create eg-2: %v", err)
	}
	n2, err := st.GetEgressNode(ctx, "eg-2")
	if err != nil || n2.LocalPort <= 0 {
		t.Fatalf("get eg-2: %v %+v", err, n2)
	}
	want2 := "http://127.0.0.1:" + strconv.Itoa(n2.LocalPort)
	got2, err := mgr.ResolveProxyURL(ctx, "eg-2")
	if err != nil || got2 != want2 {
		t.Fatalf("ResolveProxyURL(eg-2) = %q, %v; want %s", got2, err, want2)
	}

	// StopAll must be a safe no-op in remote daemon mode.
	mgr.StopAll()
	if err := mgr.remote.Health(ctx); err != nil {
		t.Fatalf("expected remote egressd still healthy after StopAll: %v", err)
	}
}
