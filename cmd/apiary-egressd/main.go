package main

import (
	"context"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/apiary-dev/apiary/internal/crypto"
	"github.com/apiary-dev/apiary/internal/egress"
	"github.com/apiary-dev/apiary/internal/netstack"
	"github.com/apiary-dev/apiary/internal/store"
)

// apiary-egressd is the standalone host egress proxy supervisor daemon.
// Decoupled from apiary-server so blue/green apiary-server upgrades never drop
// active Mihomo proxy listeners or collide on pinned 127.0.0.1:18xxx ports.
func main() {
	dataDir := envOr("APIARY_DATA_DIR", "./data")
	sockPath := envOr("APIARY_EGRESSD_SOCK", filepath.Join(dataDir, "egressd.sock"))
	netdSock := envOr("APIARY_NETD_SOCK", filepath.Join(dataDir, "netd.sock"))
	masterKey := strings.TrimSpace(os.Getenv("APIARY_MASTER_KEY"))
	if masterKey == "" {
		log.Fatal("APIARY_MASTER_KEY is required")
	}

	dbPath := filepath.Join(dataDir, "apiary.db")
	st, err := store.Open(context.Background(), dbPath)
	if err != nil {
		log.Fatalf("open store %s: %v", dbPath, err)
	}
	defer func() { _ = st.Close() }()

	box, err := crypto.NewBox(masterKey)
	if err != nil {
		log.Fatalf("init crypto box: %v", err)
	}
	netdClient := netstack.NewClient(netdSock)

	egressMgr := egress.NewManager(st, box, filepath.Join(dataDir, "mihomo"), os.Getenv("APIARY_MIHOMO_BIN"), func(shardID, reason string) {
		nodes, err := st.ListEgressNodes(context.Background())
		if err != nil {
			return
		}
		shardNodes := make(map[string]bool)
		for _, n := range nodes {
			if n.ShardID == shardID {
				shardNodes[n.ID] = true
			}
		}
		accs, err := st.ListHiveAccounts(context.Background(), "")
		if err != nil {
			return
		}
		for _, a := range accs {
			if shardNodes[a.EgressNodeID] {
				_ = netdClient.CloseGate(context.Background(), a.ID, reason)
			}
		}
	})
	defer egressMgr.StopAll()

	var syncMu sync.Mutex
	syncMu.Lock()
	if err := egressMgr.SyncShards(context.Background()); err != nil {
		log.Printf("initial egress shard sync warning: %v", err)
	}
	syncMu.Unlock()

	if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
		log.Fatalf("create socket dir: %v", err)
	}
	_ = os.Remove(sockPath)

	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		log.Fatalf("listen %s: %v", sockPath, err)
	}
	defer func() {
		_ = ln.Close()
		_ = os.Remove(sockPath)
	}()
	if err := os.Chmod(sockPath, 0o600); err != nil {
		log.Fatalf("chmod socket: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":         "ok",
			"service":        "apiary-egressd",
			"mihomo_running": egressMgr.MihomoRunning(),
		})
	})
	mux.HandleFunc("/sync", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		syncMu.Lock()
		err := egressMgr.SyncShards(r.Context())
		running := egressMgr.MihomoRunning()
		syncMu.Unlock()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"ok":    false,
				"error": err.Error(),
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":             true,
			"mihomo_running": running,
		})
	})

	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	shutdownDone := make(chan struct{})
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		close(shutdownDone)
	}()

	log.Printf("apiary-egressd listening on unix://%s (db=%s)", sockPath, dbPath)
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		log.Fatalf("apiary-egressd serve failed: %v", err)
	}
	<-shutdownDone
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
