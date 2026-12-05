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
	"syscall"
	"time"

	"github.com/apiary-dev/apiary/internal/netstack"
)

// apiary-netd is the standalone host network isolation daemon.
// Decoupled from apiary-server so gateway upgrades never drop active Hive Pod networks.
func main() {
	sockPath := envOr("APIARY_NETD_SOCK", "./data/netd.sock")
	frameDir := envOr("APIARY_FRAME_DIR", filepath.Join(filepath.Dir(sockPath), "frames"))

	mgr, err := netstack.NewManager(frameDir)
	if err != nil {
		log.Fatalf("init netstack manager: %v", err)
	}
	defer mgr.CloseAll()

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
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": "apiary-netd"})
	})
	mux.HandleFunc("/hives", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			writeJSON(w, http.StatusOK, map[string]any{"items": mgr.List()})
		case http.MethodPost:
			var cfg netstack.HiveNetworkConfig
			if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			st, err := mgr.Create(cfg)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusCreated, st)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/hives/", func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, "/hives/")
		parts := strings.Split(strings.Trim(rest, "/"), "/")
		if len(parts) == 0 || parts[0] == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		id := parts[0]
		if len(parts) == 1 && r.Method == http.MethodDelete {
			mgr.Destroy(id)
			writeJSON(w, http.StatusOK, map[string]any{"deleted": id})
			return
		}
		if len(parts) == 2 && r.Method == http.MethodPost {
			switch parts[1] {
			case "open":
				if err := mgr.OpenGate(id); err != nil {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
					return
				}
				writeJSON(w, http.StatusOK, map[string]any{"id": id, "gate_open": true})
				return
			case "close":
				var body struct {
					Reason string `json:"reason"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				if body.Reason == "" {
					body.Reason = "closed via rpc"
				}
				if err := mgr.CloseGate(id, body.Reason); err != nil {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": err.Error()})
					return
				}
				writeJSON(w, http.StatusOK, map[string]any{"id": id, "gate_open": false, "reason": body.Reason})
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	})

	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	log.Printf("apiary-netd listening on unix://%s (frames=%s)", sockPath, frameDir)
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		log.Fatalf("apiary-netd failed: %v", err)
	}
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
