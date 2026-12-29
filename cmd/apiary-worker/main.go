package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/apiary-dev/apiary/internal/agybridge"
	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/grokbridge"
	"github.com/apiary-dev/apiary/internal/provider"
)

type workerRunner interface {
	Register(mux *http.ServeMux)
	Close()
}

// apiary-worker runs inside each unprivileged Hive Pod and dispatches to the configured
// subscription provider driver (claude_code, codex, grok, agy) over the pod-isolated network.
func main() {
	if len(os.Args) >= 2 && os.Args[1] == "--agy-tool-gate" {
		agybridge.RunToolGateArgs(os.Args[2:], os.Stdin, os.Stdout)
		return
	}
	sockPath := envOr("APIARY_WORKER_SOCK", "/run/apiary/worker.sock")
	if err := os.MkdirAll(filepath.Dir(sockPath), 0o700); err != nil {
		log.Fatalf("mkdir worker sock dir: %v", err)
	}
	_ = os.Remove(sockPath)

	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		log.Fatalf("listen %s: %v", sockPath, err)
	}
	_ = os.Chmod(sockPath, 0o660)
	defer func() {
		_ = ln.Close()
		_ = os.Remove(sockPath)
	}()

	prov := provider.ProviderName(strings.ToLower(strings.TrimSpace(envOr("APIARY_PROVIDER", string(provider.ProviderClaudeCode)))))
	autoProcs, autoRSS := claudebridge.DefaultProcessRoom()
	maxActive := min(2, autoProcs)
	if raw := os.Getenv("APIARY_MAX_ACTIVE"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil {
			maxActive = n
		}
	}
	maxParked, _ := strconv.Atoi(envOr("APIARY_MAX_PARKED", "16"))
	callbackAddr := envOr("APIARY_CALLBACK_ADDR", "127.0.0.1:17070")
	homeDir := envOr("HOME", "/home/dev")
	volumeDir := envOr("APIARY_VOLUME_DIR", "")

	var handler workerRunner
	switch prov {
	case provider.ProviderCodex:
		if volumeDir == "" {
			volumeDir = envOr("CODEX_HOME", filepath.Join(homeDir, ".codex"))
		}
		handler = codexbridge.NewWorkerHandler(codexbridge.Config{
			AccountID:      os.Getenv("APIARY_ACCOUNT_ID"),
			InstallationID: envOr("APIARY_INSTALLATION_ID", os.Getenv("container_uuid")),
			VolumeDir:      volumeDir,
			IssuerURL:      os.Getenv("APIARY_CODEX_ISSUER"),
			CodexBaseURL:   os.Getenv("APIARY_CODEX_BASE_URL"),
			ClientKind:     os.Getenv("APIARY_CODEX_CLIENT"),
		})
	case provider.ProviderGrok:
		if volumeDir == "" {
			volumeDir = envOr("GROK_HOME", filepath.Join(homeDir, ".grok"))
		}
		handler = grokbridge.NewWorkerHandler(grokbridge.Config{
			AccountID:      os.Getenv("APIARY_ACCOUNT_ID"),
			InstallationID: envOr("APIARY_INSTALLATION_ID", os.Getenv("container_uuid")),
			VolumeDir:      volumeDir,
			GrokBin:        os.Getenv("APIARY_GROK_BIN"),
			BaseURL:        os.Getenv("APIARY_GROK_BASE_URL"),
		})
	case provider.ProviderAgy:
		if volumeDir == "" {
			volumeDir = filepath.Join(homeDir, ".agy-home")
		}
		handler = agybridge.NewWorkerHandler(agybridge.Config{
			AgyBin:  os.Getenv("APIARY_AGY_BIN"),
			HomeDir: volumeDir,
			Identity: agybridge.DeviceIdentity{
				Hostname:      os.Getenv("APIARY_HOSTNAME"),
				ContainerUUID: envOr("APIARY_INSTALLATION_ID", os.Getenv("container_uuid")),
				Timezone:      os.Getenv("TZ"),
				Lang:          os.Getenv("LANG"),
			},
			MaxActive: maxActive,
		})
	default:
		handler = claudebridge.NewWorkerHandler(claudebridge.WorkerConfig{
			ClaudeBin:      os.Getenv("APIARY_CLAUDE_BIN"),
			MCPHelperBin:   envOr("APIARY_MCP_HELPER_BIN", "/usr/local/bin/apiary-mcp-helper"),
			DefaultMode:    claudebridge.ModeInteractiveTUI,
			MaxActive:      maxActive,
			MaxParked:      maxParked,
			MaxProcesses:   autoProcs,
			RSSBudgetBytes: autoRSS,
			CallbackBase:   "http://" + callbackAddr,
		})
	}

	mux := http.NewServeMux()
	handler.Register(mux)

	// Container-local loopback listener for pod-internal apiary-mcp-helper callbacks.
	cbLn, err := net.Listen("tcp", callbackAddr)
	if err != nil {
		log.Printf("warning: loopback mcp callback listener on %s unavailable: %v", callbackAddr, err)
	} else {
		defer cbLn.Close()
		cbSrv := &http.Server{Handler: mux, ReadHeaderTimeout: 15 * time.Second}
		go func() {
			if err := cbSrv.Serve(cbLn); err != nil && err != http.ErrServerClosed {
				log.Printf("mcp callback server error: %v", err)
			}
		}()
		defer func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = cbSrv.Shutdown(ctx)
		}()
	}
	// Register handler.Close() AFTER cbSrv.Shutdown defer so LIFO executes handler.Close() FIRST.
	defer handler.Close()

	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 15 * time.Second}
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		handler.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	log.Printf("apiary-worker listening on unix://%s (provider=%s uid=%d)", sockPath, prov, os.Getuid())
	if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
		log.Fatalf("apiary-worker failed: %v", err)
	}
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
