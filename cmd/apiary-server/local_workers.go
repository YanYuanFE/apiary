package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/agybridge"
	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/grokbridge"
	"github.com/apiary-dev/apiary/internal/provider"
)

type localWorkerSpec struct {
	AccountID  string
	Provider   provider.ProviderName
	VolumeDir  string
	SockPath   string
	ProxyURL   string
	RuntimeBin string
}

type localWorkerRunner interface {
	Register(mux *http.ServeMux)
	Close()
}

type localWorkerInstance struct {
	spec    localWorkerSpec
	handler localWorkerRunner
	srv     *http.Server
	ln      net.Listener
	done    chan struct{}
}

// localWorkerManager runs non-Claude providers (codex, grok, agy) directly in-process inside
// apiary-server without Docker containers or netd virtual networks, matching Magpie's architecture.
// Each active account exposes the exact same per-account Unix socket contract so Gateway and Probe
// dispatch seamlessly across both containerized (claude_code) and in-process hives.
type localWorkerManager struct {
	mu      sync.Mutex
	workers map[string]*localWorkerInstance
}

func newLocalWorkerManager() *localWorkerManager {
	return &localWorkerManager{
		workers: make(map[string]*localWorkerInstance),
	}
}

func (m *localWorkerManager) IsRunning(accountID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.workers[accountID]
	return ok
}

func (m *localWorkerManager) RunningAccountIDs() map[string]bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]bool, len(m.workers))
	for id := range m.workers {
		out[id] = true
	}
	return out
}

func (m *localWorkerManager) Start(spec localWorkerSpec) error {
	if spec.AccountID == "" || spec.SockPath == "" || spec.VolumeDir == "" {
		return errors.New("invalid local worker spec")
	}
	m.mu.Lock()
	if existing, ok := m.workers[spec.AccountID]; ok {
		if existing.spec == spec {
			m.mu.Unlock()
			return nil
		}
		delete(m.workers, spec.AccountID)
		m.mu.Unlock()
		stopLocalWorkerInstance(existing)
	} else {
		m.mu.Unlock()
	}

	httpCli, err := buildProxyHTTPClient(spec.ProxyURL)
	if err != nil {
		return fmt.Errorf("invalid proxy url for local worker: %w", err)
	}

	var handler localWorkerRunner
	switch spec.Provider {
	case provider.ProviderCodex:
		handler = codexbridge.NewWorkerHandler(codexbridge.Config{
			VolumeDir:    spec.VolumeDir,
			IssuerURL:    os.Getenv("APIARY_CODEX_ISSUER"),
			CodexBaseURL: os.Getenv("APIARY_CODEX_BASE_URL"),
			ClientKind:   os.Getenv("APIARY_CODEX_CLIENT"),
			HTTPClient:   httpCli,
		})
	case provider.ProviderGrok:
		handler = grokbridge.NewWorkerHandler(grokbridge.Config{
			VolumeDir:  spec.VolumeDir,
			GrokBin:    spec.RuntimeBin,
			BaseURL:    os.Getenv("APIARY_GROK_BASE_URL"),
			HTTPClient: httpCli,
		})
	case provider.ProviderAgy:
		if strings.TrimSpace(spec.RuntimeBin) == "" {
			return errors.New("未找到宿主机 agy CLI，请先安装 agy 或在「CLI 运行时」页面同步宿主机 agy")
		}
		// Host Gateway enforces live hot-reloadable per-account concurrency (0..20);
		// keep the in-process semaphore wide so PATCH /concurrency takes effect immediately.
		handler = agybridge.NewWorkerHandler(agybridge.Config{
			AgyBin:    spec.RuntimeBin,
			HomeDir:   spec.VolumeDir,
			ProxyURL:  spec.ProxyURL,
			MaxActive: 20,
		})
	default:
		return fmt.Errorf("provider %s does not support in-process worker", spec.Provider)
	}

	if err := os.MkdirAll(spec.VolumeDir, 0o770); err != nil {
		handler.Close()
		return err
	}
	if err := os.MkdirAll(filepath.Dir(spec.SockPath), 0o770); err != nil {
		handler.Close()
		return err
	}
	_ = os.Remove(spec.SockPath)

	ln, err := net.Listen("unix", spec.SockPath)
	if err != nil {
		handler.Close()
		return fmt.Errorf("listen local worker socket %s: %w", spec.SockPath, err)
	}
	_ = os.Chmod(spec.SockPath, 0o660)

	mux := http.NewServeMux()
	handler.Register(mux)
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 15 * time.Second,
	}

	inst := &localWorkerInstance{
		spec:    spec,
		handler: handler,
		srv:     srv,
		ln:      ln,
		done:    make(chan struct{}),
	}

	go func() {
		defer close(inst.done)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("local worker %s (%s) exited: %v", spec.AccountID, spec.Provider, err)
		}
	}()

	m.mu.Lock()
	if prev, exists := m.workers[spec.AccountID]; exists {
		m.workers[spec.AccountID] = inst
		m.mu.Unlock()
		stopLocalWorkerInstance(prev)
	} else {
		m.workers[spec.AccountID] = inst
		m.mu.Unlock()
	}
	return nil
}

func (m *localWorkerManager) Stop(accountID string) {
	m.mu.Lock()
	inst, ok := m.workers[accountID]
	if ok {
		delete(m.workers, accountID)
	}
	m.mu.Unlock()
	if ok {
		stopLocalWorkerInstance(inst)
	}
}

func (m *localWorkerManager) CloseAll() {
	m.mu.Lock()
	all := make([]*localWorkerInstance, 0, len(m.workers))
	for id, inst := range m.workers {
		all = append(all, inst)
		delete(m.workers, id)
	}
	m.mu.Unlock()
	for _, inst := range all {
		stopLocalWorkerInstance(inst)
	}
}

func stopLocalWorkerInstance(inst *localWorkerInstance) {
	if inst == nil {
		return
	}
	inst.handler.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = inst.srv.Shutdown(ctx)
	_ = inst.ln.Close()
	select {
	case <-inst.done:
	case <-time.After(2 * time.Second):
	}
	_ = os.Remove(inst.spec.SockPath)
}

func buildProxyHTTPClient(proxyURL string) (*http.Client, error) {
	p := strings.TrimSpace(proxyURL)
	if p == "" {
		return nil, nil
	}
	u, err := url.Parse(p)
	if err != nil {
		return nil, err
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = http.ProxyURL(u)
	return &http.Client{Transport: tr}, nil
}
