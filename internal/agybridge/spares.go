package agybridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/creack/pty"
)

const (
	maxAgySpares    = 3
	agySpareIdleTTL = 15 * time.Minute
)

// agyLiveTerminal owns a running `agy` PTY process, its temp workspace, and optional MCP server.
// It can be pre-warmed or retained in the spares pool across turns to eliminate cold-start latency
// (matching Magpie agy-tui's launch + spares).
type agyLiveTerminal struct {
	workDir    string
	ptmx       *os.File
	cmd        *exec.Cmd
	mcpSrv     *agyMCPServer
	exitedCh       chan error
	screenMu          *sync.Mutex
	screenBuf         *strings.Builder
	drawnAt           time.Time
	retryingScreen    bool
	retryingSince     time.Time
	nonRetryBusySince time.Time
	redraw            chan struct{}
	logsBefore     *agyLogs
	convID         string
	dbPath         string
	knownDBs       map[string]bool
	pdfDir         string

	bootDone      chan struct{}
	bootScreenErr *agyScreenError
	bootErr       error
	bootErrCode   string
	bootStatus    int
	alive       atomic.Bool
	cleanupOnce sync.Once
	cancelBoot  context.CancelFunc
}

func (t *agyLiveTerminal) cleanup() {
	if t == nil {
		return
	}
	t.cleanupOnce.Do(func() {
		t.alive.Store(false)
		if t.cancelBoot != nil {
			t.cancelBoot()
		}
		if t.mcpSrv != nil {
			t.mcpSrv.Close()
		}
		if t.ptmx != nil {
			_ = t.ptmx.Close()
		}
		if t.cmd != nil && t.cmd.Process != nil {
			// Kill the PTY session process group so helper subprocesses exit too.
			if pid := t.cmd.Process.Pid; pid > 0 {
				_ = syscall.Kill(-pid, syscall.SIGKILL)
			}
			_ = t.cmd.Process.Kill()
			_ = t.cmd.Wait()
		}
		if t.workDir != "" {
			_ = os.RemoveAll(t.workDir)
		}
	})
}

type agySpareEntry struct {
	key   string
	term  *agyLiveTerminal
	timer *time.Timer
}

type agySparePool struct {
	launches sync.WaitGroup
	mu       sync.Mutex
	closed   bool
	entries  map[string]*agySpareEntry
	retiring map[*agyLiveTerminal]bool
	order    []string // FIFO eviction order
}

func agySparesDisabled() bool {
	return strings.TrimSpace(os.Getenv("AGY_TUI_SPARES")) == "0"
}

func agyToolsHash(tools []agyMCPTool) string {
	if len(tools) == 0 {
		return ""
	}
	b, _ := json.Marshal(tools)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

func agySpareKey(agyModel, toolsHash, convID, scopeKey string) string {
	raw := agyModel + "\x00" + toolsHash + "\x00" + convID + "\x00" + scopeKey
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:16])
}

func (p *agySparePool) take(ctx context.Context, key string) *agyLiveTerminal {
	p.mu.Lock()
	if p.closed || p.entries == nil {
		p.mu.Unlock()
		return nil
	}
	entry, ok := p.entries[key]
	if !ok {
		p.mu.Unlock()
		return nil
	}
	delete(p.entries, key)
	p.removeOrderLocked(key)
	if entry.timer != nil {
		entry.timer.Stop()
	}
	p.mu.Unlock()

	select {
	case <-entry.term.bootDone:
	case <-ctx.Done():
		// Caller cancelled while waiting for spare boot; clean up the spare.
		entry.term.cleanup()
		return nil
	}
	if entry.term.bootErr != nil || !entry.term.alive.Load() {
		entry.term.cleanup()
		return nil
	}
	return entry.term
}

func (p *agySparePool) put(key string, term *agyLiveTerminal) bool {
	if term == nil || agySparesDisabled() {
		return false
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return false
	}
	if p.entries == nil {
		p.entries = make(map[string]*agySpareEntry)
	}
	if _, exists := p.entries[key]; exists {
		p.mu.Unlock()
		return false
	}
	var evicted []*agyLiveTerminal
	for len(p.entries) >= maxAgySpares && len(p.order) > 0 {
		oldKey := p.order[0]
		p.order = p.order[1:]
		if old, ok := p.entries[oldKey]; ok {
			delete(p.entries, oldKey)
			if old.timer != nil {
				old.timer.Stop()
			}
			p.markRetiring(old.term)
			evicted = append(evicted, old.term)
		}
	}
	entry := &agySpareEntry{key: key, term: term}
	entry.timer = time.AfterFunc(agySpareIdleTTL, func() {
		p.drop(key, term)
	})
	p.entries[key] = entry
	p.order = append(p.order, key)
	p.mu.Unlock()

	for _, old := range evicted {
		go p.retire(old)
	}
	return true
}

func (p *agySparePool) drop(key string, expected *agyLiveTerminal) {
	p.mu.Lock()
	if p.entries == nil {
		p.mu.Unlock()
		return
	}
	entry, ok := p.entries[key]
	if !ok || (expected != nil && entry.term != expected) {
		p.mu.Unlock()
		return
	}
	delete(p.entries, key)
	p.removeOrderLocked(key)
	if entry.timer != nil {
		entry.timer.Stop()
	}
	p.markRetiring(entry.term)
	p.mu.Unlock()
	p.retire(entry.term)
}

func (p *agySparePool) closeAll() {
	p.mu.Lock()
	p.closed = true
	var toClose []*agyLiveTerminal
	for term := range p.retiring {
		toClose = append(toClose, term)
	}
	for _, entry := range p.entries {
		if entry.timer != nil {
			entry.timer.Stop()
		}
		toClose = append(toClose, entry.term)
	}
	p.entries = nil
	p.order = nil
	p.mu.Unlock()

	for _, term := range toClose {
		term.cleanup()
	}
	p.launches.Wait()
}

func (p *agySparePool) removeOrderLocked(key string) {
	for i, k := range p.order {
		if k == key {
			p.order = append(p.order[:i], p.order[i+1:]...)
			return
		}
	}
}

// allocateAgyWorkDir reuses preferWorkDir when it is a safe, currently-unused temp folder
// from an earlier turn of the same conversation (preserving agy's prompt cache, Magpie folderAt),
// otherwise allocates a fresh temp directory.
func allocateAgyWorkDir(preferWorkDir string) (string, error) {
	if preferWorkDir != "" {
		tmpRoot := filepath.Clean(os.TempDir())
		cleaned := filepath.Clean(preferWorkDir)
		base := filepath.Base(cleaned)
		validPrefix := strings.HasPrefix(base, "ws-") || strings.HasPrefix(base, "apiary-agy-turn-")
		if filepath.Dir(cleaned) == tmpRoot && validPrefix && !strings.Contains(base, "..") {
			if err := os.Mkdir(cleaned, 0o700); err == nil {
				return cleaned, nil
			}
		}
	}
	return os.MkdirTemp("", "ws-*")
}

// launchAgyTerminal spawns a fresh `agy` PTY process and asynchronously waits for it to reach
// `? for shortcuts` + experiments settle, signaling term.bootDone when ready or failed.
func (h *WorkerHandler) launchAgyTerminal(agyModel, convID, preferWorkDir string, parsedTools []agyMCPTool, readPdf bool) (*agyLiveTerminal, error) {
	workDir, err := allocateAgyWorkDir(preferWorkDir)
	if err != nil {
		return nil, fmt.Errorf("tempdir_error: %w", err)
	}

	if err := SettleHome(h.cfg.HomeDir); err != nil {
		_ = os.RemoveAll(workDir)
		return nil, fmt.Errorf("settle_home_error: %w", err)
	}
	pdfDir := ""
	if readPdf {
		pdfDir = filepath.Join(workDir, "attachments")
		if err := os.MkdirAll(pdfDir, 0o700); err != nil {
			_ = os.RemoveAll(workDir)
			return nil, fmt.Errorf("pdf_dir_error: %w", err)
		}
	}
	hasTools := len(parsedTools) > 0
	ownHome := ""
	if hasTools {
		ownHome = filepath.Join(workDir, ".h")
	}
	settingsJSON, err := WriteDefaultAgentFilesWithPDF(workDir, h.cfg.HomeDir, ownHome, hasTools, pdfDir)
	if err != nil {
		_ = os.RemoveAll(workDir)
		return nil, fmt.Errorf("workspace_setup_error: %w", err)
	}

	var mcpSrv *agyMCPServer
	if hasTools {
		mcpSrv, err = newAgyMCPServer(parsedTools)
		if err != nil {
			_ = os.RemoveAll(workDir)
			return nil, fmt.Errorf("mcp_bridge_error: %w", err)
		}
	}

	// Ensure per-account XDG dirs, machine-id, and installation_id exist BEFORE
	// prepareIsolatedTurnHome scans HomeDir to build symlinks.
	_, _ = EnsureDeviceIdentity(h.cfg.HomeDir, h.cfg.Identity)

	// Only isolate HOME for tool turns (matching Magpie sessionHome); tool-free turns
	// run directly under the account's stable HOME so appDataDir does not churn every turn.
	turnHome := h.cfg.HomeDir
	if mcpSrv != nil {
		turnHome, err = prepareIsolatedTurnHome(h.cfg.HomeDir, workDir, mcpSrv.url, parsedTools)
		if err != nil {
			mcpSrv.Close()
			_ = os.RemoveAll(workDir)
			return nil, fmt.Errorf("mcp_config_error: %w", err)
		}
	}

	var dbPath string
	var knownDBs map[string]bool
	if convID != "" {
		dbPath = ConversationDBPath(h.cfg.HomeDir, convID)
	} else {
		knownDBs = SnapshotConversationDBs(h.cfg.HomeDir)
	}

	args := []string{"--settings", settingsJSON}
	if h.supportsNoDefaultCustomizations() {
		args = append(args, "--include-default-customizations=false")
	}
	args = append(args, "--model", agyModel)
	if convID != "" {
		args = append(args, "--conversation", convID)
	}

	logsBefore := snapshotAgyLogs(h.cfg.HomeDir)
	cmd := agyCommand(context.Background(), h.cfg.AgyBin, h.cfg.HomeDir, h.cfg.Identity, args...)
	cmd.Dir = workDir
	env := AgyEnvWithIdentity(turnHome, os.Environ(), h.cfg.Identity)
	if p := strings.TrimSpace(h.cfg.ProxyURL); p != "" {
		env = append(env, "HTTP_PROXY="+p, "HTTPS_PROXY="+p, "ALL_PROXY="+p, "http_proxy="+p, "https_proxy="+p, "all_proxy="+p)
	}
	cmd.Env = env

	ptmx, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: 50, Cols: 200})
	if err != nil {
		if mcpSrv != nil {
			mcpSrv.Close()
		}
		_ = os.RemoveAll(workDir)
		return nil, fmt.Errorf("agy_pty_start_error: %w", err)
	}

	bootCtx, cancelBoot := context.WithTimeout(context.Background(), h.cfg.StartWait)
	term := &agyLiveTerminal{
		workDir:    workDir,
		ptmx:       ptmx,
		cmd:        cmd,
		mcpSrv:     mcpSrv,
		exitedCh:   make(chan error, 1),
		screenMu:   &sync.Mutex{},
		screenBuf:  &strings.Builder{},
		redraw:     make(chan struct{}, 1),
		logsBefore: logsBefore,
		convID:     convID,
		dbPath:     dbPath,
		knownDBs:   knownDBs,
		pdfDir:     pdfDir,
		bootDone:   make(chan struct{}),
		cancelBoot: cancelBoot,
	}
	term.alive.Store(true)

	go term.readScreen()
	go term.waitForPrompt(bootCtx, h.cfg.HomeDir, len(parsedTools) > 0, readPdf)

	return term, nil
}

// prewarmFreshSpare asynchronously launches a spare `agy` PTY for the next fresh request with
// the same (model, tools) so it skips cold-start latency (matching Magpie startTurn -> leaveSpare).
func (h *WorkerHandler) prewarmFreshSpare(agyModel string, parsedTools []agyMCPTool, toolsHash string) {
	if agySparesDisabled() {
		return
	}
	key := agySpareKey(agyModel, toolsHash, "", "")
	h.spares.mu.Lock()
	skip := h.spares.closed || (h.spares.entries != nil && h.spares.entries[key] != nil)
	if skip {
		h.spares.mu.Unlock()
		return
	}
	h.spares.launches.Add(1)
	h.spares.mu.Unlock()
	defer h.spares.launches.Done()
	term, err := h.launchAgyTerminal(agyModel, "", "", parsedTools, false)
	if err != nil {
		return
	}
	if !h.spares.put(key, term) {
		term.cleanup()
	}
}

// A checkpoint must not be restored beneath a live SQLite connection.
func (p *agySparePool) dropConversation(id string) {
	p.mu.Lock()
	var old []*agyLiveTerminal
	for term := range p.retiring {
		if term.convID == id {
			old = append(old, term)
		}
	}
	for k, s := range p.entries {
		if s.term.convID != id {
			continue
		}
		delete(p.entries, k)
		p.removeOrderLocked(k)
		if s.timer != nil {
			s.timer.Stop()
		}
		old = append(old, s.term)
	}
	p.mu.Unlock()
	for _, term := range old {
		term.cleanup()
	}
}

// Caller holds p.mu. A checkpoint restore must be able to find a spare
// until the old process has actually closed its SQLite connection.
func (p *agySparePool) markRetiring(t *agyLiveTerminal) {
	if p.retiring == nil {
		p.retiring = map[*agyLiveTerminal]bool{}
	}
	p.retiring[t] = true
}
func (p *agySparePool) activeConvIDs() map[string]bool {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.entries) == 0 && len(p.retiring) == 0 {
		return nil
	}
	ids := make(map[string]bool, len(p.entries)+len(p.retiring))
	for _, s := range p.entries {
		if s.term != nil && s.term.convID != "" {
			ids[s.term.convID] = true
		}
	}
	for term := range p.retiring {
		if term != nil && term.convID != "" {
			ids[term.convID] = true
		}
	}
	return ids
}

func (p *agySparePool) retire(t *agyLiveTerminal) {
	t.cleanup()
	p.mu.Lock()
	delete(p.retiring, t)
	p.mu.Unlock()
}
