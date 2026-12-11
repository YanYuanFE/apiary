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
	"time"

	"github.com/creack/pty"
)

const (
	maxAgySpares    = 3
	agySpareIdleTTL = 5 * time.Minute
)

// agyLiveTerminal owns a running `agy` PTY process, its temp workspace, and optional MCP server.
// It can be pre-warmed or retained in the spares pool across turns to eliminate cold-start latency
// (matching Magpie agy-tui's launch + spares).
type agyLiveTerminal struct {
	workDir     string
	ptmx        *os.File
	cmd         *exec.Cmd
	mcpSrv      *agyMCPServer
	exitedCh    chan error
	screenMu    *sync.Mutex
	screenBuf   *strings.Builder
	readyCh      chan struct{}
	bootNoticeCh chan *agyScreenError
	logsBefore   map[string]bool
	convID      string
	dbPath      string
	knownDBs    map[string]bool

	bootDone    chan struct{}
	bootErr     error
	bootErrCode string
	bootStatus  int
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
			_ = t.cmd.Process.Kill()
			_, _ = t.cmd.Process.Wait()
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
	mu      sync.Mutex
	closed  bool
	entries map[string]*agySpareEntry
	order   []string // FIFO eviction order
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
		go old.cleanup()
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
	p.mu.Unlock()
	entry.term.cleanup()
}

func (p *agySparePool) closeAll() {
	p.mu.Lock()
	p.closed = true
	var toClose []*agyLiveTerminal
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
		if filepath.Dir(cleaned) == tmpRoot && strings.HasPrefix(base, "apiary-agy-turn-") && !strings.Contains(base, "..") {
			if err := os.Mkdir(cleaned, 0o700); err == nil {
				return cleaned, nil
			}
		}
	}
	return os.MkdirTemp("", "apiary-agy-turn-*")
}

// launchAgyTerminal spawns a fresh `agy` PTY process and asynchronously waits for it to reach
// `? for shortcuts` + experiments settle, signaling term.bootDone when ready or failed.
func (h *WorkerHandler) launchAgyTerminal(agyModel, convID, preferWorkDir string, parsedTools []agyMCPTool) (*agyLiveTerminal, error) {
	workDir, err := allocateAgyWorkDir(preferWorkDir)
	if err != nil {
		return nil, fmt.Errorf("tempdir_error: %w", err)
	}

	if err := SettleHome(h.cfg.HomeDir); err != nil {
		_ = os.RemoveAll(workDir)
		return nil, fmt.Errorf("settle_home_error: %w", err)
	}
	settingsJSON, err := WriteDefaultAgentFiles(workDir, h.cfg.HomeDir, len(parsedTools) > 0)
	if err != nil {
		_ = os.RemoveAll(workDir)
		return nil, fmt.Errorf("workspace_setup_error: %w", err)
	}

	var mcpSrv *agyMCPServer
	if len(parsedTools) > 0 {
		mcpSrv, err = newAgyMCPServer(parsedTools)
		if err != nil {
			_ = os.RemoveAll(workDir)
			return nil, fmt.Errorf("mcp_bridge_error: %w", err)
		}
	}

	var turnHome string
	if mcpSrv != nil {
		turnHome, err = prepareIsolatedTurnHome(h.cfg.HomeDir, workDir, mcpSrv.url)
	} else {
		turnHome, err = prepareIsolatedTurnHome(h.cfg.HomeDir, workDir, "")
	}
	if err != nil {
		if mcpSrv != nil {
			mcpSrv.Close()
		}
		_ = os.RemoveAll(workDir)
		return nil, fmt.Errorf("mcp_config_error: %w", err)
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
	cmd := exec.CommandContext(context.Background(), h.cfg.AgyBin, args...)
	cmd.Dir = workDir
	env := AgyEnv(turnHome, os.Environ())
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
		readyCh:      make(chan struct{}, 1),
		bootNoticeCh: make(chan *agyScreenError, 1),
		logsBefore:   logsBefore,
		convID:     convID,
		dbPath:     dbPath,
		knownDBs:   knownDBs,
		bootDone:   make(chan struct{}),
		cancelBoot: cancelBoot,
	}
	term.alive.Store(true)

	// PTY reader goroutine: answers terminal capability queries, auto-accepts isolated folder trust,
	// and signals readiness when ANSI-stripped output contains `? for shortcuts`.
	go func() {
		buf := make([]byte, 8192)
		readySent := false
		trustConfirmed := false
		for {
			n, rerr := ptmx.Read(buf)
			if n > 0 {
				chunk := string(buf[:n])
				answerTerminalQueries(ptmx, chunk)
				term.screenMu.Lock()
				term.screenBuf.WriteString(chunk)
				if term.screenBuf.Len() > 64<<10 {
					s := term.screenBuf.String()
					term.screenBuf.Reset()
					term.screenBuf.WriteString(s[len(s)-(32<<10):])
				}
				cur := term.screenBuf.String()
				term.screenMu.Unlock()
				if !readySent {
					clean := stripAgyANSI(cur)
					if !trustConfirmed && detectAgyPromptKind(cur) == "trust" {
						trustConfirmed = true
						_, _ = ptmx.Write([]byte("\r"))
					}
					if strings.Contains(clean, readyMarker) {
						readySent = true
						select {
						case term.readyCh <- struct{}{}:
						default:
						}
					} else if se := detectAgyStartupRefusal(cur); se != nil {
						readySent = true
						select {
						case term.bootNoticeCh <- se:
						default:
						}
					}
				}
			}
			if rerr != nil {
				term.alive.Store(false)
				term.exitedCh <- rerr
				return
			}
		}
	}()

	// Boot watcher goroutine: waits for readyCh + bounded experiments settle, then closes bootDone.
	go func() {
		defer close(term.bootDone)
		defer cancelBoot()
		logPoll := time.NewTicker(500 * time.Millisecond)
		defer logPoll.Stop()
		for {
			select {
			case <-term.readyCh:
				goto ready
			case se := <-term.bootNoticeCh:
				term.bootStatus = se.Status
				term.bootErrCode = se.ErrCode
				term.bootErr = fmt.Errorf("%s", se.Message)
				term.cleanup()
				return
			case <-logPoll.C:
				if se := detectAgyLogRefusal(h.cfg.HomeDir, term.workDir, term.logsBefore); se != nil {
					term.bootStatus = se.Status
					term.bootErrCode = se.ErrCode
					term.bootErr = fmt.Errorf("%s", se.Message)
					term.cleanup()
					return
				}
			case <-term.exitedCh:
				term.screenMu.Lock()
				raw := term.screenBuf.String()
				term.screenMu.Unlock()
				if se := detectAgyStartupRefusal(raw); se != nil {
					term.bootStatus = se.Status
					term.bootErrCode = se.ErrCode
					term.bootErr = fmt.Errorf("%s", se.Message)
					term.cleanup()
					return
				}
				if se := detectAgyLogRefusal(h.cfg.HomeDir, term.workDir, term.logsBefore); se != nil {
					term.bootStatus = se.Status
					term.bootErrCode = se.ErrCode
					term.bootErr = fmt.Errorf("%s", se.Message)
					term.cleanup()
					return
				}
				snippet := summarizePTYOutput(raw)
				msg := "agy exited before showing prompt"
				if snippet != "" {
					msg += ": " + snippet
				}
				term.bootStatus = 502
				term.bootErrCode = "agy_exited_early"
				term.bootErr = fmt.Errorf("%s", msg)
				term.cleanup()
				return
			case <-bootCtx.Done():
				term.screenMu.Lock()
				raw := term.screenBuf.String()
				term.screenMu.Unlock()
				if se := detectAgyStartupRefusal(raw); se != nil {
					term.bootStatus = se.Status
					term.bootErrCode = se.ErrCode
					term.bootErr = fmt.Errorf("%s", se.Message)
					term.cleanup()
					return
				}
				if se := detectAgyLogRefusal(h.cfg.HomeDir, term.workDir, term.logsBefore); se != nil {
					term.bootStatus = se.Status
					term.bootErrCode = se.ErrCode
					term.bootErr = fmt.Errorf("%s", se.Message)
					term.cleanup()
					return
				}
				snippet := summarizePTYOutput(raw)
				msg := "timed out waiting for agy TUI prompt"
				if snippet != "" {
					msg += ": " + snippet
				}
				term.bootStatus = 504
				term.bootErrCode = "agy_start_timeout"
				term.bootErr = fmt.Errorf("%s", msg)
				term.cleanup()
				return
			}
		}
	ready:
		if se := detectAgyLogRefusal(h.cfg.HomeDir, term.workDir, term.logsBefore); se != nil {
			term.bootStatus = se.Status
			term.bootErrCode = se.ErrCode
			term.bootErr = fmt.Errorf("%s", se.Message)
			term.cleanup()
			return
		}
		if len(term.logsBefore) > 0 {
			settleDeadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(settleDeadline) {
				if se := detectAgyLogRefusal(h.cfg.HomeDir, term.workDir, term.logsBefore); se != nil {
					term.bootStatus = se.Status
					term.bootErrCode = se.ErrCode
					term.bootErr = fmt.Errorf("%s", se.Message)
					term.cleanup()
					return
				}
				if agyExperimentsReady(h.cfg.HomeDir, term.workDir, term.logsBefore) {
					break
				}
				select {
				case <-bootCtx.Done():
					return
				case <-time.After(100 * time.Millisecond):
				}
			}
		}
	}()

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
	h.spares.mu.Unlock()
	if skip {
		return
	}
	term, err := h.launchAgyTerminal(agyModel, "", "", parsedTools)
	if err != nil {
		return
	}
	if !h.spares.put(key, term) {
		term.cleanup()
	}
}
