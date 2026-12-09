package claudebridge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/creack/pty"
)

var (
	ansiEscapeRe  = regexp.MustCompile(`\x1b\[[0-9;?]*[a-zA-Z]|\x1b\][^\x07]*\x07|\r`)
	tuiImageTagRe = regexp.MustCompile(`\[Image\s*#\d+\]`)
	errImageNotTaken = errors.New("claude interactive TUI did not recognize pasted image file path")
)

// ToolCallEvent is emitted when official Claude CLI invokes an MCP tool via apiary-mcp-helper
// and pauses waiting for the external API caller's tool_result.
type ToolCallEvent struct {
	CallID    string          `json:"call_id"`
	Name      string          `json:"name"`
	Arguments json.RawMessage `json:"arguments"`
}

// TurnResult captures the structured output of one turn (text, thinking, tool_use calls, usage, quota, or upstream API error).
type TurnResult struct {
	Text             string
	Thinking         string
	ThinkingSig      string
	RedactedThinking []string
	ToolCall         *ToolCallEvent  // first tool call (compat)
	ToolCalls        []ToolCallEvent // all parallel tool calls in this turn
	StopReason       string          // "end_turn" | "tool_use"
	Usage            UsageMetrics
	Quota            *UsageReport
	APIError         string
	APIStatus        int
}

type transcriptEvent struct {
	kind             string // "text" | "done" | "error"
	msgID            string
	text             string
	thinking         string
	thinkingSig      string
	redactedThinking []string
	usage            UsageMetrics
	errText          string
	errStatus        int
}

// TUISession owns one long-lived official Claude Code interactive PTY process (1x quota)
// running inside an isolated empty temp cwd, reading structured output from Claude's
// `.claude/projects/<escaped-cwd>/<uuid>.jsonl` transcript (never guessing via screen timers).
type TUISession struct {
	SessionID      string
	TranscriptUUID string
	Model          string
	Cwd            string
	TranscriptPath string
	TapLogPath     string
	GuardPath      string
	MCPConfigPath  string
	MCPReadyPath   string
	IsRealClaude   bool

	cmd        *exec.Cmd
	ptmx       *os.File
	ptyChunkCh chan string
	txEventCh  chan transcriptEvent
	tapEventCh chan tapEvent
	toolCallCh chan ToolCallEvent
	done       chan struct{}

	screenMu     sync.Mutex
	screenBuf    []byte
	screenSignal chan struct{}

	txMu      sync.Mutex
	txOffset  int64
	tapMu     sync.Mutex
	tapOffset int64

	mu             sync.Mutex
	turnMu         sync.Mutex
	onThinking     func(string)
	onSignature    func(string)
	turnsSent      int
	busyTurns      int
	acceptingTools bool
	waitingTurn    atomic.Bool
	parkedAt       atomic.Int64 // UnixNano when parked waiting for external tool_result (0 = not parked)
	activeLease    *ActiveLease
	lastUsed       time.Time
	closed         bool
}

// newUUIDv4 generates an RFC 4122 v4 UUID accepted by `claude --session-id`.
func newUUIDv4() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func escapeClaudeProjectDir(cwd string) string {
	var b strings.Builder
	for _, r := range filepath.Clean(cwd) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}

func claudeConfigDirFromEnv() string {
	if d := strings.TrimSpace(os.Getenv("CLAUDE_CONFIG_DIR")); d != "" {
		return d
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".claude")
}

// WriteMCPConfig stages callback.url, tools.json, mcp.ready path, and mcp.json inside cwd with 0600 permissions.
func WriteMCPConfig(cwd, mcpHelperBin, callbackURL string, tools []mcpTool) (mcpPath, readyPath string, err error) {
	if tools == nil {
		tools = []mcpTool{}
	}
	cbFile := filepath.Join(cwd, "callback.url")
	if err := os.WriteFile(cbFile, []byte(callbackURL), 0o600); err != nil {
		return "", "", fmt.Errorf("write callback.url: %w", err)
	}
	toolsBytes, err := json.Marshal(tools)
	if err != nil {
		return "", "", err
	}
	toolsFile := filepath.Join(cwd, "tools.json")
	if err := os.WriteFile(toolsFile, toolsBytes, 0o600); err != nil {
		return "", "", fmt.Errorf("write tools.json: %w", err)
	}
	readyPath = filepath.Join(cwd, "mcp.ready")
	mcpCfg := map[string]any{
		"mcpServers": map[string]any{
			"apiary_tools": map[string]any{
				"command": mcpHelperBin,
				"args":    []string{cbFile, toolsFile, readyPath},
			},
		},
	}
	cfgBytes, err := json.Marshal(mcpCfg)
	if err != nil {
		return "", "", err
	}
	mcpPath = filepath.Join(cwd, "mcp.json")
	if err := os.WriteFile(mcpPath, cfgBytes, 0o600); err != nil {
		return "", "", fmt.Errorf("write mcp.json: %w", err)
	}
	return mcpPath, readyPath, nil
}

// StartTUISession launches an interactive Claude Code PTY session in a fresh empty cwd.
func StartTUISession(claudeBin, mcpHelperBin, callbackBase, sessionID, model string, tools []mcpTool) (*TUISession, error) {
	cwd, err := os.MkdirTemp("", "apiary-tui-*")
	if err != nil {
		return nil, err
	}
	// Resolve symlinks (e.g. /var -> /private/var on macOS) so project transcript path matches Claude Code's realpath.
	if realCwd, rerr := filepath.EvalSymlinks(cwd); rerr == nil && realCwd != "" {
		cwd = realCwd
	}

	var mcpPath, readyPath string
	if mcpHelperBin != "" && callbackBase != "" && len(tools) > 0 {
		cbURL := strings.TrimRight(callbackBase, "/") + "/_internal/mcp-call?session_id=" + sessionID
		mcpPath, readyPath, err = WriteMCPConfig(cwd, mcpHelperBin, cbURL, tools)
		if err != nil {
			_ = os.RemoveAll(cwd)
			return nil, err
		}
	}

	isReal := false
	if st, serr := os.Stat(claudeBin); serr == nil && st.Size() > (1<<20) {
		isReal = true
	} else if os.Getenv("APIARY_FORCE_TRANSCRIPT_TUI") == "1" {
		isReal = true
	}

	txUUID := newUUIDv4()
	args := BuildClaudeArgs(ModeInteractiveTUI, model, mcpPath)
	var tapScriptPath, tapLogPath, guardPath string
	if isReal {
		args = append(args, "--session-id", txUUID, "--settings", `{"showThinkingSummaries":true}`)
		if sp, lp, gp, terr := stageTapFiles(cwd); terr == nil {
			tapScriptPath, tapLogPath, guardPath = sp, lp, gp
		}
	}

	cfgDir := claudeConfigDirFromEnv()
	txPath := filepath.Join(cfgDir, "projects", escapeClaudeProjectDir(cwd), txUUID+".jsonl")

	cmd := exec.Command(claudeBin, args...)
	cmd.Dir = cwd
	env := append(cleanTUIEnv(), "TERM=xterm-256color")
	if tapScriptPath != "" && tapLogPath != "" {
		env = append(env,
			"APIARY_CLAUDE_TAP="+tapLogPath,
			"APIARY_CLAUDE_GUARD="+guardPath,
			"BUN_OPTIONS=--preload="+tapScriptPath,
		)
	}
	cmd.Env = env

	ptmx, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: 40, Cols: 160})
	if err != nil {
		_ = os.RemoveAll(cwd)
		return nil, fmt.Errorf("start claudetui pty: %w", err)
	}

	s := &TUISession{
		SessionID:      sessionID,
		TranscriptUUID: txUUID,
		Model:          model,
		Cwd:            cwd,
		TranscriptPath: txPath,
		TapLogPath:     tapLogPath,
		GuardPath:      guardPath,
		MCPConfigPath:  mcpPath,
		MCPReadyPath:   readyPath,
		IsRealClaude:   isReal,
		cmd:            cmd,
		ptmx:           ptmx,
		ptyChunkCh:     make(chan string, 256),
		txEventCh:      make(chan transcriptEvent, 256),
		tapEventCh:     make(chan tapEvent, 4096),
		toolCallCh:     make(chan ToolCallEvent, 16),
		done:           make(chan struct{}),
		screenSignal:   make(chan struct{}, 1),
		lastUsed:       time.Now(),
	}

	go s.readPTYLoop()
	if isReal {
		go s.tailTranscriptLoop()
		if tapLogPath != "" {
			go s.tailTapLoop()
		}
		if err := s.waitReady(30 * time.Second); err != nil {
			s.Close()
			return nil, err
		}
	}
	return s, nil
}

// cleanTUIEnv strips parent Claude session markers (which suppress transcript writing!)
// and host management secrets, and injects CLAUDE_CODE_OAUTH_TOKEN when the isolated volume is setup-token backed.
func cleanTUIEnv() []string {
	var env []string
	for _, e := range filteredWorkerEnv() {
		k, _, _ := strings.Cut(e, "=")
		switch {
		case k == "CLAUDECODE", k == "CLAUDE_CODE_ENTRYPOINT", k == "CLAUDE_CODE_CHILD_SESSION",
			k == "CLAUDE_CODE_SESSION_ID", k == "CLAUDE_CODE_SESSION_ATTENDED", k == "CLAUDE_CODE_EXECPATH",
			k == "CLAUDE_PID", k == "CLAUDE_CODE_OAUTH_TOKEN", k == "TERM", k == "COLUMNS", k == "LINES",
			strings.HasPrefix(k, "CLAUDE_CODE_MESSAGING_"):
			continue
		}
		env = append(env, e)
	}
	if tok := readConfigDirSetupToken(claudeConfigDirFromEnv()); tok != "" {
		env = append(env, "CLAUDE_CODE_OAUTH_TOKEN="+tok)
	}
	return env
}

// readPTYLoop reads raw PTY output, answers Ink DSR/DA1 terminal queries immediately,
// maintains UTF-8 boundary continuity, and feeds fallback chunks for mock binaries.
func (s *TUISession) readPTYLoop() {
	defer close(s.done)
	defer close(s.ptyChunkCh)
	buf := make([]byte, 16<<10)
	var carry []byte
	for {
		n, err := s.ptmx.Read(buf)
		if n > 0 {
			d := buf[:n]
			// Answer Ink cursor position & primary device attributes queries so TUI never stalls.
			if bytes.Contains(d, []byte("\x1b[6n")) {
				_, _ = io.WriteString(s.ptmx, "\x1b[1;1R")
			}
			if bytes.Contains(d, []byte("\x1b[c")) || bytes.Contains(d, []byte("\x1b[0c")) {
				_, _ = io.WriteString(s.ptmx, "\x1b[?62;c")
			}

			s.screenMu.Lock()
			s.screenBuf = append(s.screenBuf, d...)
			if len(s.screenBuf) > 128<<10 {
				s.screenBuf = append([]byte(nil), s.screenBuf[len(s.screenBuf)-64<<10:]...)
			}
			s.screenMu.Unlock()
			select {
			case s.screenSignal <- struct{}{}:
			default:
			}

			if !s.IsRealClaude {
				combined := append(carry, d...)
				validEnd := len(combined)
				for validEnd > 0 && !utf8.Valid(combined[:validEnd]) {
					validEnd--
				}
				if validEnd > 0 {
					clean := stripANSI(string(combined[:validEnd]))
					carry = append([]byte(nil), combined[validEnd:]...)
					if clean != "" {
						s.ptyChunkCh <- clean
					}
				} else {
					carry = combined
				}
			}
		}
		if err != nil {
			if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EWOULDBLOCK) {
				time.Sleep(15 * time.Millisecond)
				continue
			}
			return
		}
	}
}

// waitReady waits for real Claude Code TUI to show its input prompt (auto-accepting workspace trust
// or bypass-permissions confirmation if shown) and for MCP tools/list to complete when configured.
func (s *TUISession) waitReady(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	answeredTrust := false
	answeredBypass := false
	answeredSecurity := false
	answeredTerminal := false
	answeredChrome := false
	answeredStyle := false

	for time.Now().Before(deadline) {
		select {
		case <-s.done:
			return errors.New("claude interactive TUI exited before prompt became ready")
		default:
		}

		s.screenMu.Lock()
		scr := stripANSI(string(s.screenBuf))
		s.screenMu.Unlock()

		// Fast-fail if Claude Code dropped into the interactive login picker (expired/missing auth).
		if strings.Contains(scr, "Select login method") || strings.Contains(scr, "Claude account with subscription") {
			return errors.New("claude interactive TUI requires login (oauth session expired)")
		}
		if !answeredBypass && strings.Contains(scr, "Bypass Permissions") && strings.Contains(scr, "Yes, I accept") {
			if strings.Contains(scr, "❯ No") || strings.Index(scr, "No, exit") < strings.Index(scr, "Yes, I accept") {
				_, _ = io.WriteString(s.ptmx, "\x1b[B")
				time.Sleep(150 * time.Millisecond)
			}
			_, _ = io.WriteString(s.ptmx, "\r")
			answeredBypass = true
		}
		if !answeredTrust && strings.Contains(scr, "trust this folder") && strings.Contains(scr, "Yes, I trust") {
			time.Sleep(150 * time.Millisecond) // trustSettle: avoid key swallowed during initial Ink redraw
			_, _ = io.WriteString(s.ptmx, "\r")
			answeredTrust = true
		}
		if !answeredSecurity && strings.Contains(scr, "Security notes") && strings.Contains(scr, "Press Enter to continue") {
			_, _ = io.WriteString(s.ptmx, "\r")
			answeredSecurity = true
		}
		if !answeredTerminal && strings.Contains(scr, "terminal setup") && strings.Contains(scr, "Esc to skip") {
			_, _ = io.WriteString(s.ptmx, "\x1b")
			answeredTerminal = true
		}
		if !answeredChrome && strings.Contains(scr, "Claude in Chrome") {
			_, _ = io.WriteString(s.ptmx, "\x1b")
			answeredChrome = true
		}
		if !answeredStyle && strings.Contains(scr, "Choose the text style") {
			_, _ = io.WriteString(s.ptmx, "\r")
			answeredStyle = true
		}

		promptShown := strings.Contains(scr, "─") && (strings.Contains(scr, "❯") || strings.Contains(scr, "? for shortcuts"))
		mcpOK := s.MCPReadyPath == ""
		if !mcpOK {
			if _, err := os.Stat(s.MCPReadyPath); err == nil {
				mcpOK = true
			}
		}
		if promptShown && mcpOK {
			return nil
		}

		select {
		case <-s.screenSignal:
		case <-time.After(120 * time.Millisecond):
		}
	}
	return errors.New("timed out waiting for Claude Code interactive TUI prompt readiness")
}

// tailTranscriptLoop tails `<CLAUDE_CONFIG_DIR>/projects/<escaped-cwd>/<uuid>.jsonl`
// and translates assistant content blocks, usage, API errors, and turn_duration signals.
func (s *TUISession) tailTranscriptLoop() {
	for {
		select {
		case <-s.done:
			return
		case <-time.After(60 * time.Millisecond):
		}
		s.flushTranscriptOnce()
	}
}

func (s *TUISession) flushTranscriptOnce() {
	s.txMu.Lock()
	defer s.txMu.Unlock()

	f, err := os.Open(s.TranscriptPath)
	if err != nil {
		return
	}
	defer f.Close()

	if s.txOffset > 0 {
		_, _ = f.Seek(s.txOffset, io.SeekStart)
	}
	reader := bufio.NewReaderSize(f, 64<<10)
	for {
		line, rerr := reader.ReadBytes('\n')
		if len(line) > 0 && line[len(line)-1] == '\n' {
			s.txOffset += int64(len(line))
			s.parseTranscriptRow(bytes.TrimSpace(line))
		}
		if rerr != nil {
			break
		}
	}
}

func (s *TUISession) parseTranscriptRow(raw []byte) {
	if len(raw) == 0 {
		return
	}
	var r struct {
		Type        string          `json:"type"`
		Subtype     string          `json:"subtype"`
		IsSidechain bool            `json:"isSidechain"`
		IsAPIError  bool            `json:"isApiErrorMessage"`
		APIStatus   int             `json:"apiErrorStatus"`
		Message     json.RawMessage `json:"message"`
	}
	if json.Unmarshal(raw, &r) != nil || r.IsSidechain {
		return
	}
	switch r.Type {
	case "assistant":
		var m struct {
			ID      string `json:"id"`
			Model   string `json:"model"`
			Content []struct {
				Type      string `json:"type"`
				Text      string `json:"text"`
				Thinking  string `json:"thinking"`
				Signature string `json:"signature"`
				Data      string `json:"data"`
			} `json:"content"`
			Usage UsageMetrics `json:"usage"`
		}
		if json.Unmarshal(r.Message, &m) != nil {
			return
		}
		var text, thinking, sig strings.Builder
		var redacted []string
		for _, c := range m.Content {
			switch c.Type {
			case "text":
				if c.Text != "" {
					text.WriteString(c.Text)
				}
			case "thinking":
				if c.Thinking != "" {
					thinking.WriteString(c.Thinking)
				}
				if c.Signature != "" {
					sig.WriteString(c.Signature)
				}
			case "redacted_thinking":
				if c.Data != "" {
					redacted = append(redacted, c.Data)
				}
			}
		}
		if r.IsAPIError || m.Model == "<synthetic>" {
			status := r.APIStatus
			if status == 0 {
				status = inferUpstreamStatusFromText(text.String())
			}
			s.txEventCh <- transcriptEvent{
				kind:      "error",
				errText:   text.String(),
				errStatus: status,
			}
			return
		}
		hasUsage := m.Usage.InputTokens > 0 || m.Usage.OutputTokens > 0 || m.Usage.CacheCreationTokens > 0 || m.Usage.CacheReadTokens > 0
		if text.Len() > 0 || thinking.Len() > 0 || len(redacted) > 0 || hasUsage {
			s.txEventCh <- transcriptEvent{
				kind:             "text",
				msgID:            m.ID,
				text:             text.String(),
				thinking:         thinking.String(),
				thinkingSig:      sig.String(),
				redactedThinking: redacted,
				usage:            m.Usage,
			}
		}
	case "system":
		if r.Subtype == "turn_duration" {
			s.txEventCh <- transcriptEvent{kind: "done"}
		}
	}
}

// sanitizePasteText strips terminal control bytes and neutralizes leading slash commands
// so untrusted prompts cannot trigger `/login`, `/config`, `/mcp`, or Ctrl-C inside the TUI.
func sanitizePasteText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\n' || r == '\t' || (r >= 0x20 && r != 0x7f) {
			b.WriteRune(r)
		}
	}
	out := strings.TrimSpace(b.String())
	// Match Magpie claudetui/tui.go: `/`, `!`, `#`, `&` are TUI command/mode prefixes;
	// neutralize with a leading newline (leading space gets trimmed by Claude Code's input box).
	if strings.HasPrefix(out, "/") || strings.HasPrefix(out, "!") || strings.HasPrefix(out, "#") || strings.HasPrefix(out, "&") {
		out = "\n" + out
	}
	return out
}

func (s *TUISession) SetActiveLease(l *ActiveLease) {
	s.mu.Lock()
	s.activeLease = l
	s.mu.Unlock()
}

func (s *TUISession) SetThinkingHandler(fn func(string)) {
	s.mu.Lock()
	s.onThinking = fn
	s.mu.Unlock()
}

// TurnOptions carries per-turn hooks and overrides applied strictly under s.turnMu.
type TurnOptions struct {
	Effort      string
	OnThinking  func(string)
	OnSignature func(string)
}

func (s *TUISession) SetEffort(effort string) {
	if s.GuardPath == "" {
		return
	}
	effort = strings.TrimSpace(effort)
	if effort == "" {
		_ = os.Remove(s.GuardPath)
		return
	}
	if b, err := json.Marshal(map[string]string{"effort": effort}); err == nil {
		_ = os.WriteFile(s.GuardPath, b, 0o600)
	}
}

func (s *TUISession) tailTapLoop() {
	for {
		select {
		case <-s.done:
			return
		case <-time.After(35 * time.Millisecond):
		}
		s.flushTapOnce()
	}
}

func (s *TUISession) flushTapOnce() {
	if s.TapLogPath == "" {
		return
	}
	s.tapMu.Lock()
	defer s.tapMu.Unlock()
	f, err := os.Open(s.TapLogPath)
	if err != nil {
		return
	}
	defer f.Close()
	if s.tapOffset > 0 {
		if _, err := f.Seek(s.tapOffset, io.SeekStart); err != nil {
			return
		}
	}
	raw, err := io.ReadAll(io.LimitReader(f, 4<<20))
	if err != nil || len(raw) == 0 {
		return
	}
	lastNL := bytes.LastIndexByte(raw, '\n')
	if lastNL < 0 {
		return
	}
	s.tapOffset += int64(lastNL + 1)
	for _, line := range bytes.Split(raw[:lastNL], []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		if ev := parseTapLine(line); ev != nil {
			select {
			case s.tapEventCh <- *ev:
			case <-s.done:
				return
			}
		}
	}
}

func (s *TUISession) ActiveLease() *ActiveLease {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.activeLease
}

func (s *TUISession) IsWaitingTurn() bool {
	s.mu.Lock()
	accepting := s.acceptingTools
	s.mu.Unlock()
	return accepting || s.waitingTurn.Load()
}

// AcquireTurn marks this session as actively reserved for an upcoming or resumed turn
// so room eviction and idle reapers never kill it between pool lookup and collectTurn.
func (s *TUISession) AcquireTurn() bool {
	if s == nil {
		return false
	}
	select {
	case <-s.done:
		return false
	default:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.busyTurns++
	s.lastUsed = time.Now()
	s.parkedAt.Store(0)
	return true
}

func (s *TUISession) ReleaseTurn() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.busyTurns > 0 {
		s.busyTurns--
	}
	s.lastUsed = time.Now()
	s.mu.Unlock()
}

func (s *TUISession) IsBusyOrWaiting() bool {
	if s.waitingTurn.Load() {
		return true
	}
	s.mu.Lock()
	busy := s.busyTurns > 0 || s.acceptingTools
	s.mu.Unlock()
	return busy
}

func (s *TUISession) ParkedSince() time.Time {
	ns := s.parkedAt.Load()
	if ns <= 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

func (s *TUISession) ClearParked() {
	s.parkedAt.Store(0)
}

// ExceedsRSSBudget reports whether the live child Claude process private memory exceeds budgetBytes.
func (s *TUISession) ExceedsRSSBudget(budgetBytes int64) bool {
	if s == nil || budgetBytes <= 0 {
		return false
	}
	select {
	case <-s.done:
		return false
	default:
	}
	s.mu.Lock()
	if s.closed || s.cmd == nil || s.cmd.Process == nil {
		s.mu.Unlock()
		return false
	}
	pid := s.cmd.Process.Pid
	s.mu.Unlock()
	rss, ok := ProcessRSSBytes(pid)
	return ok && rss > budgetBytes
}

// NotifyToolCall delivers an incoming MCP tools/call event ONLY if a turn is actively accepting tool calls.
func (s *TUISession) NotifyToolCall(ev ToolCallEvent) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || !s.acceptingTools {
		return false
	}
	select {
	case s.toolCallCh <- ev:
		s.parkedAt.Store(time.Now().UnixNano())
		return true
	default:
		return false
	}
}

// UpdateTools updates tools.json on disk for subsequent MCP calls in the same session.
func (s *TUISession) UpdateTools(tools []mcpTool) {
	if s.Cwd == "" || len(tools) == 0 {
		return
	}
	if b, err := json.Marshal(tools); err == nil {
		_ = os.WriteFile(filepath.Join(s.Cwd, "tools.json"), b, 0o600)
	}
}

var supportedTUIImageExts = map[string]string{
	"image/png":       ".png",
	"image/jpeg":      ".jpg",
	"image/jpg":       ".jpg",
	"image/gif":       ".gif",
	"image/webp":      ".webp",
	"application/pdf": ".pdf",
}

func stageTurnImages(images []ImageInput) (dir string, paths []string, err error) {
	if len(images) == 0 {
		return "", nil, nil
	}
	dir, err = os.MkdirTemp("", "apiary-images-*")
	if err != nil {
		return "", nil, err
	}
	if realDir, rerr := filepath.EvalSymlinks(dir); rerr == nil && realDir != "" {
		dir = realDir
	}
	for i, img := range images {
		rawB64 := strings.TrimSpace(img.Base64Data)
		decoded, derr := base64.StdEncoding.DecodeString(rawB64)
		if derr != nil {
			decoded, derr = base64.RawStdEncoding.DecodeString(rawB64)
			if derr != nil {
				_ = os.RemoveAll(dir)
				return "", nil, fmt.Errorf("invalid base64 image data: %w", derr)
			}
		}
		mt := strings.ToLower(strings.TrimSpace(img.MediaType))
		if mt == "" {
			mt = strings.ToLower(http.DetectContentType(decoded))
		}
		if strings.HasPrefix(mt, "image/") {
			decoded, mt = normalizeClaudeImage(decoded, mt)
		}
		ext, ok := supportedTUIImageExts[mt]
		if !ok {
			ext = ".png"
		}
		prefix := "image"
		if mt == "application/pdf" {
			prefix = "document"
		}
		p := filepath.Join(dir, fmt.Sprintf("%s-%d%s", prefix, i+1, ext))
		if werr := os.WriteFile(p, decoded, 0o600); werr != nil {
			_ = os.RemoveAll(dir)
			return "", nil, werr
		}
		paths = append(paths, p)
	}
	return dir, paths, nil
}

func (s *TUISession) pasteImagePathToTUI(ctx context.Context, imgPath string) error {
	s.screenMu.Lock()
	mark := len(s.screenBuf)
	s.screenMu.Unlock()

	if _, err := io.WriteString(s.ptmx, "\x1b[200~"+imgPath+"\x1b[201~"); err != nil {
		return err
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return errors.New("claude interactive TUI exited during image paste")
		default:
		}
		s.screenMu.Lock()
		var delta string
		if mark <= len(s.screenBuf) {
			delta = stripANSI(string(s.screenBuf[mark:]))
		} else {
			delta = stripANSI(string(s.screenBuf))
		}
		s.screenMu.Unlock()

		if tuiImageTagRe.MatchString(delta) {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.screenSignal:
		case <-time.After(80 * time.Millisecond):
		}
	}
	return errImageNotTaken
}

// SendTurn submits prompt via Bracketed Paste (or line mode for mock scripts) and waits for completion.
func (s *TUISession) SendTurn(ctx context.Context, prompt string, lease *ActiveLease, idleWindow time.Duration, onChunk func(string)) (*TurnResult, error) {
	return s.SendTurnWithImages(ctx, prompt, nil, lease, idleWindow, onChunk)
}

// SendTurnWithImages stages any Base64 images as temporary files, pastes their paths into the interactive
// Claude Code PTY so Claude reads & encodes them to Base64 in 1x mode, then submits prompt and collects the turn.
func (s *TUISession) SendTurnWithImages(ctx context.Context, prompt string, images []ImageInput, lease *ActiveLease, idleWindow time.Duration, onChunk func(string)) (*TurnResult, error) {
	return s.SendTurnWithOptions(ctx, prompt, images, lease, idleWindow, onChunk, TurnOptions{})
}

func (s *TUISession) SendTurnWithOptions(ctx context.Context, prompt string, images []ImageInput, lease *ActiveLease, idleWindow time.Duration, onChunk func(string), opts TurnOptions) (*TurnResult, error) {
	s.turnMu.Lock()
	defer s.turnMu.Unlock()

	s.mu.Lock()
	s.onThinking = opts.OnThinking
	s.onSignature = opts.OnSignature
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.onThinking = nil
		s.onSignature = nil
		s.mu.Unlock()
	}()
	s.SetEffort(opts.Effort)

	s.parkedAt.Store(0)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, errors.New("tui session closed")
	}
	s.activeLease = lease
	s.lastUsed = time.Now()
	s.mu.Unlock()

	imgDir, imgPaths, err := stageTurnImages(images)
	if err != nil {
		return nil, err
	}
	if imgDir != "" {
		defer os.RemoveAll(imgDir)
	}

	// Drain any stale channel items from a canceled prior turn.
	if s.turnsSent > 0 {
		s.drainStaleChannels()
	}
	s.turnsSent++

	cleanPrompt := sanitizePasteText(prompt)
	if len(imgPaths) > 0 && cleanPrompt == "" {
		cleanPrompt = "Describe or answer based on the attached image(s)."
	}

	if s.IsRealClaude {
		for _, p := range imgPaths {
			if perr := s.pasteImagePathToTUI(ctx, p); perr != nil {
				return nil, perr
			}
		}
		if cleanPrompt != "" {
			s.screenMu.Lock()
			pasteMark := len(s.screenBuf)
			s.screenMu.Unlock()
			if _, err := io.WriteString(s.ptmx, "\x1b[200~"+cleanPrompt+"\x1b[201~"); err != nil {
				return nil, fmt.Errorf("write prompt to pty: %w", err)
			}
			// For large pastes or image+text prompts, give Ink time to finish processing the
			// bracketed paste (watching for [Pasted text echo AFTER pasteMark) before submitting Enter.
			if len(cleanPrompt) > 1024 {
				pasteDeadline := time.Now().Add(2 * time.Second)
				for time.Now().Before(pasteDeadline) {
					s.screenMu.Lock()
					start := pasteMark
					if start > len(s.screenBuf) {
						start = 0
					}
					hasEcho := bytes.Contains(s.screenBuf[start:], []byte("[Pasted text"))
					s.screenMu.Unlock()
					if hasEcho {
						break
					}
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-s.screenSignal:
					case <-time.After(80 * time.Millisecond):
					}
				}
			} else if len(imgPaths) > 0 {
				time.Sleep(150 * time.Millisecond)
			}
			if _, err := io.WriteString(s.ptmx, "\r"); err != nil {
				return nil, fmt.Errorf("submit enter to pty: %w", err)
			}
		}
	} else if cleanPrompt != "" || len(imgPaths) > 0 {
		var lineBuf strings.Builder
		for _, p := range imgPaths {
			lineBuf.WriteString("[image:" + filepath.Base(p) + "] ")
		}
		lineBuf.WriteString(strings.ReplaceAll(cleanPrompt, "\n", " "))
		lineBuf.WriteByte('\r')
		if _, err := io.WriteString(s.ptmx, lineBuf.String()); err != nil {
			return nil, fmt.Errorf("write prompt to pty: %w", err)
		}
	}

	return s.collectTurn(ctx, idleWindow, onChunk)
}

// WaitResumedTurn collects structured output after parked MCP tool call(s) have been woken up.
func (s *TUISession) WaitResumedTurn(ctx context.Context, lease *ActiveLease, idleWindow time.Duration, onChunk func(string)) (*TurnResult, error) {
	return s.WaitResumedTurnWithOptions(ctx, lease, idleWindow, onChunk, TurnOptions{})
}

func (s *TUISession) WaitResumedTurnWithOptions(ctx context.Context, lease *ActiveLease, idleWindow time.Duration, onChunk func(string), opts TurnOptions) (*TurnResult, error) {
	s.turnMu.Lock()
	defer s.turnMu.Unlock()

	s.mu.Lock()
	s.onThinking = opts.OnThinking
	s.onSignature = opts.OnSignature
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.onThinking = nil
		s.onSignature = nil
		s.mu.Unlock()
	}()
	s.SetEffort(opts.Effort)

	s.parkedAt.Store(0)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, errors.New("tui session closed")
	}
	s.activeLease = lease
	s.lastUsed = time.Now()
	s.mu.Unlock()

	return s.collectTurn(ctx, idleWindow, onChunk)
}

func (s *TUISession) drainStaleChannels() {
	s.flushTapOnce()
	for {
		select {
		case <-s.ptyChunkCh:
		case <-s.txEventCh:
		case <-s.tapEventCh:
		case <-s.toolCallCh:
		default:
			return
		}
	}
}

func (s *TUISession) collectTurn(ctx context.Context, idleWindow time.Duration, onChunk func(string)) (*TurnResult, error) {
	s.mu.Lock()
	s.acceptingTools = true
	s.mu.Unlock()
	s.waitingTurn.Store(true)
	defer func() {
		s.waitingTurn.Store(false)
		s.mu.Lock()
		s.acceptingTools = false
		s.mu.Unlock()
	}()

	var (
		res *TurnResult
		err error
	)
	if s.IsRealClaude {
		res, err = s.collectFromTranscript(ctx, onChunk)
	} else {
		res, err = s.collectFromMockPTY(ctx, idleWindow, onChunk)
	}
	if err == nil && res != nil && len(res.ToolCalls) == 0 {
		s.SetActiveLease(nil)
	}
	return res, err
}

func sumMessageUsages(byMsg map[string]UsageMetrics, anon UsageMetrics) UsageMetrics {
	total := anon
	for _, u := range byMsg {
		total.InputTokens += u.InputTokens
		total.OutputTokens += u.OutputTokens
		total.CacheCreationTokens += u.CacheCreationTokens
		total.CacheReadTokens += u.CacheReadTokens
	}
	return total
}

func recordTranscriptUsage(byMsg map[string]UsageMetrics, anon *UsageMetrics, msgID string, u UsageMetrics) {
	if msgID != "" {
		prev := byMsg[msgID]
		if u.InputTokens > prev.InputTokens {
			prev.InputTokens = u.InputTokens
		}
		if u.OutputTokens > prev.OutputTokens {
			prev.OutputTokens = u.OutputTokens
		}
		if u.CacheCreationTokens > prev.CacheCreationTokens {
			prev.CacheCreationTokens = u.CacheCreationTokens
		}
		if u.CacheReadTokens > prev.CacheReadTokens {
			prev.CacheReadTokens = u.CacheReadTokens
		}
		byMsg[msgID] = prev
		return
	}
	if u.InputTokens > 0 {
		anon.InputTokens = u.InputTokens
	}
	anon.OutputTokens += u.OutputTokens
	anon.CacheCreationTokens += u.CacheCreationTokens
	anon.CacheReadTokens += u.CacheReadTokens
}

func (s *TUISession) collectFromTranscript(ctx context.Context, onChunk func(string)) (*TurnResult, error) {
	var out, thinkBuf, sigBuf strings.Builder
	var redacted []string
	var latestQuota *UsageReport
	tapStreamedText := false
	tapStreamedThink := false
	byMsg := make(map[string]UsageMetrics, 4)
	var anonUsage UsageMetrics

	s.mu.Lock()
	onThinking := s.onThinking
	onSignature := s.onSignature
	s.mu.Unlock()

	applyTap := func(ev tapEvent) {
		switch ev.kind {
		case "text_delta":
			tapStreamedText = true
			out.WriteString(ev.text)
			if onChunk != nil {
				onChunk(ev.text)
			}
		case "thinking_delta":
			tapStreamedThink = true
			thinkBuf.WriteString(ev.text)
			if onThinking != nil {
				onThinking(ev.text)
			}
		case "signature_delta":
			sigBuf.WriteString(ev.text)
			if onSignature != nil {
				onSignature(ev.text)
			}
		case "redacted_thinking":
			if ev.redactedThinking != "" {
				redacted = append(redacted, ev.redactedThinking)
			}
		case "quota":
			if ev.quota != nil {
				latestQuota = ev.quota
			}
		}
	}

	drainTapEvents := func() {
		for {
			select {
			case ev := <-s.tapEventCh:
				applyTap(ev)
			default:
				return
			}
		}
	}

	drainTxEvents := func() (*TurnResult, bool) {
		for {
			select {
			case tx := <-s.txEventCh:
				switch tx.kind {
				case "text":
					if !tapStreamedThink && tx.thinking != "" {
						thinkBuf.WriteString(tx.thinking)
						if onThinking != nil {
							onThinking(tx.thinking)
						}
					}
					if sigBuf.Len() == 0 && tx.thinkingSig != "" {
						sigBuf.WriteString(tx.thinkingSig)
						if onSignature != nil {
							onSignature(tx.thinkingSig)
						}
					}
					if len(redacted) == 0 && len(tx.redactedThinking) > 0 {
						redacted = append(redacted, tx.redactedThinking...)
					}
					if !tapStreamedText && tx.text != "" {
						if out.Len() > 0 {
							out.WriteString("\n")
						}
						out.WriteString(tx.text)
						if onChunk != nil {
							onChunk(tx.text)
						}
					}
					recordTranscriptUsage(byMsg, &anonUsage, tx.msgID, tx.usage)
				case "error":
					return &TurnResult{
						APIError:  tx.errText,
						APIStatus: tx.errStatus,
						Quota:     latestQuota,
					}, true
				}
			default:
				return nil, false
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.done:
			return nil, errors.New("claude interactive TUI exited before turn completed")
		case ev := <-s.tapEventCh:
			applyTap(ev)
		case ev := <-s.toolCallCh:
			calls := s.coalesceParallelToolCalls(ev)
			s.flushTapOnce()
			drainTapEvents()
			// Synchronously flush transcript once so tool-use turns capture input/cache/output tokens!
			s.flushTranscriptOnce()
			if errRes, isErr := drainTxEvents(); isErr {
				return errRes, nil
			}
			first := calls[0]
			return &TurnResult{
				Text:             strings.TrimSpace(out.String()),
				Thinking:         thinkBuf.String(),
				ThinkingSig:      sigBuf.String(),
				RedactedThinking: redacted,
				ToolCall:         &first,
				ToolCalls:        calls,
				StopReason:       "tool_use",
				Usage:            sumMessageUsages(byMsg, anonUsage),
				Quota:            latestQuota,
			}, nil
		case tx := <-s.txEventCh:
			switch tx.kind {
			case "text":
				if !tapStreamedThink && tx.thinking != "" {
					thinkBuf.WriteString(tx.thinking)
					if onThinking != nil {
						onThinking(tx.thinking)
					}
				}
				if sigBuf.Len() == 0 && tx.thinkingSig != "" {
					sigBuf.WriteString(tx.thinkingSig)
					if onSignature != nil {
						onSignature(tx.thinkingSig)
					}
				}
				if len(redacted) == 0 && len(tx.redactedThinking) > 0 {
					redacted = append(redacted, tx.redactedThinking...)
				}
				if !tapStreamedText && tx.text != "" {
					if out.Len() > 0 {
						out.WriteString("\n")
					}
					out.WriteString(tx.text)
					if onChunk != nil {
						onChunk(tx.text)
					}
				}
				recordTranscriptUsage(byMsg, &anonUsage, tx.msgID, tx.usage)
			case "error":
				return &TurnResult{
					APIError:  tx.errText,
					APIStatus: tx.errStatus,
					Quota:     latestQuota,
				}, nil
			case "done":
				s.flushTapOnce()
				drainTapEvents()
				return &TurnResult{
					Text:             strings.TrimSpace(out.String()),
					Thinking:         thinkBuf.String(),
					ThinkingSig:      sigBuf.String(),
					RedactedThinking: redacted,
					StopReason:       "end_turn",
					Usage:            sumMessageUsages(byMsg, anonUsage),
					Quota:            latestQuota,
				}, nil
			}
		}
	}
}

func (s *TUISession) collectFromMockPTY(ctx context.Context, idleWindow time.Duration, onChunk func(string)) (*TurnResult, error) {
	if idleWindow <= 0 {
		idleWindow = 250 * time.Millisecond
	}
	var out strings.Builder
	var idleTimer *time.Timer
	var idleC <-chan time.Time

	resetIdle := func() {
		if idleTimer == nil {
			idleTimer = time.NewTimer(idleWindow)
			idleC = idleTimer.C
		} else {
			if !idleTimer.Stop() {
				select {
				case <-idleTimer.C:
				default:
				}
			}
			idleTimer.Reset(idleWindow)
		}
	}
	defer func() {
		if idleTimer != nil {
			idleTimer.Stop()
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case ev := <-s.toolCallCh:
			calls := s.coalesceParallelToolCalls(ev)
			first := calls[0]
			return &TurnResult{
				Text:       strings.TrimSpace(out.String()),
				ToolCall:   &first,
				ToolCalls:  calls,
				StopReason: "tool_use",
			}, nil
		case chunk, ok := <-s.ptyChunkCh:
			if !ok {
				return &TurnResult{
					Text:       strings.TrimSpace(out.String()),
					StopReason: "end_turn",
				}, nil
			}
			out.WriteString(chunk)
			if onChunk != nil {
				onChunk(chunk)
			}
			resetIdle()
		case <-idleC:
			return &TurnResult{
				Text:       strings.TrimSpace(out.String()),
				StopReason: "end_turn",
			}, nil
		}
	}
}

// coalesceParallelToolCalls gathers sibling parallel tool_use calls emitted in the same batch,
// then atomically closes acceptingTools under s.mu while draining any buffered siblings so zero calls are orphaned.
func (s *TUISession) coalesceParallelToolCalls(first ToolCallEvent) []ToolCallEvent {
	calls := []ToolCallEvent{first}
	quiet := time.NewTimer(35 * time.Millisecond)
	defer quiet.Stop()
	for {
		select {
		case next := <-s.toolCallCh:
			calls = append(calls, next)
			if !quiet.Stop() {
				select {
				case <-quiet.C:
				default:
				}
			}
			quiet.Reset(35 * time.Millisecond)
		case <-quiet.C:
			s.mu.Lock()
			s.acceptingTools = false
			for {
				select {
				case late := <-s.toolCallCh:
					calls = append(calls, late)
				default:
					s.mu.Unlock()
					return calls
				}
			}
		}
	}
}

func (s *TUISession) IsClosed() bool {
	select {
	case <-s.done:
		return true
	default:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *TUISession) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.acceptingTools = false
	s.mu.Unlock()

	_ = s.ptmx.Close()
	if s.cmd.Process != nil {
		// Signal process group first (cleans up any child apiary-mcp-helper), then Process.Kill fallback.
		_ = syscall.Kill(-s.cmd.Process.Pid, syscall.SIGKILL)
		_ = s.cmd.Process.Kill()
	}
	_ = s.cmd.Wait()
	<-s.done
	_ = os.RemoveAll(s.Cwd)
	if s.TranscriptPath != "" {
		projDir := filepath.Dir(s.TranscriptPath)
		if strings.Contains(filepath.Base(projDir), "apiary-tui-") {
			_ = os.RemoveAll(projDir)
		}
	}
	if s.Cwd != "" {
		esc := escapeClaudeProjectDir(s.Cwd)
		_ = os.RemoveAll(filepath.Join(os.TempDir(), fmt.Sprintf("claude-%d", os.Getuid()), esc))
	}
}

// SweepStaleProjectDirs cleans up orphaned `apiary-tui-*` transcript directories from prior worker crashes.
func SweepStaleProjectDirs() {
	projectsRoot := filepath.Join(claudeConfigDirFromEnv(), "projects")
	entries, err := os.ReadDir(projectsRoot)
	if err == nil {
		for _, e := range entries {
			if e.IsDir() && strings.Contains(e.Name(), "apiary-tui-") {
				_ = os.RemoveAll(filepath.Join(projectsRoot, e.Name()))
			}
		}
	}
	tmpEntries, err := os.ReadDir(os.TempDir())
	if err == nil {
		for _, e := range tmpEntries {
			if e.IsDir() && (strings.HasPrefix(e.Name(), "apiary-tui-") || strings.HasPrefix(e.Name(), "apiary-images-")) {
				_ = os.RemoveAll(filepath.Join(os.TempDir(), e.Name()))
			}
		}
	}
}

func stripANSI(s string) string {
	return ansiEscapeRe.ReplaceAllString(s, "")
}

type sessionLockEntry struct {
	mu   sync.Mutex
	refs int
}

// TUISessionPoolConfig configures container memory room, idle cache, and RSS recycle thresholds.
type TUISessionPoolConfig struct {
	MaxProcesses    int           // auto-sized from cgroup memory room when <= 0
	IdleMost        int           // max idle TUI sessions kept warm (default 6)
	IdleTTL         time.Duration // default 60m (modeled after Magpie idleLongest)
	RoomParkLongest time.Duration // parked session eviction floor when room is full (default 1m)
	RSSBudgetBytes  int64         // per-process RSS recycle ceiling (default max(limit/2, 384MiB))
}

// TUISessionPool maintains long-lived interactive claudetui PTY sessions keyed by sessionID
// with cgroup-aware process room eviction, reference-counted singleflight locks, and idle TTL reaping.
type TUISessionPool struct {
	mu              sync.Mutex
	sessions        map[string]*TUISession
	sessionLocks    map[string]*sessionLockEntry
	starting        int
	roomFreed       chan struct{}
	maxProcesses    int
	idleMost        int
	idleTTL         time.Duration
	roomParkLongest time.Duration
	rssBudgetBytes  int64
	onEvict         func(sessionID string)
	stopCh          chan struct{}
	stopOnce        sync.Once
}

func NewTUISessionPool(idleTTL time.Duration) *TUISessionPool {
	return NewTUISessionPoolWithConfig(TUISessionPoolConfig{IdleTTL: idleTTL})
}

func NewTUISessionPoolWithConfig(cfg TUISessionPoolConfig) *TUISessionPool {
	autoProcs, autoRSS := DefaultProcessRoom()
	if cfg.MaxProcesses <= 0 {
		cfg.MaxProcesses = autoProcs
	}
	if cfg.IdleMost <= 0 {
		cfg.IdleMost = min(6, cfg.MaxProcesses)
	}
	if cfg.IdleTTL <= 0 {
		cfg.IdleTTL = 60 * time.Minute
	}
	if cfg.RoomParkLongest <= 0 {
		cfg.RoomParkLongest = 1 * time.Minute
	}
	if cfg.RSSBudgetBytes <= 0 {
		cfg.RSSBudgetBytes = autoRSS
	}
	p := &TUISessionPool{
		sessions:        make(map[string]*TUISession),
		sessionLocks:    make(map[string]*sessionLockEntry),
		roomFreed:       make(chan struct{}),
		maxProcesses:    cfg.MaxProcesses,
		idleMost:        cfg.IdleMost,
		idleTTL:         cfg.IdleTTL,
		roomParkLongest: cfg.RoomParkLongest,
		rssBudgetBytes:  cfg.RSSBudgetBytes,
		stopCh:          make(chan struct{}),
	}
	go p.reapLoop()
	return p
}

func (p *TUISessionPool) MaxProcesses() int     { return p.maxProcesses }
func (p *TUISessionPool) RSSBudgetBytes() int64 { return p.rssBudgetBytes }

func (p *TUISessionPool) signalRoomLocked() {
	if p.roomFreed != nil {
		close(p.roomFreed)
		p.roomFreed = make(chan struct{})
	}
}

func (p *TUISessionPool) SignalRoom() {
	p.mu.Lock()
	p.signalRoomLocked()
	p.mu.Unlock()
}

func (p *TUISessionPool) acquireSessionLock(sessionID string) func() {
	p.mu.Lock()
	entry := p.sessionLocks[sessionID]
	if entry == nil {
		entry = &sessionLockEntry{}
		p.sessionLocks[sessionID] = entry
	}
	entry.refs++
	p.mu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		p.mu.Lock()
		entry.refs--
		if entry.refs <= 0 {
			delete(p.sessionLocks, sessionID)
		}
		p.mu.Unlock()
	}
}

func (p *TUISessionPool) SetOnEvict(fn func(sessionID string)) {
	p.mu.Lock()
	p.onEvict = fn
	p.mu.Unlock()
}

func (p *TUISessionPool) Get(sessionID string) *TUISession {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.sessions[sessionID]
	if s != nil && s.IsClosed() {
		delete(p.sessions, sessionID)
		p.signalRoomLocked()
		return nil
	}
	return s
}

// AcquireExisting looks up sessionID and atomically reserves s.AcquireTurn() BEFORE releasing p.mu
// so concurrent room eviction can never kill a session that is about to resume a woken turn.
func (p *TUISessionPool) AcquireExisting(sessionID string) *TUISession {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.sessions[sessionID]
	if s == nil {
		return nil
	}
	if !s.AcquireTurn() {
		delete(p.sessions, sessionID)
		p.signalRoomLocked()
		return nil
	}
	return s
}

type evictedSession struct {
	id   string
	sess *TUISession
}

// popEvictionVictimLocked selects one safe eviction candidate when the process room is full:
//  1. Oldest idle session (not busy/answering a turn and not parked waiting for tool_result)
//  2. Else oldest parked tool session that has already waited >= roomParkLongest (default 1m)
//
// Busy/answering sessions and freshly parked (<1m) tool sessions are never evicted.
func (p *TUISessionPool) popEvictionVictimLocked(now time.Time) (evictedSession, bool) {
	var bestIdleID string
	var bestIdleTime time.Time
	var bestParkedID string
	var bestParkedTime time.Time

	for id, s := range p.sessions {
		if s.IsBusyOrWaiting() {
			continue
		}
		parkedSince := s.ParkedSince()
		if parkedSince.IsZero() {
			s.mu.Lock()
			lu := s.lastUsed
			s.mu.Unlock()
			if bestIdleID == "" || lu.Before(bestIdleTime) {
				bestIdleID = id
				bestIdleTime = lu
			}
			continue
		}
		if now.Sub(parkedSince) >= p.roomParkLongest {
			if bestParkedID == "" || parkedSince.Before(bestParkedTime) {
				bestParkedID = id
				bestParkedTime = parkedSince
			}
		}
	}

	victimID := bestIdleID
	if victimID == "" {
		victimID = bestParkedID
	}
	if victimID == "" {
		return evictedSession{}, false
	}
	victim := p.sessions[victimID]
	delete(p.sessions, victimID)
	return evictedSession{id: victimID, sess: victim}, true
}

func (p *TUISessionPool) tryReserveRoomSlot() (bool, <-chan struct{}) {
	now := time.Now()
	var victims []evictedSession
	var onEvict func(string)

	p.mu.Lock()
	onEvict = p.onEvict
	for id, s := range p.sessions {
		if s.IsClosed() {
			delete(p.sessions, id)
			victims = append(victims, evictedSession{id: id, sess: s})
		}
	}
	for len(p.sessions)+p.starting >= p.maxProcesses {
		v, ok := p.popEvictionVictimLocked(now)
		if !ok {
			waitCh := p.roomFreed
			p.mu.Unlock()
			p.finalizeEvicted(victims, onEvict)
			return false, waitCh
		}
		victims = append(victims, v)
	}
	p.starting++
	p.mu.Unlock()

	p.finalizeEvicted(victims, onEvict)
	return true, nil
}

// AcquireProcessSlot acquires one bounded container process slot (waiting up to maxWait if room is full),
// used by both interactive TUI startup and `-p` fallback so total live `claude` processes never exceed maxProcesses.
func (p *TUISessionPool) AcquireProcessSlot(ctx context.Context, maxWait time.Duration) (func(), error) {
	if ok, _ := p.tryReserveRoomSlot(); ok {
		var once sync.Once
		return func() {
			once.Do(func() {
				p.mu.Lock()
				if p.starting > 0 {
					p.starting--
				}
				p.signalRoomLocked()
				p.mu.Unlock()
			})
		}, nil
	}
	if maxWait <= 0 {
		return nil, ErrProcessRoomFull
	}
	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for {
		ok, waitCh := p.tryReserveRoomSlot()
		if ok {
			var once sync.Once
			return func() {
				once.Do(func() {
					p.mu.Lock()
					if p.starting > 0 {
						p.starting--
					}
					p.signalRoomLocked()
					p.mu.Unlock()
				})
			}, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, ErrProcessRoomFull
		case <-waitCh:
		case <-ticker.C:
		}
	}
}

func (p *TUISessionPool) trimIdleExcess() {
	var victims []evictedSession
	var onEvict func(string)

	p.mu.Lock()
	onEvict = p.onEvict
	for {
		idleCount := 0
		var oldestID string
		var oldestTime time.Time
		for id, s := range p.sessions {
			if s.IsBusyOrWaiting() || !s.ParkedSince().IsZero() {
				continue
			}
			idleCount++
			s.mu.Lock()
			lu := s.lastUsed
			s.mu.Unlock()
			if oldestID == "" || lu.Before(oldestTime) {
				oldestID = id
				oldestTime = lu
			}
		}
		if idleCount <= p.idleMost || oldestID == "" {
			break
		}
		v := p.sessions[oldestID]
		delete(p.sessions, oldestID)
		victims = append(victims, evictedSession{id: oldestID, sess: v})
	}
	if len(victims) > 0 {
		p.signalRoomLocked()
	}
	p.mu.Unlock()

	p.finalizeEvicted(victims, onEvict)
}

func (p *TUISessionPool) finalizeEvicted(victims []evictedSession, onEvict func(string)) {
	for _, v := range victims {
		if onEvict != nil {
			onEvict(v.id)
		}
		if v.sess != nil {
			v.sess.Close()
		}
	}
}

// AcquireOrStart returns a live TUISession with AcquireTurn() ALREADY held by the caller
// (caller MUST call sess.ReleaseTurn() + p.SignalRoom() when the turn finishes).
func (p *TUISessionPool) AcquireOrStart(ctx context.Context, claudeBin, mcpHelperBin, callbackBase, sessionID, model string, tools []mcpTool) (*TUISession, error) {
	unlockSession := p.acquireSessionLock(sessionID)
	defer unlockSession()

	p.mu.Lock()
	existing := p.sessions[sessionID]
	var staleExisting *TUISession
	var onEvict func(string)
	if existing != nil {
		incompatible := (model != "" && existing.Model != "" && existing.Model != model) ||
			(len(tools) > 0 && existing.MCPConfigPath == "" && mcpHelperBin != "" && callbackBase != "")
		if incompatible || !existing.AcquireTurn() {
			delete(p.sessions, sessionID)
			p.signalRoomLocked()
			staleExisting = existing
			onEvict = p.onEvict
			existing = nil
		}
	}
	p.mu.Unlock()

	if staleExisting != nil {
		if onEvict != nil {
			onEvict(sessionID)
		}
		staleExisting.Close()
	}
	if existing != nil {
		existing.UpdateTools(tools)
		return existing, nil
	}

	releaseSlot, err := p.AcquireProcessSlot(ctx, 2*time.Second)
	if err != nil {
		return nil, err
	}
	s, err := StartTUISession(claudeBin, mcpHelperBin, callbackBase, sessionID, model, tools)
	if err != nil {
		releaseSlot()
		return nil, err
	}
	s.AcquireTurn()
	p.mu.Lock()
	if p.starting > 0 {
		p.starting--
	}
	p.sessions[sessionID] = s
	p.signalRoomLocked()
	p.mu.Unlock()
	p.trimIdleExcess()
	return s, nil
}

// GetOrStart preserves backward compatibility for callers not explicitly holding AcquireTurn.
func (p *TUISessionPool) GetOrStart(claudeBin, mcpHelperBin, callbackBase, sessionID, model string, tools []mcpTool) (*TUISession, error) {
	s, err := p.AcquireOrStart(context.Background(), claudeBin, mcpHelperBin, callbackBase, sessionID, model, tools)
	if err != nil {
		return nil, err
	}
	s.ReleaseTurn()
	return s, nil
}

func (p *TUISessionPool) CloseSession(sessionID string) {
	p.mu.Lock()
	s := p.sessions[sessionID]
	delete(p.sessions, sessionID)
	if s != nil {
		p.signalRoomLocked()
	}
	onEvict := p.onEvict
	p.mu.Unlock()
	if onEvict != nil {
		onEvict(sessionID)
	}
	if s != nil {
		s.Close()
	}
}

func (p *TUISessionPool) CloseAll() {
	p.stopOnce.Do(func() { close(p.stopCh) })
	p.mu.Lock()
	all := make([]*TUISession, 0, len(p.sessions))
	ids := make([]string, 0, len(p.sessions))
	onEvict := p.onEvict
	for id, s := range p.sessions {
		all = append(all, s)
		ids = append(ids, id)
		delete(p.sessions, id)
	}
	p.signalRoomLocked()
	p.mu.Unlock()
	for _, id := range ids {
		if onEvict != nil {
			onEvict(id)
		}
	}
	for _, s := range all {
		s.Close()
	}
}

func (p *TUISessionPool) reapLoop() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-ticker.C:
			now := time.Now()
			cutoff := now.Add(-p.idleTTL)
			parkHardCutoff := now.Add(-(DefaultParkTimeout + 30*time.Second))
			var expired []*TUISession
			var expiredIDs []string
			p.mu.Lock()
			onEvict := p.onEvict
			for id, s := range p.sessions {
				if s.IsBusyOrWaiting() {
					continue
				}
				parkedSince := s.ParkedSince()
				s.mu.Lock()
				stale := s.closed
				if !stale {
					if parkedSince.IsZero() {
						stale = s.lastUsed.Before(cutoff)
					} else {
						stale = parkedSince.Before(parkHardCutoff)
					}
				}
				s.mu.Unlock()
				if stale || s.IsClosed() {
					expired = append(expired, s)
					expiredIDs = append(expiredIDs, id)
					delete(p.sessions, id)
				}
			}
			if len(expired) > 0 {
				p.signalRoomLocked()
			}
			p.mu.Unlock()
			for _, id := range expiredIDs {
				if onEvict != nil {
					onEvict(id)
				}
			}
			for _, s := range expired {
				s.Close()
			}
		}
	}
}
