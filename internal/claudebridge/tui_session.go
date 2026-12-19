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
	"unicode"
	"unicode/utf8"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/creack/pty"
)

var (
	ansiEscapeRe     = regexp.MustCompile(`\x1b\[[0-9;?]*[a-zA-Z]|\x1b\][^\x07]*\x07|\r`)
	tuiImageTagRe    = regexp.MustCompile(`\[Image\s*#\d+\]`)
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
	match            string
	billed           *UsageMetrics
	blocks           []replyBlock
	Text             string
	Thinking         string
	ThinkingSig      string
	RedactedThinking []string
	ToolCall         *ToolCallEvent  // first tool call (compat)
	ToolCalls        []ToolCallEvent // all parallel tool calls in this turn
	StopReason       string          // original Messages stop_reason, including refusals and limits
	Usage            UsageMetrics
	Quota            *UsageReport
	APIError         string
	APIStatus        int
}

type transcriptEvent struct {
	blocks           []replyBlock
	tools            []ToolCallEvent
	stopReason       string
	pendingStop      bool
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
	match          toolMatch
	webSearch      bool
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

	mu                                    sync.Mutex
	turnMu                                sync.Mutex
	onThinking                            func(string)
	onSignature                           func(string)
	onThinkingStop                        func()
	onProgress                            func(int)
	onRedacted                            func(string)
	anticipated                           map[string]expectedCall
	deferred                              []ToolCallEvent
	late                                  lateMessage
	turnsSent                             int
	busyTurns                             int
	acceptingTools                        bool
	refuseTools                           bool
	refuseReason                          string
	toolNames                             map[string]string
	structured                            *structuredOutput
	nextTurn                              turnKey
	parkScope, heard, parkSystem, opening turnKey
	pending                               *parallelResults
	resumed                               bool
	waitingTurn                           atomic.Bool
	parkedAt                              atomic.Int64 // UnixNano when parked waiting for external tool_result (0 = not parked)
	activeLease                           *ActiveLease
	lastUsed                              time.Time
	closed                                bool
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
			"tools": map[string]any{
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
	return startTUISession(claudeBin, mcpHelperBin, callbackBase, sessionID, model, tools, nil, false)
}

func startTUISession(claudeBin, mcpHelperBin, callbackBase, sessionID, model string, tools []mcpTool, snap *transcriptSnapshot, webSearch bool) (*TUISession, error) {
	cwd, err := os.MkdirTemp("", "claude-run-*")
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
	args := claudeArgs(ModeInteractiveTUI, model, mcpPath, webSearch)
	var tapScriptPath, tapLogPath, guardPath string
	if isReal {
		flag := "--session-id"
		if snap != nil {
			flag = "--resume"
			txUUID = snap.uuid
		}
		args = append(args, flag, txUUID, "--settings", `{"showThinkingSummaries":true}`)
		if sp, lp, gp, terr := stageTapFiles(cwd); terr == nil {
			tapScriptPath, tapLogPath, guardPath = sp, lp, gp
		}
	}

	cfgDir := claudeConfigDirFromEnv()
	txPath := filepath.Join(cfgDir, "projects", escapeClaudeProjectDir(cwd), txUUID+".jsonl")

	var offset int64
	if snap != nil {
		if !isReal {
			_ = os.RemoveAll(cwd)
			return nil, errors.New("resume requires transcript mode")
		}
		if err := os.MkdirAll(filepath.Dir(txPath), 0700); err != nil {
			_ = os.RemoveAll(cwd)
			return nil, err
		}
		if err := os.WriteFile(txPath, snap.data, 0600); err != nil {
			_ = os.RemoveAll(cwd)
			_ = os.RemoveAll(filepath.Dir(txPath))
			return nil, err
		}
		offset = int64(len(snap.data))
	}
	cmd := exec.Command(claudeBin, args...)
	cmd.Dir = cwd
	env := append(cleanTUIEnv(), "TERM=xterm-256color")
	if tapScriptPath != "" && tapLogPath != "" {
		env = append(env,
			"CLAUDE_TUI_TAP="+tapLogPath,
			"CLAUDE_TUI_GUARD="+guardPath,
			"BUN_OPTIONS=--preload="+tapScriptPath,
		)
	}
	cmd.Env = env

	ptmx, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: 40, Cols: 160})
	if err != nil {
		_ = os.RemoveAll(cwd)
		if snap != nil {
			_ = os.RemoveAll(filepath.Dir(txPath))
		}
		return nil, fmt.Errorf("start claudetui pty: %w", err)
	}

	s := &TUISession{
		SessionID:      sessionID,
		TranscriptUUID: txUUID,
		Model:          model,
		webSearch:      webSearch,
		Cwd:            cwd,
		TranscriptPath: txPath,
		txOffset:       offset,
		resumed:        snap != nil,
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

	if tools != nil {
		s.setToolNames(tools)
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
			k == "CLAUDE_PID", k == "CLAUDE_CODE_OAUTH_TOKEN", k == "CLAUDE_CODE_DISABLE_ARTIFACT",
			k == "TERM", k == "COLUMNS", k == "LINES",
			strings.HasPrefix(k, "CLAUDE_CODE_MESSAGING_"):
			continue
		}
		env = append(env, e)
	}
	env = append(env, "CLAUDE_CODE_DISABLE_ARTIFACT=1")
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
			ID      string          `json:"id"`
			Model   string          `json:"model"`
			Stop    json.RawMessage `json:"stop_reason"`
			Content []struct {
				ID, Name  string
				Input     json.RawMessage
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
		var text strings.Builder
		var tools []ToolCallEvent
		var blocks []replyBlock
		for _, c := range m.Content {
			switch c.Type {
			case "tool_use":
				tools = append(tools, ToolCallEvent{CallID: c.ID, Name: c.Name, Arguments: c.Input})
			case "text":
				if c.Text != "" {
					text.WriteString(c.Text)
					blocks = append(blocks, replyBlock{kind: c.Type, text: c.Text})
				}
			case "thinking":
				if c.Thinking != "" || c.Signature != "" {
					blocks = append(blocks, replyBlock{kind: c.Type, text: c.Thinking, signature: c.Signature})
				}
			case "redacted_thinking":
				if c.Data != "" {
					blocks = append(blocks, replyBlock{kind: c.Type, text: c.Data})
				}
			}
		}
		var reason string
		_ = json.Unmarshal(m.Stop, &reason)
		if r.IsAPIError || m.Model == "<synthetic>" {
			msgText := text.String()
			status := r.APIStatus
			if status == 0 {
				if provider.IsAnthropicSafeguards(msgText) || provider.IsAnthropicContentFilter(msgText) || reason == "refusal" {
					status = http.StatusBadRequest
				} else {
					status = inferUpstreamStatusFromText(msgText)
				}
			}
			s.txEventCh <- transcriptEvent{
				kind:       "error",
				errText:    msgText,
				errStatus:  status,
				stopReason: reason,
			}
			return
		}
		hasUsage := m.Usage.InputTokens > 0 || m.Usage.OutputTokens > 0 || m.Usage.CacheCreationTokens > 0 || m.Usage.CacheReadTokens > 0
		if len(tools) > 0 || len(blocks) > 0 || hasUsage || reason != "" {
			s.txEventCh <- transcriptEvent{
				kind: "text", tools: tools,
				msgID: m.ID, stopReason: reason, pendingStop: len(m.Stop) > 0 && reason == "",
				blocks: blocks,
				usage:  m.Usage,
			}
		}
	case "system":
		if r.Subtype == "turn_duration" {
			s.txEventCh <- transcriptEvent{kind: "done"}
		}
	}
}

const tuiUserMark = "[user message]\n"

// sanitizePasteText strips terminal control bytes and neutralizes leading slash commands
// so untrusted prompts cannot trigger `/login`, `/config`, `/mcp`, or Ctrl-C inside the TUI
// (matching Magpie 299d45cb4: mark leading /!#& with "[user message]\n" because Claude Code
// 2.1.346 trims leading newlines).
func sanitizePasteText(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\n' || r == '\t' || (r >= 0x20 && r != 0x7f && !unicode.Is(unicode.Cf, r)) {
			b.WriteRune(r)
		}
	}
	out := strings.TrimSpace(b.String())
	if out != "" && strings.ContainsRune("/!#&", rune(out[0])) {
		out = tuiUserMark + out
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
	resumeReady    func() error
	structured     *structuredOutput
	onThinkingStop func()
	Effort         string
	OnThinking     func(string)
	OnSignature    func(string)
	OnProgress     func(int)
	OnRedacted     func(string)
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
	if tools == nil {
		return
	}
	s.setToolNames(tools)
	if s.Cwd == "" || s.MCPConfigPath == "" {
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
	dir, err = os.MkdirTemp("", "claude-images-*")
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
			if err := s.pasteText(ctx, cleanPrompt, len(imgPaths) > 0); err != nil {
				return nil, err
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

	return s.collectTurn(ctx, idleWindow, onChunk, opts)
}

func (s *TUISession) pasteText(ctx context.Context, cleanPrompt string, afterImages bool) error {
	s.screenMu.Lock()
	pasteMark := len(s.screenBuf)
	s.screenMu.Unlock()
	if _, err := io.WriteString(s.ptmx, "\x1b[200~"+cleanPrompt+"\x1b[201~"); err != nil {
		return fmt.Errorf("write prompt to pty: %w", err)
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
				return ctx.Err()
			case <-s.screenSignal:
			case <-time.After(80 * time.Millisecond):
			}
		}
	} else if afterImages {
		time.Sleep(150 * time.Millisecond)
	}
	if _, err := io.WriteString(s.ptmx, "\r"); err != nil {
		return fmt.Errorf("submit enter to pty: %w", err)
	}
	return nil
}

// Called under turnMu while the tool callbacks are still parked. A PTY
// exposes the queued indicator on screen, without a structured queue ack.
func (s *TUISession) queueFollowup(ctx context.Context, text string, images []ImageInput) error {
	text = sanitizePasteText(text)
	if text == "" && len(images) == 0 {
		return nil
	}
	var imgDir string
	var imgPaths []string
	if len(images) > 0 {
		var err error
		imgDir, imgPaths, err = stageTurnImages(images)
		if err != nil {
			return err
		}
		defer os.RemoveAll(imgDir)
	}
	if !s.IsRealClaude {
		var lineBuf strings.Builder
		for _, p := range imgPaths {
			lineBuf.WriteString("[image:" + filepath.Base(p) + "] ")
		}
		lineBuf.WriteString(strings.ReplaceAll(text, "\n", " "))
		lineBuf.WriteByte('\r')
		_, err := io.WriteString(s.ptmx, lineBuf.String())
		return err
	}
	s.screenMu.Lock()
	mark := len(s.screenBuf)
	s.screenMu.Unlock()
	for _, p := range imgPaths {
		if err := s.pasteImagePathToTUI(ctx, p); err != nil {
			return err
		}
	}
	if text != "" {
		if err := s.pasteText(ctx, text, len(imgPaths) > 0); err != nil {
			return err
		}
	} else {
		time.Sleep(150 * time.Millisecond)
		if _, err := io.WriteString(s.ptmx, "\r"); err != nil {
			return fmt.Errorf("submit enter to pty: %w", err)
		}
	}
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	for {
		s.screenMu.Lock()
		if mark > len(s.screenBuf) {
			mark = 0
		}
		queued := bytes.Contains(bytes.ToLower(s.screenBuf[mark:]), []byte("queued"))
		s.screenMu.Unlock()
		if queued {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return errors.New("Claude exited while queuing follow-up")
		case <-timer.C:
			return nil
		case <-s.screenSignal:
		}
	}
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

	return s.collectTurn(ctx, idleWindow, onChunk, opts)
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

func (s *TUISession) collectTurn(ctx context.Context, idleWindow time.Duration, onChunk func(string), opts TurnOptions) (*TurnResult, error) {
	s.mu.Lock()
	s.acceptingTools = true
	s.structured = opts.structured
	s.onThinkingStop = opts.onThinkingStop
	s.onProgress, s.onRedacted = opts.OnProgress, opts.OnRedacted
	s.mu.Unlock()
	s.waitingTurn.Store(true)
	defer func() {
		s.waitingTurn.Store(false)
		s.mu.Lock()
		s.structured = nil
		s.onThinkingStop = nil
		s.acceptingTools = false
		s.onProgress, s.onRedacted = nil, nil
		s.mu.Unlock()
	}()

	if opts.resumeReady != nil {
		if err := opts.resumeReady(); err != nil {
			return nil, err
		}
	}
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

// A callback may have been the entire previous reply. Claude writes that
// message only after MCP returns. Its late rows contribute any unreported
// usage and missing sibling inputs, but never repeat its words or calls.
type lateMessage struct {
	id, candidate string
	told          map[string]bool
	usage         UsageMetrics
	idBytes       int
	callbacksOnly bool
}

const (
	maxLateCallIDs = 256
	maxLateIDBytes = 64 << 10
)

func (l *lateMessage) skipSibling(msg, id string) bool {
	return (l.id == "" || l.id == msg) && (l.callbacksOnly || l.told[id])
}

// Claude may call several tools serially before writing a single assistant
// message. Remember every call already returned to the client until that
// message changes. If the transcript never arrives, stop inferring siblings
// instead of retaining unbounded IDs or guessing which ones were answered.
func (l lateMessage) afterCalls(id string, calls []ToolCallEvent, usage UsageMetrics) lateMessage {
	if l.id != id {
		l = lateMessage{id: id}
	}
	l.usage = usage
	if l.told == nil {
		l.told = make(map[string]bool)
	}
	for _, c := range calls {
		if l.told[c.CallID] {
			continue
		}
		if l.callbacksOnly || len(l.told) >= maxLateCallIDs || l.idBytes+len(c.CallID) > maxLateIDBytes {
			l.callbacksOnly = true
			break
		}
		l.idBytes += len(c.CallID)
		l.told[c.CallID] = true
	}
	return l
}

func (l *lateMessage) matches(tx transcriptEvent) bool {
	if len(l.told) == 0 {
		return false
	}
	if l.id == "" && tx.msgID != "" {
		known := false
		for _, c := range tx.tools {
			known = known || l.told[c.CallID]
		}
		if known || tx.stopReason == "tool_use" && len(tx.tools) == 0 {
			if l.candidate != "" && l.candidate != tx.msgID {
				l.usage = UsageMetrics{}
			}
			l.id = tx.msgID
		}
	}
	return l.id != "" && l.id == tx.msgID
}

// Transcript rows contain complete blocks, while the tap delivers deltas.
// Count visible blocks within each kind (tool rows have separate indices).
// An entire thinking block, including its signature, has a single owner.
type messageSources struct {
	tap, rows map[string]int
	streaming bool
	pending   []replyBlock
	following []transcriptEvent
}

type tappedMessage struct {
	blockKind                              string
	blockIndex                             int
	skipBlock                              bool
	id                                     string
	started, stopped, ended, spoke, reason bool
}

type turnTrace struct {
	result                               TurnResult
	chunk, thinking, signature, redacted func(string)
	progress                             func(int)
	thinkingStop                         func()
	text, signed                         strings.Builder
	current                              replyBlock
	inputs                               toolInputTrace
	late                                 lateMessage
	streams                              map[int]*tappedMessage
	sources                              map[string]*messageSources
	usage                                map[string]UsageMetrics
	anon                                 UsageMetrics
	lastID                               string
	cut, failed, pendingStop             bool
}

func (t *turnTrace) finishBlock() {
	if t.current.kind == "" {
		return
	}
	t.current.text = t.text.String()
	t.current.signature = t.signed.String()
	t.result.blocks = append(t.result.blocks, t.current)
	if t.current.kind == "thinking" && t.thinkingStop != nil {
		t.thinkingStop()
	}
	t.current = replyBlock{}
	t.text.Reset()
	t.signed.Reset()
}

func (t *turnTrace) fromTap(src *messageSources, m *tappedMessage, index int, b replyBlock) {
	if m.blockKind != b.kind || m.blockIndex != index || b.kind == "redacted_thinking" {
		m.blockKind, m.blockIndex = b.kind, index
		if src.tap == nil {
			src.tap = make(map[string]int)
		}
		src.tap[b.kind]++
		m.skipBlock = src.tap[b.kind] <= src.rows[b.kind]
		if !m.skipBlock {
			t.finishBlock()
		}
	}
	if m.skipBlock {
		return
	}
	src.streaming = true
	t.writeBlock(b)
}

func (t *turnTrace) fromRow(src *messageSources, b replyBlock) {
	// A transcript may already contain the text after a thinking block
	// whose signature is still arriving. Do not close that block early.
	if src.streaming {
		src.pending = append(src.pending, b)
		return
	}
	if src.rows == nil {
		src.rows = make(map[string]int)
	}
	src.rows[b.kind]++
	if src.rows[b.kind] > src.tap[b.kind] {
		t.finishBlock()
		t.writeBlock(b)
	}
}

func (t *turnTrace) drainRows(src *messageSources) {
	if src == nil || !src.streaming {
		return
	}
	src.streaming = false
	for _, b := range src.pending {
		t.fromRow(src, b)
	}
	src.pending = nil
	for _, tx := range src.following {
		t.rowContent(tx)
	}
	src.following = nil
}

func (t *turnTrace) writeBlock(b replyBlock) {
	if t.failed {
		return
	}
	if t.current.kind != b.kind || b.kind == "redacted_thinking" || b.kind == "thinking" && t.signed.Len() > 0 && b.text != "" {
		t.finishBlock()
		t.current.kind = b.kind
	}
	t.text.WriteString(b.text)
	t.signed.WriteString(b.signature)
	switch b.kind {
	case "text":
		if t.chunk != nil {
			t.chunk(b.text)
		}
	case "thinking":
		if b.estimated > 0 {
			t.current.estimated = b.estimated
			if t.progress != nil {
				t.progress(b.estimated)
			}
		}
		if b.text != "" && t.thinking != nil {
			t.thinking(b.text)
		}
		if b.signature != "" && t.signature != nil {
			t.signature(b.signature)
		}
	case "redacted_thinking":
		if t.redacted != nil {
			t.redacted(b.text)
		}
	}
}

func (t *turnTrace) message(id string) *messageSources {
	if id == "" {
		id = t.lastID
	}
	if t.sources[id] == nil {
		if id != "" && t.lastID == "" && t.sources[""] != nil {
			t.sources[id] = t.sources[""]
		} else {
			t.sources[id] = new(messageSources)
		}
		if id != t.lastID {
			if t.lastID != "" {
				t.drainRows(t.sources[t.lastID])
			}
			t.lastID = id
			t.result.StopReason = ""
			t.pendingStop = false
			t.cut = false
		}
	}
	return t.sources[id]
}

func (t *turnTrace) applyTap(ev tapEvent) {
	if ev.kind == "quota" {
		t.result.Quota = ev.quota
		return
	}
	m := t.streams[ev.stream]
	if m == nil {
		m = new(tappedMessage)
		t.streams[ev.stream] = m
	}
	if m.ended {
		return
	}
	if ev.kind == "message_start" {
		m.id, m.started = ev.msgID, true
	}
	switch ev.kind {
	case "tool_use", "input_json_delta", "content_block_stop":
		ev.msgID = m.id
		t.inputs.observe(ev)
		if ev.kind == "content_block_stop" && m.blockIndex == ev.index {
			if m.id == t.lastID && !m.skipBlock && m.blockKind == "thinking" {
				t.finishBlock()
			}
			m.blockKind = ""
		}
		return
	}
	if m.id != "" && m.id == t.late.id {
		recordTranscriptUsage(t.usage, &t.anon, m.id, ev.usage)
		m.stopped = true
		return
	}
	switch ev.kind {
	case "cut", "done", "message_stop":
		t.drainRows(t.sources[m.id])
		unfinished := false
		for key := range t.inputs.blocks {
			if key[0] == ev.stream {
				delete(t.inputs.blocks, key)
				unfinished = true
			}
		}
		if ev.kind == "message_stop" {
			m.stopped = true
			if !unfinished && (!m.started || m.reason) {
				return
			}
		} else {
			m.ended = true
			if !unfinished && (m.stopped || !m.started && ev.kind != "cut") {
				return
			}
		}
		// A retry may take over after thinking only. Once text has been
		// published, another attempt would repeat the answer.
		if m.id == "" || m.id == t.lastID {
			t.cut = true
		}
		t.failed = t.failed || m.spoke
		return
	}
	src := t.message(m.id)
	if ev.stream != 0 {
		m.started = true
	}
	switch ev.kind {
	case "message_start", "message_delta":
		recordTranscriptUsage(t.usage, &t.anon, m.id, ev.usage)
		if ev.stopReason != "" {
			m.reason = true
			if m.id == "" || m.id == t.lastID {
				t.result.StopReason = ev.stopReason
			}
		}
	case "text_delta":
		m.spoke = true
		t.fromTap(src, m, ev.index, replyBlock{kind: "text", text: ev.text})
	case "thinking_delta", "thinking":
		t.fromTap(src, m, ev.index, replyBlock{kind: "thinking", text: ev.text, estimated: ev.estimated, signature: ev.signature})
	case "signature_delta":
		t.fromTap(src, m, ev.index, replyBlock{kind: "thinking", signature: ev.text})
	case "redacted_thinking":
		t.fromTap(src, m, ev.index, replyBlock{kind: "redacted_thinking", text: ev.redactedThinking})
	}
}

func (t *turnTrace) applyTranscript(tx transcriptEvent) {
	if tx.kind == "error" {
		t.result.APIStatus, t.result.APIError = tx.errStatus, tx.errText
		if tx.stopReason != "" {
			t.result.StopReason = tx.stopReason
		}
		return
	}
	if tx.kind != "text" {
		return
	}
	for _, tool := range tx.tools {
		t.inputs.record(tx.msgID, tool)
	}
	recordTranscriptUsage(t.usage, &t.anon, tx.msgID, tx.usage)
	if t.late.matches(tx) {
		return
	}
	// The transcript can already have advanced to a later answer while
	// the tap is still delivering the previous message. Preserve order
	// without delaying tool input discovery or token accounting.
	if current := t.sources[t.lastID]; current != nil && current.streaming && tx.msgID != "" && tx.msgID != t.lastID && t.lastID != "" {
		current.following = append(current.following, tx)
		return
	}
	t.rowContent(tx)
}

func (t *turnTrace) rowContent(tx transcriptEvent) {
	src := t.message(tx.msgID)
	if tx.msgID == "" || tx.msgID == t.lastID {
		if tx.stopReason != "" {
			t.result.StopReason = tx.stopReason
		}
		t.pendingStop = tx.pendingStop
	}
	for _, block := range tx.blocks {
		t.fromRow(src, block)
	}
	if tx.thinking != "" || tx.thinkingSig != "" {
		t.fromRow(src, replyBlock{kind: "thinking", text: tx.thinking, signature: tx.thinkingSig})
	}
	for _, rd := range tx.redactedThinking {
		t.fromRow(src, replyBlock{kind: "redacted_thinking", text: rd})
	}
	if tx.text != "" {
		t.fromRow(src, replyBlock{kind: "text", text: tx.text})
	}
}

func (t *turnTrace) open() bool {
	for _, m := range t.streams {
		if m.started && !m.stopped && !m.ended {
			return true
		}
	}
	return len(t.inputs.blocks) > 0
}

func (t *turnTrace) finish() *TurnResult {
	t.drainRows(t.sources[t.lastID])
	t.finishBlock()
	r := &t.result
	var text, thinking, signature strings.Builder
	for _, b := range r.blocks {
		switch b.kind {
		case "text":
			text.WriteString(b.text)
		case "thinking":
			thinking.WriteString(b.text)
			signature.WriteString(b.signature)
		case "redacted_thinking":
			r.RedactedThinking = append(r.RedactedThinking, b.text)
		}
	}
	r.Text, r.Thinking, r.ThinkingSig = text.String(), thinking.String(), signature.String()
	if u, ok := t.usage[t.late.id]; ok {
		prev := t.late.usage
		t.usage[t.late.id] = UsageMetrics{InputTokens: max(0, u.InputTokens-prev.InputTokens), OutputTokens: max(0, u.OutputTokens-prev.OutputTokens), CacheReadTokens: max(0, u.CacheReadTokens-prev.CacheReadTokens), CacheCreationTokens: max(0, u.CacheCreationTokens-prev.CacheCreationTokens)}
	}
	billed := sumMessageUsages(t.usage, t.anon)
	r.Usage = billed
	if last, ok := t.usage[t.lastID]; ok {
		last.OutputTokens = billed.OutputTokens
		r.Usage = last
		if last != billed {
			r.billed = &billed
		}
	}
	return r
}

func (s *TUISession) collectFromTranscript(ctx context.Context, onChunk func(string)) (*TurnResult, error) {
	s.mu.Lock()
	t := turnTrace{chunk: onChunk, thinking: s.onThinking, signature: s.onSignature, progress: s.onProgress, redacted: s.onRedacted,
		thinkingStop: s.onThinkingStop, late: s.late, usage: make(map[string]UsageMetrics), streams: make(map[int]*tappedMessage), sources: make(map[string]*messageSources)}
	if t.late.id != "" {
		// Maintain the high-water mark through partial updates of a late
		// message. finish subtracts the usage already reported.
		t.usage[t.late.id] = t.late.usage
	}
	calls := s.deferred
	s.deferred = nil
	s.late = lateMessage{}
	if s.activeLease != nil && len(calls) > 0 {
		s.activeLease.pool.deferCalls(s.SessionID, calls, false)
	}
	s.mu.Unlock()

	var quiet <-chan time.Time
	var timer *time.Timer
	wait := func() {
		if timer == nil {
			timer = time.NewTimer(callFirst)
		} else {
			timer.Reset(callFirst)
		}
		quiet = timer.C
	}
	if len(calls) > 0 {
		wait()
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	// While a watcher flushes either file it may have to enqueue more
	// events than fit its channel. Keep receiving until both have drained.
	var flushed chan struct{}
	var terminal, extraWindow bool
	applyRow := func(tx transcriptEvent) {
		t.applyTranscript(tx)
		terminal = terminal || tx.kind == "done" || tx.kind == "error"
	}
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.done:
			return nil, errors.New("claude interactive TUI exited before turn completed")
		case ev := <-s.tapEventCh:
			t.applyTap(ev)
		case ev := <-s.toolCallCh:
			calls = append(calls, ev)
			if quiet == nil && !extraWindow {
				wait()
			}
		case <-quiet:
			quiet = nil
		case tx := <-s.txEventCh:
			applyRow(tx)
		case <-flushed:
			flushed = nil
			for len(s.tapEventCh) > 0 {
				t.applyTap(<-s.tapEventCh)
			}
			for len(s.txEventCh) > 0 {
				applyRow(<-s.txEventCh)
			}
			if t.result.APIStatus >= 400 {
				return t.finish(), nil
			}
			if t.failed || t.cut && len(calls) > 0 || terminal && (t.open() || t.cut || t.pendingStop && t.result.StopReason == "") {
				t.result.APIStatus, t.result.APIError = 502, "Claude stream ended before the message completed"
				t.result.StopReason = ""
				return t.finish(), nil
			}
			if !terminal && (quiet != nil || t.open() || t.cut) {
				continue
			}
			s.mu.Lock()
			for len(s.toolCallCh) > 0 {
				calls = append(calls, <-s.toolCallCh)
			}
			if len(calls) > 0 {
				ready, waiting, msg := t.inputs.batch(calls, s.toolNames, t.late)
				if len(waiting) > 0 && !terminal && (!extraWindow || len(ready) == 0) {
					s.mu.Unlock()
					if !extraWindow {
						extraWindow = true
						wait()
					}
					continue
				}
				if len(ready) == 0 || terminal && len(waiting) > 0 {
					s.mu.Unlock()
					return nil, errors.New("Claude turn ended before tool input was complete")
				}
				clear(s.anticipated)
				if err := s.reserveSiblings(calls, ready, waiting); err != nil {
					s.mu.Unlock()
					return nil, err
				}
				s.late = t.late.afterCalls(msg, ready, t.usage[msg])
				// A callback can precede its tool_use row. Carry the most
				// recent partial count, but deduct it only after an ID match.
				if msg == "" && t.lastID != "" {
					s.late.candidate, s.late.usage = t.lastID, t.usage[t.lastID]
				} else if msg == "" && t.late.candidate != "" && t.late.id == "" {
					s.late.usage = t.late.usage
				}
				t.result.ToolCall, t.result.ToolCalls, t.result.StopReason = &ready[0], ready, "tool_use"
			} else {
				clear(s.anticipated)
				s.acceptingTools = false
				if t.result.StopReason == "" {
					t.result.StopReason = "end_turn"
				}
			}
			s.mu.Unlock()
			return t.finish(), nil
		}
		if flushed == nil && (terminal || t.failed || len(calls) > 0 && quiet == nil && !t.open()) {
			flushed = make(chan struct{})
			go func(done chan struct{}, withCalls bool) {
				s.flushTapOnce()
				if withCalls {
					s.flushTranscriptOnce()
				}
				close(done)
			}(flushed, len(calls) > 0)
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
		base := filepath.Base(projDir)
		if strings.Contains(base, "claude-run-") || strings.Contains(base, "apiary-tui-") {
			_ = os.RemoveAll(projDir)
		}
	}
	if s.Cwd != "" {
		esc := escapeClaudeProjectDir(s.Cwd)
		_ = os.RemoveAll(filepath.Join(os.TempDir(), fmt.Sprintf("claude-%d", os.Getuid()), esc))
	}
}

// SweepStaleProjectDirs cleans up orphaned `claude-run-*` / legacy `apiary-tui-*` transcript directories from prior worker crashes.
func SweepStaleProjectDirs() {
	projectsRoot := filepath.Join(claudeConfigDirFromEnv(), "projects")
	entries, err := os.ReadDir(projectsRoot)
	if err == nil {
		for _, e := range entries {
			if e.IsDir() && (strings.Contains(e.Name(), "claude-run-") || strings.Contains(e.Name(), "apiary-tui-")) {
				_ = os.RemoveAll(filepath.Join(projectsRoot, e.Name()))
			}
		}
	}
	tmpEntries, err := os.ReadDir(os.TempDir())
	if err == nil {
		for _, e := range tmpEntries {
			if e.IsDir() && (strings.HasPrefix(e.Name(), "claude-run-") || strings.HasPrefix(e.Name(), "claude-images-") ||
				strings.HasPrefix(e.Name(), "apiary-tui-") || strings.HasPrefix(e.Name(), "apiary-images-")) {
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
	snapshots       map[turnKey]*transcriptSnapshot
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
	return p.acquireOrStart(ctx, claudeBin, mcpHelperBin, callbackBase, sessionID, model, tools, nil, false)
}

func (p *TUISessionPool) acquireOrStart(ctx context.Context, claudeBin, mcpHelperBin, callbackBase, sessionID, model string, tools []mcpTool, snap *transcriptSnapshot, webSearch bool) (*TUISession, error) {
	unlockSession := p.acquireSessionLock(sessionID)
	defer unlockSession()

	p.mu.Lock()
	existing := p.sessions[sessionID]
	var staleExisting *TUISession
	var onEvict func(string)
	if existing != nil {
		incompatible := existing.webSearch != webSearch || (model != "" && existing.Model != "" && existing.Model != model) ||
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
	s, err := startTUISession(claudeBin, mcpHelperBin, callbackBase, sessionID, model, tools, snap, webSearch)
	if err != nil && snap != nil && ctx.Err() == nil {
		s, err = startTUISession(claudeBin, mcpHelperBin, callbackBase, sessionID, model, tools, nil, webSearch)
	}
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
	p.closeSessionIfCurrent(sessionID, nil)
}

// An expired callback can finish after replay has already reused its ID.
func (p *TUISessionPool) closeSessionIfCurrent(sessionID string, expected *TUISession) {
	p.mu.Lock()
	s := p.sessions[sessionID]
	if expected != nil && s != expected {
		p.mu.Unlock()
		return
	}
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
	p.snapshots = nil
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
			p.pruneSnapshotsLocked(now)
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
