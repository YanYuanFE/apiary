package claudebridge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// WorkerConfig configures the in-pod apiary-worker HTTP handler.
type WorkerConfig struct {
	ClaudeBin       string        // e.g. /runtimes/claude/2.1.333/claude
	MCPHelperBin    string        // e.g. /usr/local/bin/apiary-mcp-helper
	DefaultMode     RunMode       // ModeInteractiveTUI (primary) or ModePrintFallback
	MaxActive       int           // default 2 (or < 0 for unlimited active inside worker, bounded by MaxProcesses)
	MaxParked       int           // default 16
	MaxProcesses    int           // default auto-sized from cgroup memory room
	ParkLongest     time.Duration // default 5m
	RoomParkLongest time.Duration // default 1m minimum parked age before room eviction
	RSSBudgetBytes  int64         // default max(containerLimit/2, 384MiB)
	IdleWindow      time.Duration // default 250ms mock-PTY quiet window
	CallbackBase    string        // e.g. http://127.0.0.1:17070 (for local MCP callback inside pod)
}

// WorkerHandler executes incoming /v1/messages, /v1/chat/completions, and /v1/responses turns
// against the official Claude CLI while enforcing dual active/parked quotas, empty temp cwd,
// disabled native tools, interactive claudetui PTY sessions (1x quota) with -p fallback, and MCP Park/Wakeup.
type WorkerHandler struct {
	cfg     WorkerConfig
	pool    *SlotPool
	tuiPool *TUISessionPool
}

func NewWorkerHandler(cfg WorkerConfig) *WorkerHandler {
	if cfg.DefaultMode == "" {
		cfg.DefaultMode = ModeInteractiveTUI
	}
	if cfg.MCPHelperBin == "" {
		cfg.MCPHelperBin = "/usr/local/bin/apiary-mcp-helper"
	}
	if cfg.IdleWindow <= 0 {
		cfg.IdleWindow = 250 * time.Millisecond
	}
	SweepStaleProjectDirs()
	pool := NewSlotPool(cfg.MaxActive, cfg.MaxParked, cfg.ParkLongest)
	tuiPool := NewTUISessionPoolWithConfig(TUISessionPoolConfig{
		MaxProcesses:    cfg.MaxProcesses,
		IdleTTL:         60 * time.Minute,
		RoomParkLongest: cfg.RoomParkLongest,
		RSSBudgetBytes:  cfg.RSSBudgetBytes,
	})
	tuiPool.SetOnEvict(func(sessionID string) {
		pool.SupersedeSession(sessionID)
	})
	return &WorkerHandler{
		cfg:     cfg,
		pool:    pool,
		tuiPool: tuiPool,
	}
}

func (h *WorkerHandler) Pool() *SlotPool { return h.pool }

func (h *WorkerHandler) Close() {
	if h.tuiPool != nil {
		h.tuiPool.CloseAll()
	}
}

// Register mounts worker endpoints on mux.
func (h *WorkerHandler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		active, parked := h.pool.Stats()
		bin := h.resolveClaudeBin()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":     "ok",
			"service":    "apiary-worker",
			"uid":        os.Getuid(),
			"mode":       h.cfg.DefaultMode,
			"active":     active,
			"parked":     parked,
			"claude_bin": bin,
			"claude_ok":  bin != "",
		})
	})

	mux.HandleFunc("/_internal/mcp-call", h.handleMCPCall)
	mux.HandleFunc("/_internal/usage", h.handleUsage)

	mux.HandleFunc("/_internal/wakeup/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		callID := strings.TrimPrefix(r.URL.Path, "/_internal/wakeup/")
		payload, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		pc, lease, err := h.pool.WakeupLease(callID, payload)
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		if s := h.tuiPool.Get(pc.SessionID); s != nil {
			s.ClearParked()
		}
		// Direct internal wakeup immediately releases the temporary lease when caller is not streaming.
		lease.Release()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"woken": pc.CallID, "session_id": pc.SessionID})
	})

	mux.HandleFunc("/v1/messages", h.handleMessages)
	mux.HandleFunc("/v1/chat/completions", h.handleMessages)
	mux.HandleFunc("/v1/responses", h.handleMessages)
}

func (h *WorkerHandler) handleMCPCall(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	sessionID := strings.TrimSpace(r.URL.Query().Get("session_id"))
	sess := h.tuiPool.Get(sessionID)
	if sess == nil || !sess.IsWaitingTurn() {
		http.Error(w, "no active waiting turn for session", http.StatusConflict)
		return
	}

	raw, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var params struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
		Meta      map[string]any  `json:"_meta"`
	}
	if err := json.Unmarshal(raw, &params); err != nil || strings.TrimSpace(params.Name) == "" {
		http.Error(w, "invalid mcp tools/call params", http.StatusBadRequest)
		return
	}

	callID := ""
	if params.Meta != nil {
		if id, ok := params.Meta["claudecode/toolUseId"].(string); ok {
			callID = strings.TrimSpace(id)
		}
	}
	if callID == "" {
		callID = newToolCallID()
	}
	parkCtx, cancel := context.WithTimeout(r.Context(), h.pool.parkLongest)
	defer cancel()

	pc, err := h.pool.ParkLease(callID, sessionID, sess.ActiveLease(), cancel)
	if err != nil {
		http.Error(w, err.Error(), http.StatusTooManyRequests)
		return
	}
	defer h.pool.Unpark(callID)

	if !sess.NotifyToolCall(ToolCallEvent{
		CallID:    callID,
		Name:      params.Name,
		Arguments: params.Arguments,
	}) {
		http.Error(w, "turn no longer waiting for tool call", http.StatusConflict)
		return
	}
	h.tuiPool.SignalRoom()

	resultPayload, err := pc.Wait(parkCtx)
	if err != nil {
		// Close the expired/abandoned parked TUI session so Claude never runs an unleased phantom turn in the background!
		// If the caller later sends tool_result, ReplayPrompt seamlessly resumes on a fresh session.
		h.tuiPool.CloseSession(sessionID)
		http.Error(w, "parked tool call timed out or superseded", http.StatusGatewayTimeout)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(resultPayload)
}

func newToolCallID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "toolu_" + hex.EncodeToString(b)
}

func (h *WorkerHandler) resolveClaudeBin() string {
	if h.cfg.ClaudeBin != "" {
		if st, err := os.Stat(h.cfg.ClaudeBin); err == nil && !st.IsDir() {
			return h.cfg.ClaudeBin
		}
	}
	if p, err := exec.LookPath("claude"); err == nil {
		return p
	}
	if matches, err := filepath.Glob("/runtimes/claude/*/claude"); err == nil && len(matches) > 0 {
		for i := len(matches) - 1; i >= 0; i-- {
			if st, err := os.Stat(matches[i]); err == nil && !st.IsDir() {
				return matches[i]
			}
		}
	}
	return ""
}

func (h *WorkerHandler) handleMessages(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	turn := parseCanonicalTurn(r.URL.Path, rawBody)
	if turn.UnsupportedImageErr != "" {
		writeWorkerErr(w, http.StatusBadRequest, "invalid_request_error", "unsupported_image_source", turn.UnsupportedImageErr)
		return
	}

	// 1. Tool-Result Wakeup Fast Path (atomic batch wakeup across single or N parallel tool_result blocks).
	// Modeled after Magpie: if the parked call or TUI session expired or was evicted for process room,
	// seamlessly fall back to starting a fresh turn with full conversation + tool_result replay!
	var heldLease *ActiveLease
	replayedFromExpiredPark := false
	if len(turn.ToolResults) > 0 {
		resumedSessionID, lease, werr := h.pool.WakeupBatch(turn.ToolResults)
		if werr != nil {
			if errors.Is(werr, ErrActiveQuotaFull) {
				writeWorkerErr(w, http.StatusTooManyRequests, "rate_limit_error", "hive_busy", werr.Error())
				return
			}
			replayedFromExpiredPark = true
		} else {
			sess := h.tuiPool.AcquireExisting(resumedSessionID)
			if sess != nil {
				defer resumedLeaseRelease(lease, sess, h.tuiPool)
				parked, _ := h.respondFromTUITurn(r.Context(), w, turn, resumedSessionID, sess, lease, true)
				if !parked && sess.ExceedsRSSBudget(h.tuiPool.RSSBudgetBytes()) {
					h.tuiPool.CloseSession(resumedSessionID)
				}
				return
			}
			// Parked TUI session exited or was closed; keep already-acquired lease directly for replay!
			heldLease = lease
			replayedFromExpiredPark = true
		}
		if replayedFromExpiredPark && turn.ReplayPrompt != "" {
			turn.Prompt = turn.ReplayPrompt
		}
	}

	// 2. Acquire tracked ActiveLease for a new (or replayed) turn if not already held from WakeupBatch.
	lease := heldLease
	if lease == nil {
		var err error
		lease, err = h.pool.AcquireLease()
		if err != nil {
			writeWorkerErr(w, http.StatusTooManyRequests, "rate_limit_error", "hive_busy", err.Error())
			return
		}
	}
	defer lease.Release()

	claudeBin := h.resolveClaudeBin()
	if claudeBin == "" {
		writeWorkerErr(w, http.StatusServiceUnavailable, "api_error", "claude_binary_missing", "official claude binary not staged in /runtimes/claude")
		return
	}

	sessionID := strings.TrimSpace(r.Header.Get("X-Apiary-Session-Id"))
	isEphemeral := false
	if replayedFromExpiredPark && sessionID != "" {
		// Clean up any stale session registered under the caller's sessionID, then reuse sessionID seamlessly.
		h.tuiPool.CloseSession(sessionID)
	}
	if sessionID == "" {
		sessionID = "sess_" + newToolCallID()
		isEphemeral = true
	}

	wantMode := h.cfg.DefaultMode
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Apiary-Run-Mode")), string(ModePrintFallback)) {
		wantMode = ModePrintFallback
	}
	// PDF documents (application/pdf) and explicit thinking:disabled require `-p` mode
	// (stream-json native `type: "document"` and `--thinking disabled` CLI flag).
	if len(turn.Tools) == 0 && (turn.ThinkingDisabled || turnHasPDF(turn)) {
		wantMode = ModePrintFallback
	}

	// 3. Primary execution path: interactive claudetui PTY session (1x quota — including Base64 images via PTY file-path paste!).
	if wantMode == ModeInteractiveTUI {
		cliModel := normalizeClaudeCLIModel(turn.Model, len(turn.Prompt))
		sess, serr := h.tuiPool.AcquireOrStart(r.Context(), claudeBin, h.cfg.MCPHelperBin, h.cfg.CallbackBase, sessionID, cliModel, turn.Tools)
		if serr == nil {
			released := false
			releaseSess := func() {
				if !released {
					released = true
					sess.ReleaseTurn()
					h.tuiPool.SignalRoom()
				}
			}
			defer releaseSess()

			parked, fallbackPrint := h.respondFromTUITurn(r.Context(), w, turn, sessionID, sess, lease, false)
			if fallbackPrint {
				releaseSess()
				h.tuiPool.CloseSession(sessionID)
				h.runPrintFallback(r.Context(), w, claudeBin, sessionID, turn, lease)
				return
			}
			if !parked && (isEphemeral || sess.ExceedsRSSBudget(h.tuiPool.RSSBudgetBytes())) {
				h.tuiPool.CloseSession(sessionID)
			}
			return
		}
		// Never bypass container process room into unbounded `-p` processes when room is full or tools are active!
		if errors.Is(serr, ErrProcessRoomFull) || errors.Is(serr, context.Canceled) || errors.Is(serr, context.DeadlineExceeded) || len(turn.Tools) > 0 {
			writeWorkerErr(w, http.StatusServiceUnavailable, "api_error", "hive_room_full", serr.Error())
			return
		}
	}

	// 4. Fallback execution path (`claude -p`), also strictly bounded by the container process room!
	h.runPrintFallback(r.Context(), w, claudeBin, sessionID, turn, lease)
}

func resumedLeaseRelease(lease *ActiveLease, sess *TUISession, pool *TUISessionPool) {
	sess.ReleaseTurn()
	pool.SignalRoom()
	lease.Release()
}

func (h *WorkerHandler) respondFromTUITurn(ctx context.Context, w http.ResponseWriter, turn CanonicalTurn, sessionID string, sess *TUISession, lease *ActiveLease, resumed bool) (parked bool, fallbackPrint bool) {
	if turn.Stream {
		sw := newSSEWriter(w, turn.Endpoint, turn.Model, sessionID)
		opts := TurnOptions{
			Effort:      turn.Effort,
			OnThinking:  sw.WriteThinkingDelta,
			OnSignature: sw.WriteSignatureDelta,
		}
		var (
			res *TurnResult
			err error
		)
		if resumed {
			res, err = sess.WaitResumedTurnWithOptions(ctx, lease, h.cfg.IdleWindow, sw.WriteTextDelta, opts)
		} else {
			res, err = sess.SendTurnWithOptions(ctx, turn.Prompt, turn.Images, lease, h.cfg.IdleWindow, sw.WriteTextDelta, opts)
		}
		if err != nil {
			if errors.Is(err, errImageNotTaken) && !sw.started && len(turn.Tools) == 0 {
				return false, true
			}
			h.tuiPool.CloseSession(sessionID)
			if ctx.Err() == nil && !sw.started {
				status := http.StatusBadGateway
				if strings.Contains(err.Error(), "invalid base64 image") {
					status = http.StatusBadRequest
				}
				writeWorkerErr(w, status, "api_error", "tui_turn_error", err.Error())
			}
			return false, false
		}
		if res.APIStatus >= 400 {
			if !sw.started {
				writeWorkerErr(w, res.APIStatus, "api_error", "upstream_error", res.APIError)
				return false, false
			}
			sw.WriteTextDelta("\n[Error: " + res.APIError + "]")
		} else if !sw.started && strings.TrimSpace(res.Text) == "" && strings.TrimSpace(res.Thinking) == "" && len(res.ToolCalls) == 0 {
			// Match Magpie claude_subscription.go: never return HTTP 200 on an empty reply;
			// surface 502 before headers commit so the gateway can fail over cleanly.
			writeWorkerErr(w, http.StatusBadGateway, "api_error", "empty_reply", "Claude returned an empty response")
			return false, false
		}
		sw.Finish(sessionID, res)
		return len(res.ToolCalls) > 0, false
	}

	var (
		res *TurnResult
		err error
	)
	opts := TurnOptions{Effort: turn.Effort}
	if resumed {
		res, err = sess.WaitResumedTurnWithOptions(ctx, lease, h.cfg.IdleWindow, nil, opts)
	} else {
		res, err = sess.SendTurnWithOptions(ctx, turn.Prompt, turn.Images, lease, h.cfg.IdleWindow, nil, opts)
	}
	if err != nil {
		if errors.Is(err, errImageNotTaken) && len(turn.Tools) == 0 {
			return false, true
		}
		h.tuiPool.CloseSession(sessionID)
		status := http.StatusBadGateway
		if strings.Contains(err.Error(), "invalid base64 image") {
			status = http.StatusBadRequest
		}
		writeWorkerErr(w, status, "api_error", "tui_turn_error", err.Error())
		return false, false
	}
	if res.APIStatus >= 400 {
		writeWorkerErr(w, res.APIStatus, "api_error", "upstream_error", res.APIError)
		return false, false
	}
	if strings.TrimSpace(res.Text) == "" && strings.TrimSpace(res.Thinking) == "" && len(res.ToolCalls) == 0 {
		writeWorkerErr(w, http.StatusBadGateway, "api_error", "empty_reply", "Claude returned an empty response")
		return false, false
	}
	writeJSONTurnResponse(w, turn.Endpoint, turn.Model, sessionID, res)
	return len(res.ToolCalls) > 0, false
}

func (h *WorkerHandler) runPrintFallback(ctx context.Context, w http.ResponseWriter, claudeBin, sessionID string, turn CanonicalTurn, lease *ActiveLease) {
	releaseProc, err := h.tuiPool.AcquireProcessSlot(ctx, 2*time.Second)
	if err != nil {
		writeWorkerErr(w, http.StatusServiceUnavailable, "api_error", "hive_room_full", err.Error())
		return
	}
	defer releaseProc()

	cwd, err := os.MkdirTemp("", "apiary-turn-*")
	if err != nil {
		writeWorkerErr(w, http.StatusInternalServerError, "api_error", "tempdir_error", err.Error())
		return
	}
	defer os.RemoveAll(cwd)

	var mcpPath string
	if h.cfg.MCPHelperBin != "" && h.cfg.CallbackBase != "" && len(turn.Tools) > 0 {
		cbURL := strings.TrimRight(h.cfg.CallbackBase, "/") + "/_internal/mcp-call?session_id=" + sessionID
		mcpPath, _, _ = WriteMCPConfig(cwd, h.cfg.MCPHelperBin, cbURL, turn.Tools)
	}

	cliModel := normalizeClaudeCLIModel(turn.Model, len(turn.Prompt))
	args := BuildClaudeArgs(ModePrintFallback, cliModel, mcpPath)
	if turn.Effort != "" {
		args = append(args, "--effort", turn.Effort)
	}
	if turn.ThinkingDisabled {
		args = append(args, "--thinking", "disabled")
	}
	var stdinReader io.Reader
	if len(turn.Images) > 0 {
		args = append(args, "--input-format", "stream-json")
		stdinBytes, merr := BuildStreamJSONUserLine(turn)
		if merr != nil {
			writeWorkerErr(w, http.StatusBadRequest, "invalid_request_error", "image_encode_error", merr.Error())
			return
		}
		stdinReader = bytes.NewReader(stdinBytes)
	} else {
		args = append(args, "--", turn.Prompt)
	}

	cmd := exec.CommandContext(ctx, claudeBin, args...)
	cmd.Dir = cwd
	cmd.Env = cleanTUIEnv()
	if stdinReader != nil {
		cmd.Stdin = stdinReader
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		writeWorkerErr(w, http.StatusInternalServerError, "api_error", "pipe_error", err.Error())
		return
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		writeWorkerErr(w, http.StatusInternalServerError, "api_error", "spawn_error", fmt.Sprintf("start claude: %v", err))
		return
	}

	res := parsePrintStreamOutput(ctx, stdout, turn.Stream, func() *sseWriter {
		return newSSEWriter(w, turn.Endpoint, turn.Model, sessionID)
	})
	waitErr := cmd.Wait()

	if res.APIStatus >= 400 {
		if !res.streamStarted {
			writeWorkerErr(w, res.APIStatus, "api_error", "upstream_error", res.APIError)
		}
		return
	}
	if waitErr != nil && res.Text == "" && !res.streamStarted {
		errMsg := strings.TrimSpace(stderr.String())
		if errMsg == "" {
			errMsg = waitErr.Error()
		}
		status := inferUpstreamStatusFromText(errMsg)
		writeWorkerErr(w, status, "api_error", "cli_exit_error", errMsg)
		return
	}

	if !turn.Stream {
		writeJSONTurnResponse(w, turn.Endpoint, turn.Model, sessionID, &res.TurnResult)
	}
}

type printParseOutcome struct {
	TurnResult
	streamStarted bool
}

// parsePrintStreamOutput parses `claude -p --output-format stream-json` NDJSON rows cleanly
// (also handling plain-text mock test scripts gracefully).
func parsePrintStreamOutput(ctx context.Context, r io.Reader, stream bool, makeSSE func() *sseWriter) printParseOutcome {
	var out printParseOutcome
	out.StopReason = "end_turn"
	var textBuf strings.Builder
	var sw *sseWriter

	emitDelta := func(delta string) {
		if delta == "" {
			return
		}
		textBuf.WriteString(delta)
		if stream {
			if sw == nil {
				sw = makeSSE()
				out.streamStarted = true
			}
			sw.WriteTextDelta(delta)
		}
	}

	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	for sc.Scan() {
		if ctx.Err() != nil {
			break
		}
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var row struct {
			Type      string          `json:"type"`
			IsError   bool            `json:"is_error"`
			Result    string          `json:"result"`
			APIStatus int             `json:"api_error_status"`
			Text      string          `json:"text"`
			Message   json.RawMessage `json:"message"`
		}
		if json.Unmarshal([]byte(line), &row) != nil || row.Type == "" {
			emitDelta(line)
			continue
		}
		switch row.Type {
		case "assistant":
			if row.Text != "" {
				emitDelta(row.Text)
				continue
			}
			var m struct {
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
				Usage UsageMetrics `json:"usage"`
			}
			if json.Unmarshal(row.Message, &m) == nil {
				for _, c := range m.Content {
					if c.Type == "text" && c.Text != "" {
						emitDelta(c.Text)
					}
				}
				if m.Usage.InputTokens > 0 {
					out.Usage.InputTokens = m.Usage.InputTokens
				}
				out.Usage.OutputTokens += m.Usage.OutputTokens
				out.Usage.CacheCreationTokens += m.Usage.CacheCreationTokens
				out.Usage.CacheReadTokens += m.Usage.CacheReadTokens
			}
		case "result":
			if row.IsError {
				out.APIError = row.Result
				out.APIStatus = row.APIStatus
				if out.APIStatus == 0 {
					out.APIStatus = inferUpstreamStatusFromText(row.Result)
				}
			} else if textBuf.Len() == 0 && row.Result != "" {
				emitDelta(row.Result)
			}
		}
	}

	out.Text = strings.TrimSpace(textBuf.String())
	if sw != nil {
		sw.Finish("", &out.TurnResult)
	}
	return out
}

func inferUpstreamStatusFromText(msg string) int {
	low := strings.ToLower(msg)
	switch {
	case strings.Contains(low, "401") ||
		strings.Contains(low, "unauthorized") ||
		strings.Contains(low, "invalid bearer") ||
		strings.Contains(low, "oauth token has expired") ||
		strings.Contains(low, "oauth session expired") ||
		strings.Contains(low, "oauth token revoked") ||
		strings.Contains(low, "token has been revoked") ||
		strings.Contains(low, "not logged in") ||
		strings.Contains(low, "please run /login") ||
		strings.Contains(low, "requires login"):
		return http.StatusUnauthorized
	case strings.Contains(low, "403") ||
		strings.Contains(low, "forbidden") ||
		strings.Contains(low, "organization has been disabled") ||
		strings.Contains(low, "account is on hold") ||
		strings.Contains(low, "disabled claude subscription access") ||
		strings.Contains(low, "oauth authentication is currently not allowed") ||
		strings.Contains(low, "receive replies from claude") ||
		strings.Contains(low, "receive responses from claude"):
		return http.StatusForbidden
	case strings.Contains(low, "429") ||
		strings.Contains(low, "rate limit") ||
		strings.Contains(low, "usage limit") ||
		strings.Contains(low, "hit your limit") ||
		strings.Contains(low, "out of extra usage") ||
		(strings.Contains(low, "limit") && strings.Contains(low, "resets ")):
		return http.StatusTooManyRequests
	case strings.Contains(low, "529") || strings.Contains(low, "overloaded"):
		return 529
	default:
		return http.StatusBadGateway
	}
}

func writeWorkerErr(w http.ResponseWriter, status int, typ, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"type":    typ,
			"code":    code,
			"message": msg,
		},
	})
}

func filteredWorkerEnv() []string {
	var env []string
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		upper := strings.ToUpper(name)
		if strings.HasPrefix(upper, "APIARY_MASTER_") ||
			strings.HasPrefix(upper, "APIARY_ADMIN_") ||
			strings.HasPrefix(upper, "APIARY_SEMANTIC_") ||
			strings.HasPrefix(upper, "APIARY_ACCESS_") ||
			strings.HasPrefix(upper, "ANTHROPIC_") {
			continue
		}
		env = append(env, entry)
	}
	env = append(env, "DISABLE_AUTOUPDATER=1")
	return env
}

// WorkerSocketPath returns the deterministic host-side Unix socket path for an account's worker.
func WorkerSocketPath(dataDir, accountID string) string {
	return filepath.Join(dataDir, "workers", accountID, "worker.sock")
}
