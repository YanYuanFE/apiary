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
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/runtime"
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
	printOnly sync.Map // system prompt fingerprint -> expiry
	cfg       WorkerConfig
	pool      *SlotPool
	tuiPool   *TUISessionPool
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
	if sess == nil || (!sess.acceptsCallback() && !(sess.IsWaitingTurn() && sess.isRefuseTools())) {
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

	if sess.IsWaitingTurn() && sess.handleStructuredOutput(w, params.Name, params.Arguments) {
		return
	}
	if refuse, reason := sess.refuseToolsInfo(); refuse {
		if strings.TrimSpace(reason) == "" {
			reason = "Tool calls are not allowed for this turn."
		}
		payload, _ := json.Marshal(map[string]any{
			"isError": true,
			"content": []map[string]any{{"type": "text", "text": reason}},
		})
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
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
	clientName, allowed := sess.callbackName(callID, params.Name)
	if !allowed {
		http.Error(w, "tool not offered for this turn", http.StatusBadRequest)
		return
	}
	parkCtx, cancel := context.WithTimeout(r.Context(), h.pool.parkLongest)
	defer cancel()

	pc, err := sess.parkCallback(h.pool, ToolCallEvent{
		CallID: callID, Name: clientName, Arguments: params.Arguments,
	}, cancel)
	if errors.Is(err, errTurnNotWaiting) {
		http.Error(w, "turn no longer waiting for tool call", http.StatusConflict)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusTooManyRequests)
		return
	}
	defer h.pool.UnparkIfCurrent(callID, pc)
	h.tuiPool.SignalRoom()

	resultPayload, err := pc.Wait(parkCtx)
	if err != nil {
		// Close the expired/abandoned parked TUI session so Claude never runs an unleased phantom turn in the background!
		// If the caller later sends tool_result, ReplayPrompt seamlessly resumes on a fresh session.
		h.tuiPool.closeSessionIfCurrent(sessionID, sess)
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
	var candidates []string
	if matches, err := filepath.Glob("/runtimes/claude/*/claude"); err == nil && len(matches) > 0 {
		for i := len(matches) - 1; i >= 0; i-- {
			if st, err := os.Stat(matches[i]); err == nil && !st.IsDir() {
				candidates = append(candidates, matches[i])
			}
		}
	}
	if p, err := exec.LookPath("claude"); err == nil {
		candidates = append(candidates, p)
	}
	if len(candidates) == 0 {
		return ""
	}
	// Prefer a Claude Code binary that honors BUN_OPTIONS=--preload so tap.js loads
	// (guarding against Claude Code 2.1.339+ silently ignoring BUN_OPTIONS, Magpie fe2032dc5).
	for _, c := range candidates {
		if loads, known := runtime.ProbePreload(c); known && loads {
			return c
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
	turn.setScope(r.Header.Get("X-Apiary-Gateway-Key-Id"), r.Header.Get("X-Apiary-Conversation"))
	if turn.ToolError != "" {
		writeWorkerErr(w, 400, "invalid_request_error", "invalid_tools", turn.ToolError)
		return
	}
	if turn.outputError != nil {
		writeWorkerErr(w, 400, "invalid_request_error", "invalid_json_schema", turn.outputError.Error())
		return
	}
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
		var resumedSessionID string
		var finish func(bool)
		var lease *ActiveLease
		werr := ErrParkedNotFound
		expected := r.Header.Get("X-Apiary-Session-Id")
		sess := h.tuiPool.Get(expected)
		joinOnly := r.Header.Get("X-Apiary-Join-Wakeup") == "1"
		follows := sess != nil && sess.follows(turn)
		liveOnly := r.Header.Get("X-Apiary-Live-Only") == "1"
		if (joinOnly || liveOnly) && !follows {
			writeWorkerErr(w, 400, "invalid_request_error", "tool_batch_mismatch", "Cannot join this tool batch")
			return
		}
		if sess != nil && !follows {
			if sess.compactedBy(turn) && h.pool.ownsBatch(expected, turn.ToolResults) {
				h.tuiPool.closeSessionIfCurrent(expected, sess)
			} else {
				w.Header().Set("X-Apiary-Keep-Parked", "1")
			}
			r.Header.Del("X-Apiary-Session-Id")
		} else if expected != "" || r.Header.Get("X-Apiary-Gateway-Key-Id") == "" {
			if sess != nil {
				sess.remapResults(&turn)
				batch, owner, err := sess.joinResults(r.Context(), &turn)
				if err != nil {
					writeWorkerErr(w, 400, "invalid_request_error", "incomplete_tool_results", err.Error())
					return
				}
				if joinOnly && batch == nil {
					writeWorkerErr(w, 400, "invalid_request_error", "tool_batch_mismatch", "No pending parallel tool calls")
					return
				}
				if batch != nil {
					// Once combined, separate submissions cannot be replayed
					// independently on another worker.
					if batch.shared {
						w.Header().Set("X-Apiary-Shared-Turn", "1")
					}
					if !owner {
						batch.reply(r.Context(), w, turn, expected)
						return
					}
					turn.batch = batch
					defer sess.completeBatch(batch)
				}
			}
			resumedSessionID, lease, finish, werr = h.pool.claimBatch(turn.ToolResults, expected)
			if errors.Is(werr, errPartialBatch) {
				turn.batch.reject(w, 400, "invalid_request_error", "incomplete_tool_results", werr.Error())
				return
			}
		}
		if werr != nil {
			if joinOnly && turn.batch == nil {
				writeWorkerErr(w, 400, "invalid_request_error", "tool_batch_mismatch", werr.Error())
				return
			}
			if errors.Is(werr, ErrActiveQuotaFull) {
				w.Header().Set("X-Apiary-Keep-Parked", "1")
				turn.batch.reject(w, http.StatusTooManyRequests, "rate_limit_error", "hive_busy", werr.Error())
				return
			}
			replayedFromExpiredPark = true
		} else {
			defer func() {
				if finish != nil {
					finish(false)
				}
			}()
			sess := h.tuiPool.AcquireExisting(resumedSessionID)
			if sess != nil {
				defer lease.Release()
				var parked bool
				defer func() { h.finishTUITurn(sess, parked, true) }()
				turn.prefixKey = turn.prefix(r.Header.Get("X-Apiary-Gateway-Key-Id"), r.Header.Get("X-Apiary-Conversation"))
				turn.resumeReady = func() error {
					tools := turn.interactiveTools()
					if tools == nil && turn.beforeTools != (turnKey{}) {
						tools = []mcpTool{}
					}
					sess.setRefuseTools(turn.refuseTools, turn.refuseReason)
					sess.UpdateTools(tools)
					if err := sess.queueFollowup(r.Context(), turn.latest, turn.followupImages); err != nil {
						return err
					}
					finish(true)
					finish = nil
					return nil
				}
				var fallback bool
				parked, fallback = h.respondFromTUITurn(r.Context(), w, turn, resumedSessionID, sess, lease, true)
				if fallback {
					if finish != nil {
						finish(false)
						finish = nil
					}
					h.tuiPool.closeSessionIfCurrent(resumedSessionID, sess)
					if len(turn.Tools) == 0 || liveOnly || turn.batch != nil && turn.batch.shared || turn.beforeTools == (turnKey{}) {
						h.replayScreenshot(r.Context(), w, turn, lease, resumedSessionID, liveOnly)
						return
					}
					// Re-create the TUI with the full declared MCP tool list.
					turn.resumeReady = nil
				} else {
					return
				}
			}
			if finish != nil {
				finish(false)
				finish = nil
			}
			heldLease = lease
			replayedFromExpiredPark = true
		}
		if replayedFromExpiredPark && (liveOnly || turn.batch != nil && turn.batch.shared) {
			// A result-only request has no complete replay prompt.
			if heldLease != nil {
				heldLease.Release()
			}
			turn.batch.reject(w, 400, "invalid_request_error", "tool_batch_aborted", "The session expired. Resend the complete history and all tool results together.")
			return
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
	if len(turn.Tools) == 0 && (turn.ThinkingDisabled || h.preferPrint(turn) || turnHasPDF(turn) || turn.structured != nil && h.cfg.CallbackBase == "") {
		wantMode = ModePrintFallback
	}

	// 3. Primary execution path: interactive claudetui PTY session (1x quota — including Base64 images via PTY file-path paste!).
	if wantMode == ModeInteractiveTUI {
		cliModel := normalizeClaudeCLIModel(turn.Model, len(turn.Prompt))
		if isEphemeral || replayedFromExpiredPark {
			turn.prefixKey = turn.prefix(r.Header.Get("X-Apiary-Gateway-Key-Id"), r.Header.Get("X-Apiary-Conversation"))
		}
		var sess *TUISession
		var snap *transcriptSnapshot
		if len(turn.ToolResults) == 0 {
			sess, snap = h.tuiPool.takeContinuation(turn.prefixKey)
		}
		live := sess != nil
		var serr error
		if live {
			sessionID = sess.SessionID
		} else {
			sess, serr = h.tuiPool.acquireOrStart(r.Context(), claudeBin, h.cfg.MCPHelperBin, h.cfg.CallbackBase, sessionID, cliModel, turn.interactiveTools(), snap, turn.WebSearch)
		}
		if serr == nil {
			sess.setRefuseTools(turn.refuseTools, turn.refuseReason)
			tuiTurn := turn
			if live || sess.resumed {
				tuiTurn.Prompt = turn.latest
			}
			var parked, fallbackPrint bool
			defer func() { h.finishTUITurn(sess, parked, isEphemeral || replayedFromExpiredPark) }()
			parked, fallbackPrint = h.respondFromTUITurn(r.Context(), w, tuiTurn, sessionID, sess, lease, false)
			if fallbackPrint {
				h.tuiPool.CloseSession(sessionID)
				h.runPrintFallback(r.Context(), w, claudeBin, sessionID, turn, lease)
				return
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

// Replay only a complete turn, retaining the original active lease and
// images. A result-only or split batch cannot reconstruct the conversation.
func (h *WorkerHandler) replayScreenshot(ctx context.Context, w http.ResponseWriter, turn CanonicalTurn, lease *ActiveLease, id string, liveOnly bool) {
	if liveOnly || turn.batch != nil && turn.batch.shared || turn.ReplayPrompt == "" || turn.beforeTools == (turnKey{}) {
		turn.batch.reject(w, 400, "invalid_request_error", "tool_batch_aborted", "The screenshot was not accepted. Resend complete history and all tool results together.")
		return
	}
	bin := h.resolveClaudeBin()
	if bin == "" {
		writeWorkerErr(w, 503, "api_error", "claude_binary_missing", "Claude binary unavailable")
		return
	}
	h.runPrintFallback(ctx, w, bin, id, turn, lease)
}

// A tool_result may contain only the result, so it cannot establish a
// conversation prefix. Once all calls finish, the gateway drops the ID too.
func (h *WorkerHandler) finishTUITurn(sess *TUISession, parked, needsPrefix bool) {
	p, id := h.tuiPool, sess.SessionID
	discard := !parked && ((needsPrefix && sess.continuation() == (turnKey{})) || sess.ExceedsRSSBudget(p.RSSBudgetBytes()))
	// Release and detach together so a concurrent wakeup cannot acquire a
	// process that we are about to close. Close outside the pool lock.
	p.mu.Lock()
	sess.ReleaseTurn()
	if p.sessions[id] != sess || sess.IsBusyOrWaiting() || !sess.ParkedSince().IsZero() {
		discard = false
	} else if h.pool.hasParkedCalls(id) {
		// A partial wakeup cleared parkedAt on acquisition. Siblings still wait.
		sess.parkedAt.CompareAndSwap(0, time.Now().UnixNano())
		discard = false
	}
	if discard {
		delete(p.sessions, id)
	}
	p.signalRoomLocked()
	p.mu.Unlock()
	if discard {
		sess.Close()
	}
	p.trimIdleExcess()
}

func (h *WorkerHandler) respondFromTUITurn(ctx context.Context, w http.ResponseWriter, turn CanonicalTurn, sessionID string, sess *TUISession, lease *ActiveLease, resumed bool) (parked bool, fallbackPrint bool) {
	var sw *sseWriter
	var onText func(string)
	opts := TurnOptions{Effort: turn.Effort, resumeReady: turn.resumeReady, structured: turn.structured}
	if turn.Stream {
		sw = newSSEWriter(w, turn.Endpoint, turn.Model, sessionID)
		if turn.structured == nil {
			onText, opts.OnThinking, opts.OnSignature = sw.WriteTextDelta, sw.WriteThinkingDelta, sw.WriteSignatureDelta
			opts.OnProgress, opts.OnRedacted = sw.WriteProgress, sw.WriteRedacted
			opts.onThinkingStop = sw.closeBlock
		}
	}
	fail := func(status int, code, msg string) {
		errType := "api_error"
		switch status {
		case http.StatusBadRequest:
			errType = "invalid_request_error"
		case http.StatusTooManyRequests:
			errType = "rate_limit_error"
		case 529:
			errType = "overloaded_error"
		}
		turn.batch.fail(status, errType, code, msg)
		if ctx.Err() != nil {
			return
		}
		if sw != nil && sw.started {
			sw.Fail(status, code, msg)
		} else {
			writeWorkerErr(w, status, errType, code, msg)
		}
	}
	var res *TurnResult
	var err error
	if resumed {
		res, err = sess.WaitResumedTurnWithOptions(ctx, lease, h.cfg.IdleWindow, onText, opts)
	} else {
		prompt := turn.Prompt
		if turn.structured != nil {
			prompt += "\n\nSubmit the final answer through " + mcpPrefix + turn.structured.tool.Name + "."
		}
		res, err = sess.SendTurnWithOptions(ctx, prompt, turn.Images, lease, h.cfg.IdleWindow, onText, opts)
	}
	// A turn that ended in prose gets one reminder. Never expose a draft
	// to the caller, and leave genuine client tool calls on the park path.
	if o := turn.structured; o != nil && err == nil && res.APIStatus < 400 && !res.incomplete() && len(res.ToolCalls) == 0 && o.result() == "" {
		prev := res
		opts.resumeReady = nil
		res, err = sess.SendTurnWithOptions(ctx, "Now call "+mcpPrefix+o.tool.Name+" with your final answer.", nil, lease, h.cfg.IdleWindow, nil, opts)
		if err == nil {
			total := sumMessageUsages(map[string]UsageMetrics{"prior": prev.billableUsage()}, res.billableUsage())
			res.billed = &total
			res.Usage.OutputTokens = total.OutputTokens
			if res.Quota == nil {
				res.Quota = prev.Quota
			}
		}
	}
	if err != nil {
		if errors.Is(err, errImageNotTaken) && (sw == nil || !sw.started) && (resumed || len(turn.Tools) == 0) {
			return false, true
		}
		h.tuiPool.closeSessionIfCurrent(sessionID, sess)
		status := http.StatusBadGateway
		if strings.Contains(err.Error(), "invalid base64 image") {
			status = http.StatusBadRequest
		}
		fail(status, "tui_turn_error", err.Error())
		return false, false
	}
	if res.APIStatus >= 400 {
		if !resumed && len(turn.Tools) == 0 && (sw == nil || !sw.started) && res.APIStatus == 400 && interactiveModeRefused(res.APIError) && !policyRejected(res.APIError) {
			h.rememberPrint(turn)
			return false, true
		}
		code := claudeFailureCode(res)
		if res.Quota != nil {
			if raw, err := json.Marshal(res.Quota); err == nil {
				if sw != nil && sw.started {
					fmt.Fprintf(w, ": apiary-quota %s\n\n", raw)
				} else {
					w.Header().Set("X-Apiary-Quota", string(raw))
				}
			}
		}
		fail(res.APIStatus, code, res.APIError)
		return false, false
	}
	if o := turn.structured; o != nil {
		res.blocks = nil
		res.Text, res.Thinking, res.ThinkingSig, res.RedactedThinking = "", "", "", nil
		if len(res.ToolCalls) == 0 && !res.incomplete() {
			res.Text = o.result()
			if res.Text == "" {
				fail(502, "invalid_structured_output", "Claude did not return a valid structured answer")
				return false, false
			}
			if sw != nil {
				sw.WriteTextDelta(res.Text)
			}
		}
	}
	if !res.incomplete() && (sw == nil || !sw.started) && strings.TrimSpace(res.Text) == "" && strings.TrimSpace(res.Thinking) == "" && res.ThinkingSig == "" && len(res.RedactedThinking) == 0 && len(res.ToolCalls) == 0 {
		fail(502, "empty_reply", "Claude returned an empty response")
		return false, false
	}
	if len(res.ToolCalls) > 0 {
		match := turn.matchFor(turn.heard, res.ToolCalls)
		res.match = match.digest
		sess.mu.Lock()
		sess.match = match
		sess.parkScope, sess.heard = turn.parkScope, turn.heard
		if turn.opening != (turnKey{}) {
			sess.opening = turn.opening
		}
		sess.parkSystem = turnKey{}.append(turn.System)
		sess.pending = newParallelResults(res.ToolCalls)
		sess.mu.Unlock()
	}
	if ctx.Err() == nil && res.StopReason == "end_turn" && turn.prefixKey != (turnKey{}) {
		sess.remember(turn, res)
		oneOff := len(turn.Tools) == 0 && len(turn.history) == 0 && len(turn.ToolResults) == 0
		h.tuiPool.saveSnapshot(sess, oneOff)
	}
	if turn.batch != nil {
		turn.batch.result = res
	}
	if sw != nil {
		sw.Finish(sessionID, res)
	} else {
		writeJSONTurnResponse(w, turn.Endpoint, turn.Model, sessionID, res)
	}
	return len(res.ToolCalls) > 0, false
}

func (h *WorkerHandler) runPrintFallback(ctx context.Context, w http.ResponseWriter, claudeBin, sessionID string, turn CanonicalTurn, lease *ActiveLease) {
	// A new -p process has none of the live or --resume session's history.
	// Restore it before model selection and both argv and stream-json encoding.
	if turn.ReplayPrompt != "" {
		turn.Prompt = turn.ReplayPrompt
	}
	releaseProc, err := h.tuiPool.AcquireProcessSlot(ctx, 2*time.Second)
	if err != nil {
		writeWorkerErr(w, http.StatusServiceUnavailable, "api_error", "hive_room_full", err.Error())
		return
	}
	defer releaseProc()

	cwd, err := os.MkdirTemp("", "claude-turn-*")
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
	args := claudeArgs(ModePrintFallback, cliModel, mcpPath, turn.WebSearch)
	if turn.structured != nil {
		args = append(args, "--json-schema", string(turn.structured.tool.InputSchema))
	}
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

	var sw *sseWriter
	res := parsePrintStreamOutput(ctx, stdout, func(delta string) {
		if !turn.Stream || turn.structured != nil {
			return
		}
		if sw == nil {
			sw = newSSEWriter(w, turn.Endpoint, turn.Model, sessionID)
		}
		sw.WriteTextDelta(delta)
	})
	// The child can exit unsuccessfully after its last assistant row.
	// Delay all success markers until both stdout and the process have ended.
	_ = stdout.Close()
	waitErr := cmd.Wait()
	if ctx.Err() != nil {
		return
	}
	code := "upstream_error"
	if waitErr != nil && res.APIStatus < 400 {
		code = "cli_exit_error"
		res.APIError = strings.TrimSpace(stderr.String())
		if res.APIError == "" {
			res.APIError = waitErr.Error()
		}
		res.APIStatus = inferUpstreamStatusFromText(res.APIError)
	}
	if res.APIStatus >= 400 {
		if turn.structured != nil && rejectedCLISchema(stderr.String()+"\n"+res.APIError) {
			writeWorkerErr(w, 400, "invalid_request_error", "invalid_json_schema", "Claude rejected the JSON schema")
			return
		}
		if res.APIStatus == 429 || res.APIStatus == 400 {
			code = claudeFailureCode(&res.TurnResult)
		}
		errType := "api_error"
		if res.APIStatus == 400 {
			errType = "invalid_request_error"
		} else if res.APIStatus == 429 {
			errType = "rate_limit_error"
		}
		if sw != nil {
			sw.Fail(res.APIStatus, code, res.APIError)
		} else {
			writeWorkerErr(w, res.APIStatus, errType, code, res.APIError)
		}
		return
	}
	if res.incomplete() {
		if turn.structured != nil {
			// Never publish an unvalidated draft.
			res.Text = ""
		}
		if turn.Stream && sw == nil {
			sw = newSSEWriter(w, turn.Endpoint, turn.Model, sessionID)
		}
	} else if o := turn.structured; o != nil {
		if len(res.structured) > 0 {
			res.Text = string(res.structured)
		}
		if o.validate([]byte(res.Text)) != nil {
			writeWorkerErr(w, 502, "api_error", "invalid_structured_output", "Claude did not return a valid structured answer")
			return
		}
		if turn.Stream {
			sw = newSSEWriter(w, turn.Endpoint, turn.Model, sessionID)
			sw.WriteTextDelta(res.Text)
		}
	}
	if !res.incomplete() && res.Text == "" && sw == nil {
		writeWorkerErr(w, 502, "api_error", "empty_reply", "Claude returned an empty response")
		return
	}
	if sw != nil {
		sw.Finish(sessionID, &res.TurnResult)
	} else {
		writeJSONTurnResponse(w, turn.Endpoint, turn.Model, sessionID, &res.TurnResult)
	}
}

type printParseOutcome struct {
	TurnResult
	structured json.RawMessage
}

// parsePrintStreamOutput parses `claude -p --output-format stream-json` NDJSON rows cleanly
// (also handling plain-text mock test scripts gracefully).
func parsePrintStreamOutput(ctx context.Context, r io.Reader, emit func(string)) printParseOutcome {
	var out printParseOutcome
	out.StopReason = "end_turn"
	var textBuf strings.Builder
	var awaitingResult bool
	var syntheticRefusal bool
	var syntheticMessage string

	emitDelta := func(delta string) {
		if delta == "" {
			return
		}
		textBuf.WriteString(delta)
		if emit != nil {
			emit(delta)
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
			Type       string          `json:"type"`
			IsError    bool            `json:"is_error"`
			Structured json.RawMessage `json:"structured_output"`
			StopReason string          `json:"stop_reason"`
			Result     string          `json:"result"`
			APIStatus  int             `json:"api_error_status"`
			Text       string          `json:"text"`
			Message    json.RawMessage `json:"message"`
		}
		if json.Unmarshal([]byte(line), &row) != nil || row.Type == "" {
			emitDelta(line)
			continue
		}
		switch row.Type {
		case "assistant":
			var m struct {
				Model      string `json:"model"`
				StopReason string `json:"stop_reason"`
				Content    []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
				Usage UsageMetrics `json:"usage"`
			}
			if json.Unmarshal(row.Message, &m) == nil && m.Model == "<synthetic>" {
				syntheticRefusal = m.StopReason == "refusal"
				syntheticMessage = row.Text
				for _, part := range m.Content {
					if part.Type == "text" {
						syntheticMessage += part.Text
					}
				}
				continue
			}
			syntheticRefusal = false
			syntheticMessage = ""
			if row.Text != "" {
				emitDelta(row.Text)
				continue
			}
			if len(row.Message) > 0 {
				awaitingResult = m.StopReason == "" || m.StopReason == "tool_use"
				if !awaitingResult {
					out.StopReason = m.StopReason
				}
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
			awaitingResult = false
			if row.StopReason != "" {
				out.StopReason = row.StopReason
			}
			if len(row.Structured) > 0 && string(row.Structured) != "null" {
				out.structured = row.Structured
			}
			if row.IsError || syntheticRefusal {
				if row.Result == "" {
					row.Result = syntheticMessage
				}
				out.APIError = row.Result
				out.APIStatus = row.APIStatus
				switch {
				case provider.IsAnthropicSafeguards(row.Result):
					out.APIStatus, out.StopReason = 400, "safeguards"
				case syntheticRefusal || row.StopReason == "refusal":
					out.APIStatus, out.StopReason = 400, "refusal"
				case out.APIStatus == 0:
					out.APIStatus = inferUpstreamStatusFromText(row.Result)
				}
			} else if textBuf.Len() == 0 && row.Result != "" {
				emitDelta(row.Result)
			}
		}
	}

	if syntheticRefusal && out.APIStatus == 0 {
		out.APIStatus, out.APIError, out.StopReason = 400, syntheticMessage, "refusal"
	}
	out.Text = strings.TrimSpace(textBuf.String())
	if awaitingResult && out.APIStatus == 0 {
		out.APIStatus, out.APIError = 502, "Claude CLI ended before a terminal result"
	}
	if err := sc.Err(); err != nil && out.APIStatus == 0 {
		out.APIStatus, out.APIError = 502, err.Error()
	}

	return out
}

func rejectedCLISchema(msg string) bool {
	return strings.Contains(msg, "--json-schema is not a valid JSON Schema") || strings.Contains(msg, "--json-schema is not valid JSON") || strings.Contains(msg, "--json-schema must be a JSON object")
}

// Only fingerprint the stable leading part of the system prompt. A mode
// mismatch should never change transport for other agents on this worker.
func printKey(turn CanonicalTurn) turnKey {
	sys := strings.TrimSpace(turn.System)
	if sys == "" {
		return turnKey{}
	}
	return turnKey{}.append(sys[:min(2048, len(sys))])
}

func (h *WorkerHandler) preferPrint(turn CanonicalTurn) bool {
	until, ok := h.printOnly.Load(printKey(turn))
	return ok && time.Now().Before(until.(time.Time))
}

func (h *WorkerHandler) rememberPrint(turn CanonicalTurn) {
	k := printKey(turn)
	if k == (turnKey{}) {
		return
	}
	now := time.Now()
	h.printOnly.Range(func(key, expiry any) bool {
		if !now.Before(expiry.(time.Time)) {
			h.printOnly.CompareAndDelete(key, expiry)
		}
		return true
	})
	h.printOnly.Store(k, now.Add(12*time.Hour))
}

func interactiveModeRefused(msg string) bool {
	return strings.Contains(msg, "Third-party apps now draw from your extra usage") || strings.Contains(msg, "Third-party apps now draw from extra usage")
}

func policyRejected(msg string) bool {
	low := strings.ToLower(msg)
	return strings.Contains(low, "content_policy_violation") ||
		strings.Contains(low, "safety_violations") ||
		provider.IsAnthropicSafeguards(msg) ||
		provider.IsAnthropicContentFilter(msg)
}

func claudeFailureCode(res *TurnResult) string {
	if res.APIStatus == http.StatusBadRequest {
		switch {
		case provider.IsAnthropicSafeguards(res.APIError) || res.StopReason == "safeguards":
			return "safeguards"
		case provider.IsAnthropicContentFilter(res.APIError):
			return "content_filter"
		case res.StopReason == "refusal":
			return "refusal"
		case policyRejected(res.APIError):
			return "content_policy_violation"
		default:
			return "invalid_request_error"
		}
	}
	if res.APIStatus != 429 {
		return "upstream_error"
	}
	if q := res.Quota; q != nil && (q.Quota5hUsedPct >= 100 || q.Quota7dUsedPct >= 100) {
		return "usage_limit_reached"
	}
	msg := strings.ToLower(res.APIError)
	if strings.Contains(msg, "usage_limit_reached") || strings.Contains(msg, "out of extra usage") || strings.Contains(msg, "hit your limit") && strings.Contains(msg, "resets ") {
		return "usage_limit_reached"
	}
	return "rate_limit_error"
}

func inferUpstreamStatusFromText(msg string) int {
	low := strings.ToLower(msg)
	switch {
	case interactiveModeRefused(msg), policyRejected(msg):
		return http.StatusBadRequest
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
		if strings.HasPrefix(upper, "APIARY_") ||
			strings.HasPrefix(upper, "ANTHROPIC_") ||
			upper == "CLAUDE_CODE_DISABLE_ARTIFACT" {
			continue
		}
		env = append(env, entry)
	}
	env = append(env, "DISABLE_AUTOUPDATER=1", "CLAUDE_CODE_DISABLE_ARTIFACT=1")
	return env
}

// WorkerSocketPath returns the deterministic host-side Unix socket path for an account's worker.
func WorkerSocketPath(dataDir, accountID string) string {
	return filepath.Join(dataDir, "workers", accountID, "worker.sock")
}
