package agybridge

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/creack/pty"

	"github.com/apiary-dev/apiary/internal/provider"
)

const (
	readyMarker    = "? for shortcuts"
	busyMarker     = "esc to cancel"
	maxPasteBytes  = 180_000
	livePollPeriod = 100 * time.Millisecond
)

// Config configures an Agy TUI Hive Worker.
type Config struct {
	AgyBin      string // path to official `agy` binary (>= 1.5.19)
	HomeDir     string // per-account isolated agy HOME
	ProxyURL    string // optional HTTP/SOCKS5 proxy URL when running in-process on host
	MaxActive   int
	StartWait   time.Duration
	TurnTimeout time.Duration
}

func (c *Config) normalize() {
	if c.MaxActive <= 0 {
		c.MaxActive = 2
	}
	if c.StartWait <= 0 {
		c.StartWait = 90 * time.Second
	}
	if c.TurnTimeout <= 0 {
		c.TurnTimeout = 15 * time.Minute
	}
}

// WorkerHandler serves OpenAI-compatible /v1/chat/completions, /_internal/usage, /_internal/models,
// and /healthz inside an Agy Hive Pod by driving the real interactive `agy` TUI in a PTY and
// streaming replies live from agy's SQLite conversation store.
type WorkerHandler struct {
	cfg    Config
	sem    chan struct{}
	closed chan struct{}
	once   sync.Once

	modelsMu      sync.Mutex
	modelsFetched time.Time
	cachedModels  []provider.ModelOption
}

func NewWorkerHandler(cfg Config) *WorkerHandler {
	cfg.normalize()
	return &WorkerHandler{
		cfg:    cfg,
		sem:    make(chan struct{}, cfg.MaxActive),
		closed: make(chan struct{}),
	}
}

func (h *WorkerHandler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", h.handleHealth)
	mux.HandleFunc("/v1/chat/completions", h.handleChatCompletions)
	mux.HandleFunc("/_internal/usage", h.handleUsage)
	mux.HandleFunc("/_internal/models", h.handleModels)
}

func (h *WorkerHandler) Close() {
	h.once.Do(func() { close(h.closed) })
}

func (h *WorkerHandler) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":       true,
		"provider": provider.ProviderAgy,
	})
}

var agyModelIDRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*$`)

func parseAgyModelsOutput(stdout string) []provider.ModelOption {
	var out []provider.ModelOption
	seen := make(map[string]bool)
	for _, raw := range strings.Split(stdout, "\n") {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 1 {
			continue
		}
		id := fields[0]
		if !agyModelIDRe.MatchString(id) || seen[id] {
			continue
		}
		// Skip table headers such as "ID  NAME" or "MODEL ..."
		upper := strings.ToUpper(id)
		if upper == "ID" || upper == "MODEL" || upper == "MODELS" || upper == "AVAILABLE" {
			continue
		}
		name := id
		if len(fields) >= 2 {
			name = strings.TrimSpace(strings.TrimPrefix(line, id))
		}
		seen[id] = true
		out = append(out, provider.ModelOption{
			ID:     id,
			Name:   name,
			Family: provider.ModelPool(provider.ProviderAgy, id),
		})
	}
	return out
}

func (h *WorkerHandler) fetchModels(ctx context.Context, forceRefresh bool) ([]provider.ModelOption, error) {
	h.modelsMu.Lock()
	if !forceRefresh && time.Since(h.modelsFetched) < 10*time.Minute && len(h.cachedModels) > 0 {
		out := append([]provider.ModelOption(nil), h.cachedModels...)
		h.modelsMu.Unlock()
		return out, nil
	}
	h.modelsMu.Unlock()

	if strings.TrimSpace(h.cfg.AgyBin) == "" {
		return nil, fmt.Errorf("agy binary not configured")
	}
	_ = SettleHome(h.cfg.HomeDir)
	mctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()

	cmd := exec.CommandContext(mctx, h.cfg.AgyBin, "--settings", `{"modelProvider":""}`, "models")
	env := AgyEnv(h.cfg.HomeDir, os.Environ())
	if p := strings.TrimSpace(h.cfg.ProxyURL); p != "" {
		env = append(env, "HTTP_PROXY="+p, "HTTPS_PROXY="+p, "ALL_PROXY="+p, "http_proxy="+p, "https_proxy="+p, "all_proxy="+p)
	}
	cmd.Env = env
	outBytes, err := cmd.Output()
	if err != nil {
		// Retry plain `agy models` in case an older build doesn't accept --settings before subcommand.
		cmd2 := exec.CommandContext(mctx, h.cfg.AgyBin, "models")
		cmd2.Env = env
		outBytes, err = cmd2.Output()
		if err != nil {
			return nil, fmt.Errorf("agy models failed: %w", err)
		}
	}
	models := parseAgyModelsOutput(string(outBytes))
	if len(models) == 0 {
		return nil, fmt.Errorf("agy models returned no models for this account")
	}

	h.modelsMu.Lock()
	h.cachedModels = models
	h.modelsFetched = time.Now()
	h.modelsMu.Unlock()
	return models, nil
}

func (h *WorkerHandler) handleModels(w http.ResponseWriter, r *http.Request) {
	forceRefresh := r.URL.Query().Get("refresh") == "1" || r.URL.Query().Get("refresh") == "true"
	models, err := h.fetchModels(r.Context(), forceRefresh)
	w.Header().Set("Content-Type", "application/json")
	if err != nil || len(models) == 0 {
		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"models": provider.BuiltinModels(provider.ProviderAgy),
			"source": "fallback",
			"error":  errMsg,
		})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"models": models,
		"source": "live",
	})
}

func (h *WorkerHandler) handleUsage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	rep, err := FetchUsage(r.Context(), h.cfg.AgyBin, h.cfg.HomeDir)
	if err != nil {
		writeErr(w, http.StatusBadGateway, "api_error", "agy_usage_error", err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rep)
}

type chatReq struct {
	Model           string `json:"model"`
	Stream          bool   `json:"stream"`
	ReasoningEffort string `json:"reasoning_effort"`
	Messages        []struct {
		Role    string `json:"role"`
		Content any    `json:"content"`
	} `json:"messages"`
	Tools []any `json:"tools"`
}

func (h *WorkerHandler) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if strings.TrimSpace(h.cfg.AgyBin) == "" {
		writeErr(w, http.StatusServiceUnavailable, "api_error", "agy_binary_missing", "official agy binary not staged in /runtimes/agy")
		return
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "read_body_error", err.Error())
		return
	}
	var req chatReq
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", err.Error())
		return
	}

	prompt := buildTranscriptPrompt(req)
	if strings.TrimSpace(prompt) == "" {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "empty_messages", "messages cannot be empty")
		return
	}
	if len(prompt) > maxPasteBytes {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "prompt_too_large", "prompt exceeds agy single-paste 180KB limit")
		return
	}

	select {
	case h.sem <- struct{}{}:
		defer func() { <-h.sem }()
	case <-r.Context().Done():
		return
	case <-h.closed:
		writeErr(w, http.StatusServiceUnavailable, "api_error", "worker_closing", "worker is shutting down")
		return
	}

	workDir, err := os.MkdirTemp("", "apiary-agy-turn-*")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "api_error", "tempdir_error", err.Error())
		return
	}
	defer os.RemoveAll(workDir)

	_ = SettleHome(h.cfg.HomeDir)
	settingsJSON, err := WriteDefaultAgentFiles(workDir, h.cfg.HomeDir, len(req.Tools) > 0)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "api_error", "workspace_setup_error", err.Error())
		return
	}

	agyModel := ResolveAgyModel(req.Model, req.ReasoningEffort)
	turnCtx, cancel := context.WithTimeout(r.Context(), h.cfg.TurnTimeout)
	defer cancel()

	convID := strings.TrimSpace(r.Header.Get("X-Apiary-Session-Id"))
	h.runInteractiveTurn(turnCtx, w, req.Model, agyModel, workDir, settingsJSON, convID, prompt, req.Stream)
}

func (h *WorkerHandler) runInteractiveTurn(
	ctx context.Context,
	w http.ResponseWriter,
	clientModel, agyModel, workDir, settingsJSON, convID, prompt string,
	stream bool,
) {
	// Bind this turn strictly to its own conversation DB and starting step cursor so concurrent
	// turns on the same Hive Pod can never read another caller's conversation or reply.
	var dbPath string
	var knownDBs map[string]bool
	stepBase := int64(-1)
	baselineKnown := true
	if convID != "" {
		dbPath = ConversationDBPath(h.cfg.HomeDir, convID)
		stepBase, baselineKnown = LastStepIndex(dbPath)
	} else {
		knownDBs = SnapshotConversationDBs(h.cfg.HomeDir)
	}

	args := []string{
		"--settings", settingsJSON,
		"--include-default-customizations=false",
		"--model", agyModel,
	}
	if convID != "" {
		args = append(args, "--conversation", convID)
	}
	cmd := exec.CommandContext(ctx, h.cfg.AgyBin, args...)
	cmd.Dir = workDir
	env := AgyEnv(h.cfg.HomeDir, os.Environ())
	if p := strings.TrimSpace(h.cfg.ProxyURL); p != "" {
		env = append(env, "HTTP_PROXY="+p, "HTTPS_PROXY="+p, "ALL_PROXY="+p, "http_proxy="+p, "https_proxy="+p, "all_proxy="+p)
	}
	cmd.Env = env

	ptmx, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: 50, Cols: 200})
	if err != nil {
		writeErr(w, http.StatusBadGateway, "api_error", "agy_pty_start_error", err.Error())
		return
	}
	defer func() {
		_ = ptmx.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = cmd.Wait()
	}()

	var screenMu sync.Mutex
	var screenBuf strings.Builder
	readyCh := make(chan struct{}, 1)
	exitedCh := make(chan error, 1)

	// Read PTY output, answer terminal capability queries (DA2 / OSC 10 / OSC 11), and detect readiness.
	go func() {
		buf := make([]byte, 8192)
		readySent := false
		for {
			n, rerr := ptmx.Read(buf)
			if n > 0 {
				chunk := string(buf[:n])
				answerTerminalQueries(ptmx, chunk)
				screenMu.Lock()
				screenBuf.WriteString(chunk)
				if screenBuf.Len() > 64<<10 {
					s := screenBuf.String()
					screenBuf.Reset()
					screenBuf.WriteString(s[len(s)-(32<<10):])
				}
				cur := screenBuf.String()
				screenMu.Unlock()
				if !readySent && strings.Contains(cur, readyMarker) {
					readySent = true
					select {
					case readyCh <- struct{}{}:
					default:
					}
				}
			}
			if rerr != nil {
				exitedCh <- rerr
				return
			}
		}
	}()

	// Wait for agy interactive prompt to draw `? for shortcuts`.
	startTimer := time.NewTimer(h.cfg.StartWait)
	select {
	case <-readyCh:
		startTimer.Stop()
	case <-exitedCh:
		startTimer.Stop()
		writeErr(w, http.StatusBadGateway, "api_error", "agy_exited_early", "agy exited before showing prompt")
		return
	case <-startTimer.C:
		writeErr(w, http.StatusGatewayTimeout, "api_error", "agy_start_timeout", "timed out waiting for agy TUI prompt")
		return
	case <-ctx.Done():
		startTimer.Stop()
		return
	}

	// Inject sanitized prompt via bracketed paste and press Enter.
	pasted := sanitizePaste(prompt)
	_, _ = ptmx.Write([]byte("\x1b[200~" + pasted + "\x1b[201~"))
	time.Sleep(150 * time.Millisecond)
	_, _ = ptmx.Write([]byte("\r"))

	// Poll agy's SQLite conversation DB for live streaming text & thinking deltas.
	chatID := fmt.Sprintf("chatcmpl-agy-%d", time.Now().UnixNano())
	created := time.Now().Unix()
	flusher, _ := w.(http.Flusher)
	if stream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
	}

	var sentText, sentThink string
	ticker := time.NewTicker(livePollPeriod)
	defer ticker.Stop()

	resolveOwnDB := func() string {
		if dbPath != "" {
			return dbPath
		}
		dbPath = FindConversationDBForWorkspace(h.cfg.HomeDir, workDir, knownDBs)
		return dbPath
	}

	emitChunk := func(delta map[string]any, finishReason any) {
		if !stream {
			return
		}
		chunk := map[string]any{
			"id":      chatID,
			"object":  "chat.completion.chunk",
			"created": created,
			"model":   clientModel,
			"choices": []map[string]any{{
				"index":         0,
				"delta":         delta,
				"finish_reason": finishReason,
			}},
		}
		b, _ := json.Marshal(chunk)
		_, _ = fmt.Fprintf(w, "data: %s\n\n", string(b))
		if flusher != nil {
			flusher.Flush()
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-exitedCh:
			// Final read in case agy flushed right before exit.
			if p := resolveOwnDB(); p != "" && baselineKnown {
				if step, _ := ReadLiveReply(p, stepBase); step != nil {
					if len(step.Thinking) > len(sentThink) {
						emitChunk(map[string]any{"role": "assistant", "reasoning_content": step.Thinking[len(sentThink):]}, nil)
						sentThink = step.Thinking
					}
					if len(step.Text) > len(sentText) {
						emitChunk(map[string]any{"role": "assistant", "content": step.Text[len(sentText):]}, nil)
						sentText = step.Text
					}
				}
			}
			goto done
		case <-ticker.C:
			p := resolveOwnDB()
			if p == "" || !baselineKnown {
				continue
			}
			step, err := ReadLiveReply(p, stepBase)
			if err != nil || step == nil {
				continue
			}
			if len(step.Thinking) > len(sentThink) {
				emitChunk(map[string]any{"role": "assistant", "reasoning_content": step.Thinking[len(sentThink):]}, nil)
				sentThink = step.Thinking
			}
			if len(step.Text) > len(sentText) {
				emitChunk(map[string]any{"role": "assistant", "content": step.Text[len(sentText):]}, nil)
				sentText = step.Text
			}
			if step.Done {
				goto done
			}
		}
	}

done:
	if stream {
		emitChunk(map[string]any{}, "stop")
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		if flusher != nil {
			flusher.Flush()
		}
		return
	}

	msg := map[string]any{"role": "assistant", "content": sentText}
	if sentThink != "" {
		msg["reasoning_content"] = sentThink
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id":      chatID,
		"object":  "chat.completion",
		"created": created,
		"model":   clientModel,
		"choices": []map[string]any{{
			"index":         0,
			"message":       msg,
			"finish_reason": "stop",
		}},
	})
}

func answerTerminalQueries(ptmx io.Writer, chunk string) {
	if strings.Contains(chunk, "\x1b[>c") {
		_, _ = ptmx.Write([]byte("\x1b[>1;10;0c"))
	}
	if strings.Contains(chunk, "\x1b]11;?\x07") {
		_, _ = ptmx.Write([]byte("\x1b]11;rgb:0000/0000/0000\x1b\\"))
	}
	if strings.Contains(chunk, "\x1b]10;?\x07") {
		_, _ = ptmx.Write([]byte("\x1b]10;rgb:ffff/ffff/ffff\x1b\\"))
	}
}

// sanitizePaste strips control bytes and neutralizes leading TUI command prefixes (/, !, #, &).
func sanitizePaste(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r == '\n' || r == '\t' || r >= 0x20 {
			b.WriteRune(r)
		}
	}
	out := strings.TrimSpace(b.String())
	if len(out) > 0 {
		switch out[0] {
		case '/', '!', '#', '&':
			return " " + out
		}
	}
	return out
}

func buildTranscriptPrompt(req chatReq) string {
	if len(req.Messages) == 1 && strings.EqualFold(req.Messages[0].Role, "user") {
		return extractMsgText(req.Messages[0].Content)
	}
	var parts []string
	for _, m := range req.Messages {
		txt := strings.TrimSpace(extractMsgText(m.Content))
		if txt == "" {
			continue
		}
		role := strings.ToLower(strings.TrimSpace(m.Role))
		if role == "system" || role == "developer" {
			parts = append(parts, "[System]\n"+txt)
		} else if role == "assistant" {
			parts = append(parts, "[Assistant]\n"+txt)
		} else {
			parts = append(parts, "[User]\n"+txt)
		}
	}
	return strings.Join(parts, "\n\n")
}

func extractMsgText(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var out []string
		for _, item := range c {
			if m, ok := item.(map[string]any); ok {
				if txt, _ := m["text"].(string); txt != "" {
					out = append(out, txt)
				}
			}
		}
		return strings.Join(out, "\n")
	default:
		return ""
	}
}

func writeErr(w http.ResponseWriter, status int, typ, code, msg string) {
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

// WorkerSocketPath returns the host-side Unix socket path for an Agy Hive Pod (shared layout).
func WorkerSocketPath(dataDir, accountID string) string {
	return filepath.Join(dataDir, "workers", accountID, "worker.sock")
}
