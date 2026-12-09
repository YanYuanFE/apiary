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
	MaxParked   int
	StartWait   time.Duration
	TurnTimeout time.Duration
}

func (c *Config) normalize() {
	if c.MaxActive <= 0 {
		c.MaxActive = 4
	}
	if c.MaxParked <= 0 {
		c.MaxParked = 8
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
	rawModelIDs   map[string]bool
	modelRoutes   map[string]agyEffortRoute

	helpOnce      sync.Once
	noDefaultCust bool

	parkedMu sync.Mutex
	closing  bool
	parked   map[string]*parkedAgyTurn // sessionID -> live parked turn

	sessions agySessionCache
}

type agyEffortRoute struct {
	byEffort      map[string]string
	efforts       []string
	defaultEffort string
}

func NewWorkerHandler(cfg Config) *WorkerHandler {
	cfg.normalize()
	return &WorkerHandler{
		cfg:    cfg,
		sem:    make(chan struct{}, cfg.MaxActive),
		closed: make(chan struct{}),
	}
}

func (h *WorkerHandler) supportsNoDefaultCustomizations() bool {
	h.helpOnce.Do(func() {
		if strings.TrimSpace(h.cfg.AgyBin) == "" {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, h.cfg.AgyBin, "--help").CombinedOutput()
		if err == nil && strings.Contains(string(out), "--include-default-customizations") {
			h.noDefaultCust = true
		}
	})
	return h.noDefaultCust
}

func (h *WorkerHandler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", h.handleHealth)
	mux.HandleFunc("/v1/chat/completions", h.handleChatCompletions)
	mux.HandleFunc("/_internal/usage", h.handleUsage)
	mux.HandleFunc("/_internal/models", h.handleModels)
}

func (h *WorkerHandler) Close() {
	h.once.Do(func() {
		close(h.closed)
		h.parkedMu.Lock()
		h.closing = true
		all := make([]*parkedAgyTurn, 0, len(h.parked))
		for id, p := range h.parked {
			all = append(all, p)
			delete(h.parked, id)
		}
		h.parkedMu.Unlock()
		for _, p := range all {
			p.cleanup()
		}
	})
}

func (h *WorkerHandler) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":       true,
		"provider": provider.ProviderAgy,
	})
}

var (
	agyModelIDRe     = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*$`)
	agyLevelSuffixRe = regexp.MustCompile(`-(minimal|low|medium|high|xhigh|max)$`)
	agyLevelNameRe   = regexp.MustCompile(`(?i)\s*\((minimal|low|medium|high|xhigh|max)\)\s*$`)
	agyEffortOrder   = []string{"minimal", "low", "medium", "high", "xhigh", "max"}
)

func agyEffortRank(e string) int {
	for i, v := range agyEffortOrder {
		if v == e {
			return i
		}
	}
	return -1
}

func isAgyOrchestrator(m provider.ModelOption) bool {
	return strings.Contains(strings.ToLower(m.ID), "orchestrator") ||
		strings.HasPrefix(strings.ToLower(strings.TrimSpace(m.Name)), "orchestrator")
}

// foldAgyModels mirrors opencode-agy-tui-auth/efforts.mjs:
// when `agy models` lists a model at 2+ thinking levels (-minimal/-low/-medium/-high/-xhigh/-max),
// fold them into a single clean model ID (e.g. gemini-4-neon, claude-opus-5-5) while keeping a
// route table so requests automatically dispatch to the requested reasoning_effort (or default high).
func foldAgyModels(rows []provider.ModelOption) ([]provider.ModelOption, map[string]agyEffortRoute) {
	idSet := make(map[string]bool, len(rows))
	for _, r := range rows {
		idSet[r.ID] = true
	}
	type levelRow struct {
		opt    provider.ModelOption
		effort string
	}
	families := make(map[string][]levelRow)
	for _, m := range rows {
		if isAgyOrchestrator(m) {
			continue
		}
		loc := agyLevelSuffixRe.FindStringSubmatchIndex(strings.ToLower(m.ID))
		if loc == nil {
			continue
		}
		baseID := m.ID[:loc[0]]
		eff := strings.ToLower(m.ID[loc[2]:loc[3]])
		families[baseID] = append(families[baseID], levelRow{opt: m, effort: eff})
	}
	for baseID, levels := range families {
		if len(levels) < 2 || idSet[baseID] {
			delete(families, baseID)
			continue
		}
		seenEff := make(map[string]bool, len(levels))
		invalid := false
		for _, l := range levels {
			if seenEff[l.effort] {
				invalid = true
				break
			}
			seenEff[l.effort] = true
			if nm := agyLevelNameRe.FindStringSubmatch(l.opt.Name); len(nm) >= 2 && strings.ToLower(nm[1]) != l.effort {
				invalid = true
				break
			}
		}
		if invalid {
			delete(families, baseID)
		}
	}

	familyOf := make(map[string]string)
	for baseID, levels := range families {
		for _, l := range levels {
			familyOf[l.opt.ID] = baseID
		}
	}

	folded := make([]provider.ModelOption, 0, len(rows))
	routes := make(map[string]agyEffortRoute, len(families))
	for _, m := range rows {
		baseID, ok := familyOf[m.ID]
		if !ok {
			folded = append(folded, m)
			continue
		}
		if _, done := routes[baseID]; done {
			continue
		}
		levels := append([]levelRow(nil), families[baseID]...)
		// Sort by EFFORT_ORDER (minimal -> low -> medium -> high -> xhigh -> max)
		for i := 0; i < len(levels); i++ {
			for j := i + 1; j < len(levels); j++ {
				if agyEffortRank(levels[j].effort) < agyEffortRank(levels[i].effort) {
					levels[i], levels[j] = levels[j], levels[i]
				}
			}
		}
		byEff := make(map[string]string, len(levels))
		effs := make([]string, 0, len(levels))
		defaultEff := levels[len(levels)-1].effort
		var namedOpt provider.ModelOption
		for _, l := range levels {
			byEff[l.effort] = l.opt.ID
			effs = append(effs, l.effort)
			if l.effort == "high" {
				defaultEff = "high"
			}
		}
		for _, l := range levels {
			if l.effort == defaultEff {
				namedOpt = l.opt
				break
			}
		}
		cleanName := strings.TrimSpace(agyLevelNameRe.ReplaceAllString(namedOpt.Name, ""))
		if cleanName == "" || cleanName == namedOpt.ID {
			cleanName = baseID
		}
		folded = append(folded, provider.ModelOption{
			ID:       baseID,
			Name:     cleanName,
			Family:   provider.ModelPool(provider.ProviderAgy, baseID),
			Provider: provider.ProviderAgy,
		})
		routes[baseID] = agyEffortRoute{
			byEffort:      byEff,
			efforts:       effs,
			defaultEffort: defaultEff,
		}
	}
	return folded, routes
}

func closestAgyEffort(asked string, available []string) string {
	asked = strings.ToLower(strings.TrimSpace(asked))
	switch asked {
	case "none", "off":
		asked = "minimal"
	case "ultra":
		asked = "max"
	}
	at := agyEffortRank(asked)
	if at < 0 || len(available) == 0 {
		return ""
	}
	best := available[0]
	bestDist := agyEffortRank(best) - at
	if bestDist < 0 {
		bestDist = -bestDist
	}
	for _, e := range available[1:] {
		d := agyEffortRank(e) - at
		if d < 0 {
			d = -d
		}
		if d < bestDist || (d == bestDist && agyEffortRank(e) > agyEffortRank(best)) {
			best = e
			bestDist = d
		}
	}
	return best
}

func (h *WorkerHandler) resolveModelForTurn(ctx context.Context, model, reasoningEffort string) string {
	m := strings.TrimSpace(model)
	_, stripped := provider.InferProvider(m)
	if stripped != "" {
		m = stripped
	}
	h.modelsMu.Lock()
	rawExact := h.rawModelIDs[m]
	route, ok := h.modelRoutes[m]
	empty := h.modelsFetched.IsZero()
	h.modelsMu.Unlock()
	if !rawExact && !ok && empty {
		_, _ = h.fetchModels(ctx, false)
		h.modelsMu.Lock()
		rawExact = h.rawModelIDs[m]
		route, ok = h.modelRoutes[m]
		h.modelsMu.Unlock()
	}
	// Match agy-tui/efforts.mjs: if the live catalog explicitly lists `m` verbatim,
	// run it verbatim instead of remapping through legacy aliases.
	if rawExact {
		return m
	}
	if !ok {
		// Legacy model ID aliases (e.g. claude-sonnet-4-6 -> latest claude-sonnet-* in live catalog,
		// claude-opus-4-6 -> claude-opus-*, gemini-2.5-pro / gemini-3-pro -> gemini-4-neon).
		h.modelsMu.Lock()
		route, ok = matchLegacyAgyModelRoute(m, h.modelRoutes)
		h.modelsMu.Unlock()
	}
	if ok {
		eff := closestAgyEffort(reasoningEffort, route.efforts)
		if eff == "" {
			eff = route.defaultEffort
		}
		if target, exists := route.byEffort[eff]; exists {
			return target
		}
	}
	return ResolveAgyModel(m, reasoningEffort)
}

func matchLegacyAgyModelRoute(asked string, routes map[string]agyEffortRoute) (agyEffortRoute, bool) {
	if len(routes) == 0 {
		return agyEffortRoute{}, false
	}
	low := strings.ToLower(strings.TrimSpace(asked))
	// Only map an explicit allowlist of legacy aliases so real models without folded
	// variants (e.g. gemini-4-argon) never silently fall back across quota pools.
	var prefix string
	switch low {
	case "claude-opus-4-5", "claude-opus-4-6", "claude-opus-4-5-thinking", "claude-opus-4-6-thinking":
		prefix = "claude-opus-"
	case "claude-sonnet-4-5", "claude-sonnet-4-6", "claude-sonnet-4-5-thinking", "claude-sonnet-4-6-thinking":
		prefix = "claude-sonnet-"
	case "gemini-2.5-flash", "gemini-3-flash", "gemini-2.0-flash", "gemini-flash":
		for _, cand := range []string{"gemini-4-hydrogen", "gemini-4-carbon", "gemini-3.8-flash"} {
			if r, ok := routes[cand]; ok {
				return r, true
			}
		}
		return agyEffortRoute{}, false
	case "gemini-2.5-pro", "gemini-3-pro", "gemini-3.1-pro", "gemini-pro":
		for _, cand := range []string{"gemini-4-neon", "gemini-4-carbon"} {
			if r, ok := routes[cand]; ok {
				return r, true
			}
		}
		return agyEffortRoute{}, false
	default:
		return agyEffortRoute{}, false
	}
	// Deterministic highest-lexicographic match for family prefix (e.g. claude-sonnet-5-5 > 4-6).
	bestID := ""
	for id := range routes {
		if strings.HasPrefix(strings.ToLower(id), prefix) && id > bestID {
			bestID = id
		}
	}
	if bestID != "" {
		return routes[bestID], true
	}
	return agyEffortRoute{}, false
}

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
	rawModels := parseAgyModelsOutput(string(outBytes))
	if len(rawModels) == 0 {
		return nil, fmt.Errorf("agy models returned no models for this account")
	}
	models, routes := foldAgyModels(rawModels)
	rawIDs := make(map[string]bool, len(rawModels))
	for _, rm := range rawModels {
		rawIDs[rm.ID] = true
	}

	h.modelsMu.Lock()
	h.cachedModels = models
	h.rawModelIDs = rawIDs
	h.modelRoutes = routes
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
	rep, err := FetchUsageWithProxy(r.Context(), h.cfg.AgyBin, h.cfg.HomeDir, h.cfg.ProxyURL)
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
		Role       string `json:"role"`
		Content    any    `json:"content"`
		ToolCallID string `json:"tool_call_id"`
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

	select {
	case h.sem <- struct{}{}:
		defer func() { <-h.sem }()
	case <-r.Context().Done():
		return
	case <-h.closed:
		writeErr(w, http.StatusServiceUnavailable, "api_error", "worker_closing", "worker is shutting down")
		return
	}

	// Fast-path: wake up a live parked agy TUI session when the caller returns tool_result(s).
	convID := strings.TrimSpace(r.Header.Get("X-Apiary-Session-Id"))
	toolResults := extractTrailingToolResults(req)
	if len(toolResults) > 0 {
		if parked := h.claimParkedTurn(convID, toolResults); parked != nil {
			turnCtx, cancel := context.WithTimeout(r.Context(), h.cfg.TurnTimeout)
			defer cancel()
			h.driveTurnLoop(turnCtx, w, req.Model, req.Stream, parked)
			return
		}
		// If the parked session is gone (e.g. after worker restart), clear our synthetic
		// "agysess_" ID so agy starts a fresh conversation from the caller's full transcript
		// instead of failing on an unknown --conversation ID.
		if strings.HasPrefix(convID, "agysess_") {
			convID = ""
		}
	}

	prompt := buildTranscriptPrompt(req)
	if strings.TrimSpace(prompt) == "" {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "empty_messages", "messages cannot be empty")
		return
	}

	agyModel := h.resolveModelForTurn(r.Context(), req.Model, req.ReasoningEffort)

	// Try native `--conversation <uuid>` reuse for multi-turn chats scoped to the same GatewayKey
	// BEFORE enforcing the 180 KiB single-paste limit on the full replayed transcript, so long
	// conversations that only send a small new user message can still resume natively.
	scopeKey := strings.TrimSpace(r.Header.Get("X-Apiary-Gateway-Key-Id"))
	var resumePrompt string
	var saveSessionKey func(convUUID, replyText string)
	if scopeKey != "" {
		saveSessionKey = func(convUUID, replyText string) {
			if convUUID == "" || strings.TrimSpace(replyText) == "" {
				return
			}
			nextKey := fingerprintChatPrefix(scopeKey, agyModel, req, false, replyText)
			h.sessions.Put(nextKey, convUUID, time.Now())
		}
		if convID == "" && len(req.Messages) >= 3 && req.Messages[len(req.Messages)-1].Role == "user" {
			prefixKey := fingerprintChatPrefix(scopeKey, agyModel, req, true, "")
			if reusedUUID, ok := h.sessions.Take(prefixKey, h.cfg.HomeDir, time.Now()); ok {
				lastText := strings.TrimSpace(extractMsgText(req.Messages[len(req.Messages)-1].Content))
				if lastText != "" && len(lastText) <= maxPasteBytes {
					convID = reusedUUID
					resumePrompt = lastText
				}
			}
		}
	}

	seededConv := false
	if convID == "" && len(prompt) > maxPasteBytes {
		if steps, lastChunk, ok := buildSeedSteps(req, maxPasteBytes); ok {
			if seededID, serr := WriteSeededConversation(h.cfg.HomeDir, "", steps); serr == nil && seededID != "" {
				convID = seededID
				prompt = lastChunk
				seededConv = true
			}
		}
		if convID == "" {
			writeErr(w, http.StatusBadRequest, "invalid_request_error", "prompt_too_large", "prompt exceeds agy single-paste 180KB limit")
			return
		}
	}

	workDir, err := os.MkdirTemp("", "apiary-agy-turn-*")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "api_error", "tempdir_error", err.Error())
		return
	}

	_ = SettleHome(h.cfg.HomeDir)
	parsedTools := parseOpenAITools(req.Tools)
	settingsJSON, err := WriteDefaultAgentFiles(workDir, h.cfg.HomeDir, len(parsedTools) > 0)
	if err != nil {
		_ = os.RemoveAll(workDir)
		writeErr(w, http.StatusInternalServerError, "api_error", "workspace_setup_error", err.Error())
		return
	}

	var mcpSrv *agyMCPServer
	if len(parsedTools) > 0 {
		mcpSrv, err = newAgyMCPServer(parsedTools)
		if err != nil {
			_ = os.RemoveAll(workDir)
			writeErr(w, http.StatusInternalServerError, "api_error", "mcp_bridge_error", err.Error())
			return
		}
	}

	turnCtx, cancel := context.WithTimeout(r.Context(), h.cfg.TurnTimeout)
	defer cancel()

	if convID != "" && resumePrompt != "" && !seededConv {
		// Attempt native resume first; if agy rejects/exits early before prompt, transparently
		// rebuild a fresh conversation from the full transcript (matching Magpie agy-tui).
		if ok := h.runInteractiveTurn(turnCtx, w, req.Model, agyModel, workDir, settingsJSON, convID, resumePrompt, req.Stream, mcpSrv, true, saveSessionKey); ok {
			return
		}
		convID = ""
		if len(prompt) > maxPasteBytes {
			// Fall back to a freshly seeded conversation DB when resume fails on an oversized chat.
			if steps, lastChunk, ok := buildSeedSteps(req, maxPasteBytes); ok {
				if seededID, serr := WriteSeededConversation(h.cfg.HomeDir, "", steps); serr == nil && seededID != "" {
					convID = seededID
					prompt = lastChunk
				}
			}
			if convID == "" {
				writeErr(w, http.StatusBadRequest, "invalid_request_error", "prompt_too_large", "prompt exceeds agy single-paste 180KB limit")
				return
			}
		}
		workDir, err = os.MkdirTemp("", "apiary-agy-turn-*")
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "api_error", "tempdir_error", err.Error())
			return
		}
		settingsJSON, err = WriteDefaultAgentFiles(workDir, h.cfg.HomeDir, len(parsedTools) > 0)
		if err != nil {
			_ = os.RemoveAll(workDir)
			writeErr(w, http.StatusInternalServerError, "api_error", "workspace_setup_error", err.Error())
			return
		}
		mcpSrv = nil
		if len(parsedTools) > 0 {
			mcpSrv, err = newAgyMCPServer(parsedTools)
			if err != nil {
				_ = os.RemoveAll(workDir)
				writeErr(w, http.StatusInternalServerError, "api_error", "mcp_bridge_error", err.Error())
				return
			}
		}
	}

	h.runInteractiveTurn(turnCtx, w, req.Model, agyModel, workDir, settingsJSON, convID, prompt, req.Stream, mcpSrv, false, saveSessionKey)
}

func (h *WorkerHandler) parkTurn(p *parkedAgyTurn, calls []*agyPendingCall) bool {
	h.parkedMu.Lock()
	if h.closing {
		h.parkedMu.Unlock()
		return false
	}
	if h.parked == nil {
		h.parked = make(map[string]*parkedAgyTurn)
	}
	if h.cfg.MaxParked > 0 && len(h.parked) >= h.cfg.MaxParked {
		h.parkedMu.Unlock()
		return false
	}
	p.mu.Lock()
	if p.pendingCalls == nil {
		p.pendingCalls = make(map[string]*agyPendingCall, len(calls))
	}
	for _, c := range calls {
		p.pendingCalls[c.CallID] = c
	}
	p.expiresAt = time.Now().Add(agyParkTimeout)
	p.mu.Unlock()

	h.parked[p.sessionID] = p
	h.parkedMu.Unlock()

	// Bounded reaper ensures abandoned parked turns never leak PTY processes.
	go func(sid string, exp time.Time) {
		timer := time.NewTimer(time.Until(exp) + 2*time.Second)
		defer timer.Stop()
		select {
		case <-timer.C:
			h.parkedMu.Lock()
			cur, ok := h.parked[sid]
			if ok && cur == p {
				p.mu.Lock()
				expired := !p.closed && time.Now().After(p.expiresAt)
				p.mu.Unlock()
				if expired {
					delete(h.parked, sid)
					h.parkedMu.Unlock()
					p.cleanup()
					return
				}
			}
			h.parkedMu.Unlock()
		case <-h.closed:
		}
	}(p.sessionID, p.expiresAt)
	return true
}

func (h *WorkerHandler) claimParkedTurn(sessionID string, results []struct {
	CallID  string
	Content string
}) *parkedAgyTurn {
	// Strictly require the Gateway-verified X-Apiary-Session-Id AND atomically verify that at
	// least one incoming tool_call_id matches the session's current pendingCalls BEFORE removing
	// it from h.parked (preventing late duplicate callbacks from hijacking a newer tool batch).
	sid := strings.TrimSpace(sessionID)
	if sid == "" || len(results) == 0 {
		return nil
	}
	h.parkedMu.Lock()
	p := h.parked[sid]
	if p == nil {
		h.parkedMu.Unlock()
		return nil
	}
	p.mu.Lock()
	matched := false
	for _, res := range results {
		if _, ok := p.pendingCalls[res.CallID]; ok {
			matched = true
			break
		}
	}
	if !matched {
		p.mu.Unlock()
		h.parkedMu.Unlock()
		return nil
	}
	pending := p.pendingCalls
	p.pendingCalls = nil
	p.mu.Unlock()
	delete(h.parked, sid)
	h.parkedMu.Unlock()
	delivered := make(map[string]bool, len(results))
	for _, res := range results {
		if c, ok := pending[res.CallID]; ok {
			delivered[res.CallID] = true
			select {
			case c.ResultCh <- agyToolResult{Content: res.Content}:
			default:
			}
		}
	}
	// Unblock any remaining calls in the batch that the caller omitted so agy never deadlocks.
	for cid, c := range pending {
		if !delivered[cid] {
			select {
			case c.ResultCh <- agyToolResult{Content: "no tool result provided by caller", IsError: true}:
			default:
			}
		}
	}
	return p
}

func (h *WorkerHandler) runInteractiveTurn(
	ctx context.Context,
	w http.ResponseWriter,
	clientModel, agyModel, workDir, settingsJSON, convID, prompt string,
	stream bool,
	mcpSrv *agyMCPServer,
	allowResumeFallback bool,
	onCompleted func(convUUID, replyText string),
) bool {
	// Bind this turn strictly to its own conversation DB and starting step cursor so concurrent
	// turns on the same Hive Pod can never read another caller's conversation or reply.
	var dbPath string
	var knownDBs map[string]bool
	stepBase := int64(-1)
	genMetaBase := int64(-1)
	baselineKnown := true
	if convID != "" {
		dbPath = ConversationDBPath(h.cfg.HomeDir, convID)
		stepBase, baselineKnown = LastStepIndex(dbPath)
		if gIdx, ok := LastGenMetaIndex(dbPath); ok {
			genMetaBase = gIdx
		}
	} else {
		knownDBs = SnapshotConversationDBs(h.cfg.HomeDir)
	}

	// Isolate each turn's HOME/mcp_config.json under workDir/.turn-home so concurrent tool
	// turns never overwrite each other and non-tool turns never inherit stale MCP ports.
	turnHome := h.cfg.HomeDir
	var isoErr error
	if mcpSrv != nil {
		turnHome, isoErr = prepareIsolatedTurnHome(h.cfg.HomeDir, workDir, mcpSrv.url)
	} else {
		turnHome, isoErr = prepareIsolatedTurnHome(h.cfg.HomeDir, workDir, "")
	}
	if isoErr != nil {
		if mcpSrv != nil {
			mcpSrv.Close()
		}
		_ = os.RemoveAll(workDir)
		writeErr(w, http.StatusInternalServerError, "api_error", "mcp_config_error", isoErr.Error())
		return true
	}

	args := []string{
		"--settings", settingsJSON,
	}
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
		writeErr(w, http.StatusBadGateway, "api_error", "agy_pty_start_error", err.Error())
		return true
	}

	screenMu := &sync.Mutex{}
	screenBuf := &strings.Builder{}
	readyCh := make(chan struct{}, 1)
	exitedCh := make(chan error, 1)

	turn := &parkedAgyTurn{
		sessionID: newAgySessionID(),
		workDir:   workDir,
		ptmx:      ptmx,
		cmd:       cmd,
		mcpSrv:    mcpSrv,
		exitedCh:  exitedCh,
		screenMu:  screenMu,
		screenBuf: screenBuf,
		dbPath:      dbPath,
		knownDBs:    knownDBs,
		stepBase:    stepBase,
		genMetaBase: genMetaBase,
		baseKnown:   baselineKnown,
	}

	// Read PTY output, answer terminal capability queries (DA2 / OSC 10 / OSC 11), and detect readiness.
	go func() {
		buf := make([]byte, 8192)
		readySent := false
		trustConfirmed := false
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
				if !readySent {
					clean := stripAgyANSI(cur)
					if !trustConfirmed && detectAgyPromptKind(cur) == "trust" {
						// Auto-accept the folder trust prompt for our own isolated temp workDir.
						trustConfirmed = true
						_, _ = ptmx.Write([]byte("\r"))
					}
					if strings.Contains(clean, readyMarker) {
						readySent = true
						select {
						case readyCh <- struct{}{}:
						default:
						}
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
		screenMu.Lock()
		snippet := summarizePTYOutput(screenBuf.String())
		screenMu.Unlock()
		turn.cleanup()
		if allowResumeFallback {
			return false
		}
		msg := "agy exited before showing prompt"
		if snippet != "" {
			msg += ": " + snippet
		}
		writeErr(w, http.StatusBadGateway, "api_error", "agy_exited_early", msg)
		return true
	case <-startTimer.C:
		screenMu.Lock()
		snippet := summarizePTYOutput(screenBuf.String())
		screenMu.Unlock()
		turn.cleanup()
		if allowResumeFallback {
			return false
		}
		msg := "timed out waiting for agy TUI prompt"
		if snippet != "" {
			msg += ": " + snippet
		}
		writeErr(w, http.StatusGatewayTimeout, "api_error", "agy_start_timeout", msg)
		return true
	case <-ctx.Done():
		startTimer.Stop()
		turn.cleanup()
		return true
	}

	// Bounded experiments settle (matching Magpie agy-tui settle()): wait up to 3s for agy to
	// finish refreshing experiments after login so AGENTS.md, hooks, and MCP tools are loaded.
	if len(logsBefore) > 0 {
		settleDeadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(settleDeadline) {
			if agyExperimentsReady(h.cfg.HomeDir, workDir, logsBefore) {
				break
			}
			select {
			case <-ctx.Done():
				turn.cleanup()
				return true
			case <-time.After(100 * time.Millisecond):
			}
		}
	}

	// Inject sanitized prompt via bracketed paste and press Enter.
	pasted := sanitizePaste(prompt)
	_, _ = ptmx.Write([]byte("\x1b[200~" + pasted + "\x1b[201~"))
	time.Sleep(150 * time.Millisecond)
	_, _ = ptmx.Write([]byte("\r"))

	turn.onCompleted = onCompleted
	h.driveTurnLoop(ctx, w, clientModel, stream, turn)
	return true
}

func (h *WorkerHandler) driveTurnLoop(
	ctx context.Context,
	w http.ResponseWriter,
	clientModel string,
	stream bool,
	turn *parkedAgyTurn,
) {
	keptParked := false
	defer func() {
		if !keptParked {
			turn.cleanup()
		}
	}()

	// Poll agy's SQLite conversation DB for live streaming text & thinking deltas, while also
	// watching the MCP bridge channel for any tool_calls that should park this turn.
	chatID := fmt.Sprintf("chatcmpl-agy-%d", time.Now().UnixNano())
	created := time.Now().Unix()
	flusher, _ := w.(http.Flusher)
	streamStarted := false
	ensureStreamStarted := func() {
		if !stream || streamStarted {
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		streamStarted = true
	}

	writeScreenErr := func(se *agyScreenError) {
		if !streamStarted {
			if se.RetryAfterSeconds > 0 {
				w.Header().Set("Retry-After", fmt.Sprintf("%d", se.RetryAfterSeconds))
			}
			writeErr(w, se.Status, se.ErrType, se.ErrCode, se.Message)
			return
		}
		errPayload, _ := json.Marshal(map[string]any{
			"type": "error",
			"error": map[string]any{
				"type":    se.ErrType,
				"code":    se.ErrCode,
				"message": se.Message,
			},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\n", string(errPayload))
		if flusher != nil {
			flusher.Flush()
		}
	}

	ticker := time.NewTicker(livePollPeriod)
	defer ticker.Stop()

	var idleSince time.Time
	var lastApprovalDecline time.Time

	resolveOwnDB := func() string {
		if turn.dbPath != "" {
			return turn.dbPath
		}
		turn.dbPath = FindConversationDBForWorkspace(h.cfg.HomeDir, turn.workDir, turn.knownDBs)
		return turn.dbPath
	}

	emitChunk := func(delta map[string]any, finishReason any) {
		if !stream {
			return
		}
		ensureStreamStarted()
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

	var parkCh <-chan *agyPendingCall
	if turn.mcpSrv != nil {
		parkCh = turn.mcpSrv.parkCh
	}

	exitedAbnormal := false
	for {
		select {
		case <-ctx.Done():
			return
		case firstCall := <-parkCh:
			// Collect any additional parallel tool_calls emitted in the same turn (80ms batch window).
			calls := []*agyPendingCall{firstCall}
			batchTimer := time.NewTimer(80 * time.Millisecond)
		batchLoop:
			for {
				select {
				case extra := <-parkCh:
					calls = append(calls, extra)
				case <-batchTimer.C:
					break batchLoop
				}
			}
			batchTimer.Stop()

			// Capture and settle pre-park token usage, then advance stepBase & reset per-turn
			// accumulators so parked usage is neither lost nor double-counted on resume.
			if p := resolveOwnDB(); p != "" {
				if step, _ := ReadLiveReplyWithCursors(p, turn.stepBase, turn.genMetaBase); step != nil {
					if step.InputTokens > 0 || step.OutputTokens > 0 || step.CacheReadTokens > 0 || step.CacheCreationTokens > 0 {
						turn.inTok, turn.outTok, turn.ccTok, turn.crTok = step.InputTokens, step.OutputTokens, step.CacheCreationTokens, step.CacheReadTokens
					}
				}
				if curIdx, ok := LastStepIndex(p); ok && curIdx > turn.stepBase {
					turn.stepBase = curIdx
					turn.baseKnown = true
				}
				if curGen, ok := LastGenMetaIndex(p); ok && curGen > turn.genMetaBase {
					turn.genMetaBase = curGen
				}
			}
			parkIn, parkOut, parkCC, parkCR := turn.inTok, turn.outTok, turn.ccTok, turn.crTok
			parkText, parkThink := turn.sentText, turn.sentThink
			turn.inTok, turn.outTok, turn.ccTok, turn.crTok = 0, 0, 0, 0
			turn.sentText = ""
			turn.sentThink = ""

			// Once a turn parks for tool_calls, the native DB will contain intermediate tool calls
			// and results that are not represented by the initial request's text-only fingerprint.
			// Skip caching this session for native reuse so pruned follow-ups never inherit extra tool state.
			turn.onCompleted = nil

			if !h.parkTurn(turn, calls) {
				if stream {
					errPayload, _ := json.Marshal(map[string]any{
						"type": "error",
						"error": map[string]any{
							"type":    "rate_limit_error",
							"code":    "max_parked_turns_reached",
							"message": "account reached maximum parked tool-call sessions",
						},
					})
					_, _ = fmt.Fprintf(w, "data: %s\n\n", string(errPayload))
					if flusher != nil {
						flusher.Flush()
					}
					return
				}
				writeErr(w, http.StatusTooManyRequests, "rate_limit_error", "max_parked_turns_reached", "account reached maximum parked tool-call sessions")
				return
			}
			keptParked = true

			if stream {
				for i, c := range calls {
					emitChunk(map[string]any{
						"role": "assistant",
						"tool_calls": []map[string]any{{
							"index": i,
							"id":    c.CallID,
							"type":  "function",
							"function": map[string]any{
								"name":      c.OrigName,
								"arguments": c.Arguments,
							},
						}},
					}, nil)
					_, _ = fmt.Fprintf(w, ": apiary-parked call_id=%s session_id=%s\n\n", c.CallID, turn.sessionID)
				}
				emitChunk(map[string]any{}, "tool_calls")
				if parkIn > 0 || parkOut > 0 || parkCC > 0 || parkCR > 0 {
					_, _ = fmt.Fprintf(w, ": apiary-usage in=%d out=%d cc=%d cr=%d\n\n", parkIn, parkOut, parkCC, parkCR)
				}
				_, _ = w.Write([]byte("data: [DONE]\n\n"))
				if flusher != nil {
					flusher.Flush()
				}
				return
			}

			callIDs := make([]string, 0, len(calls))
			toolCallsPayload := make([]map[string]any, 0, len(calls))
			for _, c := range calls {
				callIDs = append(callIDs, c.CallID)
				toolCallsPayload = append(toolCallsPayload, map[string]any{
					"id":   c.CallID,
					"type": "function",
					"function": map[string]any{
						"name":      c.OrigName,
						"arguments": c.Arguments,
					},
				})
			}
			w.Header().Set("X-Apiary-Tool-Call-Id", strings.Join(callIDs, ","))
			w.Header().Set("X-Apiary-Session-Id", turn.sessionID)
			if parkIn > 0 || parkOut > 0 || parkCC > 0 || parkCR > 0 {
				w.Header().Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=%d,cr=%d", parkIn, parkOut, parkCC, parkCR))
			}
			w.Header().Set("Content-Type", "application/json")
			msg := map[string]any{
				"role":       "assistant",
				"content":    nil,
				"tool_calls": toolCallsPayload,
			}
			if parkText != "" {
				msg["content"] = parkText
			}
			if parkThink != "" {
				msg["reasoning_content"] = parkThink
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":      chatID,
				"object":  "chat.completion",
				"created": created,
				"model":   clientModel,
				"choices": []map[string]any{{
					"index":         0,
					"message":       msg,
					"finish_reason": "tool_calls",
				}},
			})
			return
		case <-turn.exitedCh:
			// Final read in case agy flushed right before exit.
			stepDone := false
			if p := resolveOwnDB(); p != "" && turn.baseKnown {
				if step, _ := ReadLiveReplyWithCursors(p, turn.stepBase, turn.genMetaBase); step != nil {
					stepDone = step.Done
					if step.InputTokens > 0 || step.OutputTokens > 0 || step.CacheReadTokens > 0 || step.CacheCreationTokens > 0 {
						turn.inTok, turn.outTok, turn.ccTok, turn.crTok = step.InputTokens, step.OutputTokens, step.CacheCreationTokens, step.CacheReadTokens
					}
					if len(step.Thinking) > len(turn.sentThink) {
						emitChunk(map[string]any{"role": "assistant", "reasoning_content": step.Thinking[len(turn.sentThink):]}, nil)
						turn.sentThink = step.Thinking
					}
					if len(step.Text) > len(turn.sentText) {
						emitChunk(map[string]any{"role": "assistant", "content": step.Text[len(turn.sentText):]}, nil)
						turn.sentText = step.Text
					}
				}
			}
			if !stepDone && turn.sentText == "" && turn.sentThink == "" {
				exitedAbnormal = true
			}
			goto done
		case <-ticker.C:
			// Fail fast on agy terminal warning notices (e.g. "⚠ ... Third-party quota reached ... Resets in ...")
			// and handle unexpected approval prompts or idle-return-to-prompt without a reply (matching Magpie agy-tui).
			if turn.sentText == "" && turn.sentThink == "" {
				turn.screenMu.Lock()
				rawScreen := turn.screenBuf.String()
				turn.screenMu.Unlock()
				if se := detectAgyScreenNotice(rawScreen); se != nil {
					writeScreenErr(se)
					return
				}
				if detectAgyPromptKind(rawScreen) == "approval" && time.Since(lastApprovalDecline) > time.Second {
					// Auto-decline agy's own built-in tool approval prompt (never accept).
					lastApprovalDecline = time.Now()
					_, _ = turn.ptmx.Write([]byte("\x1b"))
				}
				cleanScreen := stripAgyANSI(rawScreen)
				lastBusy := strings.LastIndex(cleanScreen, busyMarker)
				lastReady := strings.LastIndex(cleanScreen, readyMarker)
				if lastBusy >= 0 && lastReady > lastBusy {
					if idleSince.IsZero() {
						idleSince = time.Now()
					} else if time.Since(idleSince) >= 5*time.Second {
						// agy returned to its idle prompt after being busy and produced no reply.
						exitedAbnormal = true
						goto done
					}
				} else {
					idleSince = time.Time{}
				}
			}
			p := resolveOwnDB()
			if p == "" || !turn.baseKnown {
				continue
			}
			step, err := ReadLiveReplyWithCursors(p, turn.stepBase, turn.genMetaBase)
			if err != nil || step == nil {
				continue
			}
			if step.InputTokens > 0 || step.OutputTokens > 0 || step.CacheReadTokens > 0 || step.CacheCreationTokens > 0 {
				turn.inTok, turn.outTok, turn.ccTok, turn.crTok = step.InputTokens, step.OutputTokens, step.CacheCreationTokens, step.CacheReadTokens
			}
			if len(step.Thinking) > len(turn.sentThink) {
				emitChunk(map[string]any{"role": "assistant", "reasoning_content": step.Thinking[len(turn.sentThink):]}, nil)
				turn.sentThink = step.Thinking
			}
			if len(step.Text) > len(turn.sentText) {
				emitChunk(map[string]any{"role": "assistant", "content": step.Text[len(turn.sentText):]}, nil)
				turn.sentText = step.Text
			}
			if step.Done {
				goto done
			}
		}
	}

done:
	if exitedAbnormal {
		turn.screenMu.Lock()
		rawScreen := turn.screenBuf.String()
		turn.screenMu.Unlock()
		if se := detectAgyScreenNotice(rawScreen); se != nil {
			writeScreenErr(se)
			return
		}
		snippet := summarizePTYOutput(rawScreen)
		msg := "agy process exited before producing a reply"
		if snippet != "" {
			msg += ": " + snippet
		}
		if streamStarted {
			errPayload, _ := json.Marshal(map[string]any{
				"type": "error",
				"error": map[string]any{
					"type":    "api_error",
					"code":    "agy_exited_empty",
					"message": msg,
				},
			})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", string(errPayload))
			if flusher != nil {
				flusher.Flush()
			}
			return
		}
		writeErr(w, http.StatusBadGateway, "api_error", "agy_exited_empty", msg)
		return
	}
	if turn.onCompleted != nil && turn.dbPath != "" && strings.TrimSpace(turn.sentText) != "" {
		if uuid := agyConversationUUIDFromDB(turn.dbPath); uuid != "" {
			turn.onCompleted(uuid, turn.sentText)
		}
	}
	if stream {
		emitChunk(map[string]any{}, "stop")
		if turn.inTok > 0 || turn.outTok > 0 || turn.ccTok > 0 || turn.crTok > 0 {
			_, _ = fmt.Fprintf(w, ": apiary-usage in=%d out=%d cc=%d cr=%d\n\n", turn.inTok, turn.outTok, turn.ccTok, turn.crTok)
		}
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		if flusher != nil {
			flusher.Flush()
		}
		return
	}

	if turn.inTok > 0 || turn.outTok > 0 || turn.ccTok > 0 || turn.crTok > 0 {
		w.Header().Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=%d,cr=%d", turn.inTok, turn.outTok, turn.ccTok, turn.crTok))
	}
	msg := map[string]any{"role": "assistant", "content": turn.sentText}
	if turn.sentThink != "" {
		msg["reasoning_content"] = turn.sentThink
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

// summarizePTYOutput strips ANSI escape sequences and collapses whitespace from PTY output
// so early-exit diagnostics remain concise and readable in error logs.
func summarizePTYOutput(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] == 0x1b && i+1 < len(raw) {
			next := raw[i+1]
			if next == '[' {
				i += 2
				for i < len(raw) && !(raw[i] >= 0x40 && raw[i] <= 0x7e) {
					i++
				}
				continue
			}
			if next == ']' {
				i += 2
				for i < len(raw) && raw[i] != 0x07 {
					if raw[i] == 0x1b && i+1 < len(raw) && raw[i+1] == '\\' {
						i++
						break
					}
					i++
				}
				continue
			}
		}
		if raw[i] < 0x20 && raw[i] != '\n' && raw[i] != '\r' && raw[i] != '\t' {
			continue
		}
		b.WriteByte(raw[i])
	}
	clean := strings.Join(strings.Fields(b.String()), " ")
	const maxRunes = 240
	runes := []rune(clean)
	if len(runes) > maxRunes {
		return string(runes[:maxRunes]) + "..."
	}
	return clean
}

// WorkerSocketPath returns the host-side Unix socket path for an Agy Hive Pod (shared layout).
func WorkerSocketPath(dataDir, accountID string) string {
	return filepath.Join(dataDir, "workers", accountID, "worker.sock")
}
