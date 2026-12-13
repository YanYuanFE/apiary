package agybridge

import (
	"bytes"
	"context"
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
	"time"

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
	spares   agySparePool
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
		h.spares.closeAll()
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

	env := AgyEnv(h.cfg.HomeDir, os.Environ())
	if p := strings.TrimSpace(h.cfg.ProxyURL); p != "" {
		env = append(env, "HTTP_PROXY="+p, "HTTPS_PROXY="+p, "ALL_PROXY="+p, "http_proxy="+p, "https_proxy="+p, "all_proxy="+p)
	}
	runModels := func(args ...string) (string, string, error) {
		cmd := exec.CommandContext(mctx, h.cfg.AgyBin, args...)
		cmd.Env = env
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		return stdout.String(), stderr.String(), err
	}
	logsBefore := snapshotAgyLogs(h.cfg.HomeDir)
	outStr, errStr, err := runModels("--settings", `{"modelProvider":""}`, "models")
	if err != nil {
		// Retry plain `agy models` in case an older build doesn't accept --settings before subcommand.
		if se := detectAgyStartupRefusal(errStr + "\n" + outStr); se != nil {
			se = guardAgyAuthFailure(se, h.cfg.HomeDir, readAgyTurnLogs(h.cfg.HomeDir, "", logsBefore), errStr+"\n"+outStr)
			return nil, &UsageRefusalError{Status: se.Status, ErrType: se.ErrType, ErrCode: se.ErrCode, Message: se.Message}
		}
		outStr, errStr, err = runModels("models")
		if err != nil {
			if se := detectAgyStartupRefusal(errStr + "\n" + outStr); se != nil {
				se = guardAgyAuthFailure(se, h.cfg.HomeDir, readAgyTurnLogs(h.cfg.HomeDir, "", logsBefore), errStr+"\n"+outStr)
				return nil, &UsageRefusalError{Status: se.Status, ErrType: se.ErrType, ErrCode: se.ErrCode, Message: se.Message}
			}
			detail := strings.TrimSpace(errStr)
			if detail == "" {
				detail = strings.TrimSpace(outStr)
			}
			if detail != "" {
				if len(detail) > 400 {
					detail = detail[len(detail)-400:]
				}
				return nil, fmt.Errorf("agy models failed: %w (%s)", err, detail)
			}
			return nil, fmt.Errorf("agy models failed: %w", err)
		}
	}
	rawModels := parseAgyModelsOutput(outStr)
	if len(rawModels) == 0 {
		if se := detectAgyStartupRefusal(errStr + "\n" + outStr); se != nil {
			return nil, &UsageRefusalError{Status: se.Status, ErrType: se.ErrType, ErrCode: se.ErrCode, Message: se.Message}
		}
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
	if err != nil {
		var refusal *UsageRefusalError
		if errors.As(err, &refusal) {
			w.WriteHeader(refusal.Status)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models":     []provider.ModelOption{},
				"source":     "error",
				"error":      refusal.Message,
				"error_code": refusal.ErrCode,
			})
			return
		}
	}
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
		var refusal *UsageRefusalError
		if errors.As(err, &refusal) {
			writeErr(w, refusal.Status, refusal.ErrType, refusal.ErrCode, refusal.Message)
			return
		}
		writeErr(w, http.StatusBadGateway, "api_error", "agy_usage_error", err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rep)
}

type chatReq struct {
	Model                string `json:"model"`
	Stream               bool   `json:"stream"`
	ReasoningEffort      string `json:"reasoning_effort"`
	ReasoningEffortCamel string `json:"reasoningEffort"`
	Reasoning            *struct {
		Effort string `json:"effort"`
	} `json:"reasoning"`
	Thinking *struct {
		Type string `json:"type"`
	} `json:"thinking"`
	ToolChoice        any   `json:"tool_choice"`
	ParallelToolCalls *bool `json:"parallel_tool_calls"`
	Messages          []struct {
		Role       string `json:"role"`
		Content    any    `json:"content"`
		ToolCallID string `json:"tool_call_id"`
		IsError    bool   `json:"is_error"`
	} `json:"messages"`
	Tools []any `json:"tools"`
}

// extractAgyEffort resolves requested reasoning effort across header, snake/camel body fields,
// reasoning.effort, thinking.type=="disabled", and aliases ("none"/"off"->minimal, "ultra"->max),
// matching Magpie efforts.mjs effortOf.
func extractAgyEffort(req chatReq, headerEffort string) string {
	candidates := []string{
		headerEffort,
		req.ReasoningEffort,
		req.ReasoningEffortCamel,
	}
	if req.Reasoning != nil {
		candidates = append(candidates, req.Reasoning.Effort)
	}
	for _, raw := range candidates {
		e := strings.ToLower(strings.TrimSpace(raw))
		if e == "" {
			continue
		}
		if e == "none" || e == "off" {
			return "minimal"
		}
		if e == "ultra" {
			return "max"
		}
		if agyEffortRank(e) >= 0 {
			return e
		}
	}
	if req.Thinking != nil && strings.EqualFold(strings.TrimSpace(req.Thinking.Type), "disabled") {
		return "minimal"
	}
	return ""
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

	prompt, media, mediaErr := buildTranscriptPromptWithMedia(req)
	if mediaErr != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "unsupported_media", mediaErr.Error())
		return
	}
	if strings.TrimSpace(prompt) == "" && len(media) == 0 {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "empty_messages", "messages cannot be empty")
		return
	}

	effort := extractAgyEffort(req, r.Header.Get("X-Magpie-Effort"))
	agyModel := h.resolveModelForTurn(r.Context(), req.Model, effort)
	parsedTools, toolErr := parseOpenAIToolsWithChoice(req.Tools, req.ToolChoice)
	if toolErr != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "invalid_tools", toolErr.Error())
		return
	}
	toolsHash := agyToolsHash(parsedTools)
	parallelTools := true
	if req.ParallelToolCalls != nil {
		parallelTools = *req.ParallelToolCalls
	}

	// agy attaches video for any model, but only Gemini models can see video (Magpie index.mjs:3504).
	hasVideo := func(list []agyMedia) bool {
		for _, m := range list {
			if agyMediaKind(m.Type) == "video" {
				return true
			}
		}
		return false
	}
	isGeminiModel := strings.HasPrefix(strings.ToLower(strings.TrimSpace(req.Model)), "gemini-") ||
		strings.HasPrefix(strings.ToLower(strings.TrimSpace(agyModel)), "gemini-")
	if hasVideo(media) && !isGeminiModel {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "unsupported_media", fmt.Sprintf("%s takes no video; a Gemini model does", req.Model))
		return
	}

	// Try native `--conversation <uuid>` reuse for multi-turn chats scoped to the same GatewayKey
	// BEFORE enforcing the 180 KiB single-paste limit on the full replayed transcript, so long
	// conversations that only send a small new user message can still resume natively.
	scopeKey := strings.TrimSpace(r.Header.Get("X-Apiary-Gateway-Key-Id"))
	var resumePrompt string
	var resumeMedia []agyMedia
	var preferWorkDir string
	var saveSessionKey func(convUUID, replyText, workDir string)
	if scopeKey != "" {
		saveSessionKey = func(convUUID, replyText, workDir string) {
			if convUUID == "" || strings.TrimSpace(replyText) == "" {
				return
			}
			nextKey := fingerprintChatPrefix(scopeKey, agyModel, req, false, replyText)
			h.sessions.PutWithWorkDir(nextKey, convUUID, workDir, time.Now())
		}
		if convID == "" && len(req.Messages) >= 3 && req.Messages[len(req.Messages)-1].Role == "user" {
			prefixKey := fingerprintChatPrefix(scopeKey, agyModel, req, true, "")
			if reusedUUID, reusedDir, ok := h.sessions.TakeWithWorkDir(prefixKey, h.cfg.HomeDir, time.Now()); ok {
				var rMedia []agyMedia
				lastPart, rerr := extractMsgParts(req.Messages[len(req.Messages)-1].Content, &rMedia)
				lastText := strings.TrimSpace(lastPart)
				if rerr == nil && (lastText != "" || len(rMedia) > 0) && len(lastText) <= maxPasteBytes {
					convID = reusedUUID
					preferWorkDir = reusedDir
					resumePrompt = lastText
					resumeMedia = rMedia
				}
			}
		}
	}

	seededConv := false
	if convID == "" && len(prompt) > maxPasteBytes {
		steps, lastChunk, seedMedia, serr := buildSeedStepsWithMedia(req, maxPasteBytes)
		if serr == nil && len(steps) > 0 {
			if seededID, werr := WriteSeededConversation(h.cfg.HomeDir, "", steps); werr == nil && seededID != "" {
				convID = seededID
				prompt = lastChunk
				media = seedMedia
				seededConv = true
			}
		}
		if convID == "" {
			writeErr(w, http.StatusBadRequest, "invalid_request_error", "prompt_too_large", "prompt exceeds agy single-paste 180KB limit")
			return
		}
	}

	turnCtx, cancel := context.WithTimeout(r.Context(), h.cfg.TurnTimeout)
	defer cancel()

	if convID != "" && (resumePrompt != "" || len(resumeMedia) > 0) && !seededConv {
		// Attempt native resume first (reusing warm spare PTY or prior workDir if available);
		// if agy rejects/exits early before prompt, transparently rebuild from the full transcript.
		if ok := h.runInteractiveTurn(turnCtx, w, req.Model, agyModel, scopeKey, convID, preferWorkDir, resumePrompt, resumeMedia, req.Stream, parsedTools, toolsHash, parallelTools, true, false, saveSessionKey); ok {
			return
		}
		convID = ""
		preferWorkDir = ""
		if len(prompt) > maxPasteBytes {
			steps, lastChunk, seedMedia, serr := buildSeedStepsWithMedia(req, maxPasteBytes)
			if serr == nil && len(steps) > 0 {
				if seededID, werr := WriteSeededConversation(h.cfg.HomeDir, "", steps); werr == nil && seededID != "" {
					convID = seededID
					prompt = lastChunk
					media = seedMedia
					seededConv = true
				}
			}
			if convID == "" {
				writeErr(w, http.StatusBadRequest, "invalid_request_error", "prompt_too_large", "prompt exceeds agy single-paste 180KB limit")
				return
			}
		}
	}

	h.runInteractiveTurn(turnCtx, w, req.Model, agyModel, scopeKey, convID, preferWorkDir, prompt, media, req.Stream, parsedTools, toolsHash, parallelTools, false, seededConv, saveSessionKey)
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

func (h *WorkerHandler) claimParkedTurn(sessionID string, results []agyIncomingToolResult) *parkedAgyTurn {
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
			case c.ResultCh <- agyToolResult{Content: res.Content, IsError: res.IsError}:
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
	clientModel, agyModel, scopeKey, convID, preferWorkDir, prompt string,
	media []agyMedia,
	stream bool,
	parsedTools []agyMCPTool,
	toolsHash string,
	parallelTools bool,
	allowResumeFallback bool,
	seededConv bool,
	onCompleted func(convUUID, replyText, workDir string),
) bool {
	// Try reusing a warm spare PTY first (conversation-bound spare if convID != "", or
	// pre-warmed fresh spare if convID == ""), matching Magpie agy-tui startTurn/spares.
	spareLookupScope := ""
	if convID != "" {
		spareLookupScope = scopeKey
	}
	spareKey := agySpareKey(agyModel, toolsHash, convID, spareLookupScope)
	term := h.spares.take(ctx, spareKey)

	if term == nil {
		var err error
		term, err = h.launchAgyTerminal(agyModel, convID, preferWorkDir, parsedTools)
		if err != nil {
			if seededConv {
				forgetAgyConversation(h.cfg.HomeDir, convID)
			}
			writeErr(w, http.StatusBadGateway, "api_error", "agy_pty_start_error", err.Error())
			return true
		}
		select {
		case <-term.bootDone:
		case <-ctx.Done():
			term.cleanup()
			if seededConv {
				forgetAgyConversation(h.cfg.HomeDir, convID)
			}
			return true
		}
		if term.bootErr != nil {
			status := term.bootStatus
			if status == 0 {
				status = http.StatusBadGateway
			}
			code := term.bootErrCode
			if code == "" {
				code = "agy_exited_early"
			}
			errMsg := term.bootErr.Error()
			term.cleanup()
			if seededConv {
				forgetAgyConversation(h.cfg.HomeDir, convID)
			}
			if allowResumeFallback {
				return false
			}
			errType := "api_error"
			switch status {
			case http.StatusForbidden:
				errType = "permission_error"
			case http.StatusUnauthorized:
				errType = "authentication_error"
			case http.StatusTooManyRequests:
				errType = "rate_limit_error"
			case http.StatusBadRequest:
				errType = "invalid_request_error"
			}
			writeErr(w, status, errType, code, errMsg)
			return true
		}
	}

	// Pre-warm a fresh spare for the next new request with the same (model, tools).
	if convID == "" {
		go h.prewarmFreshSpare(agyModel, parsedTools, toolsHash)
	}

	// Reset rolling screen buffer before this turn so reused spare PTYs start with a clean screen.
	term.screenMu.Lock()
	term.screenBuf.Reset()
	term.screenMu.Unlock()

	// Refresh SQLite step & gen_metadata baselines right before pasting this turn's prompt.
	dbPath := term.dbPath
	knownDBs := term.knownDBs
	stepBase := int64(-1)
	genMetaBase := int64(-1)
	baselineKnown := true
	if dbPath != "" {
		stepBase, baselineKnown = LastStepIndex(dbPath)
		if gIdx, ok := LastGenMetaIndex(dbPath); ok {
			genMetaBase = gIdx
		}
	} else if convID != "" {
		dbPath = ConversationDBPath(h.cfg.HomeDir, convID)
		term.dbPath = dbPath
		stepBase, baselineKnown = LastStepIndex(dbPath)
		if gIdx, ok := LastGenMetaIndex(dbPath); ok {
			genMetaBase = gIdx
		}
	} else {
		knownDBs = SnapshotConversationDBs(h.cfg.HomeDir)
		term.knownDBs = knownDBs
	}

	offered := make(map[string]bool, len(parsedTools))
	for _, t := range parsedTools {
		offered[t.OrigName] = true
	}
	var seededID string
	if seededConv {
		seededID = convID
	}

	turn := &parkedAgyTurn{
		sessionID: newAgySessionID(),
		term:      term,
		spareMeta: &agySpareReturnMeta{
			agyModel:  agyModel,
			toolsHash: toolsHash,
			scopeKey:  scopeKey,
		},
		workDir:       term.workDir,
		ptmx:          term.ptmx,
		cmd:           term.cmd,
		mcpSrv:        term.mcpSrv,
		exitedCh:      term.exitedCh,
		screenMu:      term.screenMu,
		screenBuf:     term.screenBuf,
		dbPath:        dbPath,
		knownDBs:      knownDBs,
		stepBase:      stepBase,
		genMetaBase:   genMetaBase,
		baseKnown:     baselineKnown,
		offeredTools:  offered,
		parallelTools: parallelTools,
		seededConvID:  seededID,
		onCompleted:   onCompleted,
	}

	// Attach inline image/video media files via bracketed path paste (matching Magpie index.mjs).
	if len(media) > 0 {
		attachDir := filepath.Join(term.workDir, fmt.Sprintf("attachments-%d", time.Now().UnixNano()))
		files, merr := writeAgyMedia(attachDir, media)
		if merr != nil {
			turn.cleanup()
			writeErr(w, http.StatusInternalServerError, "api_error", "media_write_error", merr.Error())
			return true
		}
		sent := 0
		for _, paste := range agyAttachmentPastes(files) {
			_, _ = term.ptmx.Write([]byte(paste))
			sent += agyPasteLines
			if sent > len(files) {
				sent = len(files)
			}
			attachDeadline := time.Now().Add(15 * time.Second)
			attachedOK := false
			for time.Now().Before(attachDeadline) {
				term.screenMu.Lock()
				cur := term.screenBuf.String()
				term.screenMu.Unlock()
				if countAgyAttached(cur) >= sent {
					attachedOK = true
					break
				}
				select {
				case <-ctx.Done():
					turn.cleanup()
					return true
				case <-term.exitedCh:
					turn.cleanup()
					writeErr(w, http.StatusBadGateway, "api_error", "agy_exited_early", "agy exited while attaching media")
					return true
				case <-time.After(100 * time.Millisecond):
				}
			}
			if !attachedOK {
				term.screenMu.Lock()
				cur := term.screenBuf.String()
				term.screenMu.Unlock()
				got := countAgyAttached(cur)
				snippet := summarizePTYOutput(cur)
				turn.cleanup()
				msg := fmt.Sprintf("agy didn't attach %d media file(s) (it shows %d)", len(files), got)
				if snippet != "" {
					msg += ": " + snippet
				}
				writeErr(w, http.StatusBadGateway, "api_error", "agy_attach_failed", msg)
				return true
			}
		}
	}

	// Inject sanitized prompt via bracketed paste and press Enter.
	pasted := sanitizePaste(prompt)
	if pasted != "" {
		_, _ = term.ptmx.Write([]byte("\x1b[200~" + pasted + "\x1b[201~"))
		time.Sleep(150 * time.Millisecond)
	}
	_, _ = term.ptmx.Write([]byte("\r"))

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

	var logStartOffsets map[string]int64
	if turn.term != nil {
		logStartOffsets = snapshotAgyLogOffsets(h.cfg.HomeDir, turn.workDir, turn.term.logsBefore)
	}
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
		if se != nil && se.Status == http.StatusUnauthorized && turn.term != nil {
			turn.screenMu.Lock()
			rawScreen := turn.screenBuf.String()
			turn.screenMu.Unlock()
			se = guardAgyAuthFailure(se, h.cfg.HomeDir, readAgyTurnLogs(h.cfg.HomeDir, turn.workDir, turn.term.logsBefore), rawScreen)
		}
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
	var lastLogRefusalCheck time.Time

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
				if time.Since(lastLogRefusalCheck) >= time.Second && turn.term != nil {
					lastLogRefusalCheck = time.Now()
					if se := detectAgyLogRefusal(h.cfg.HomeDir, turn.workDir, turn.term.logsBefore); se != nil {
						writeScreenErr(se)
						return
					}
					if se := detectAgyTurnLogRateLimit(h.cfg.HomeDir, turn.workDir, turn.term.logsBefore, logStartOffsets); se != nil {
						writeScreenErr(se)
						return
					}
				}
				if detectAgyPromptKind(rawScreen) == "approval" && time.Since(lastApprovalDecline) > time.Second {
					// Auto-decline agy's own built-in tool approval prompt (never accept).
					lastApprovalDecline = time.Now()
					_, _ = turn.ptmx.Write([]byte("\x1b"))
				}
				if detectAgyPromptKind(rawScreen) == "question" {
					// agy triggered its built-in ask_question prompt; return the question text
					// cleanly as the assistant reply instead of hanging until timeout.
					if qText := strings.TrimSpace(summarizePTYOutput(rawScreen)); qText != "" {
						turn.rawText = qText
						emitChunk(map[string]any{"role": "assistant", "content": qText}, nil)
						turn.sentText = qText
						goto done
					}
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
			if len(step.Text) > len(turn.rawText) {
				turn.rawText = step.Text
				safeEnd := len(step.Text)
				if len(turn.offeredTools) > 0 && !step.Done {
					safeEnd = heldAgyTextCallIndex(step.Text)
				}
				if safeEnd > len(turn.sentText) {
					emitChunk(map[string]any{"role": "assistant", "content": step.Text[len(turn.sentText):safeEnd]}, nil)
					turn.sentText = step.Text[:safeEnd]
				}
			}
			if step.Done {
				goto done
			}
		}
	}

done:
	if exitedAbnormal {
		if turn.seededConvID != "" {
			forgetAgyConversation(h.cfg.HomeDir, turn.seededConvID)
		}
		turn.screenMu.Lock()
		rawScreen := turn.screenBuf.String()
		turn.screenMu.Unlock()
		if se := detectAgyScreenNotice(rawScreen); se != nil {
			writeScreenErr(se)
			return
		}
		if turn.term != nil {
			if se := detectAgyLogRefusal(h.cfg.HomeDir, turn.workDir, turn.term.logsBefore); se != nil {
				writeScreenErr(se)
				return
			}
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

	fullText := turn.rawText
	if fullText == "" {
		fullText = turn.sentText
	}
	if prefix, textCalls, isTextCalls := parseAgyTextCalls(fullText, turn.offeredTools, turn.parallelTools); isTextCalls {
		// Emit fallback text-encoded tool calls as standard OpenAI tool_calls (Magpie index.mjs textCalls).
		if stream {
			if len(prefix) > len(turn.sentText) {
				emitChunk(map[string]any{"role": "assistant", "content": prefix[len(turn.sentText):]}, nil)
				turn.sentText = prefix
			}
			for i, tc := range textCalls {
				emitChunk(map[string]any{
					"role": "assistant",
					"tool_calls": []map[string]any{{
						"index": i,
						"id":    tc.ID,
						"type":  "function",
						"function": map[string]any{
							"name":      tc.Name,
							"arguments": tc.Arguments,
						},
					}},
				}, nil)
			}
			emitChunk(map[string]any{}, "tool_calls")
			if turn.inTok > 0 || turn.outTok > 0 || turn.ccTok > 0 || turn.crTok > 0 {
				_, _ = fmt.Fprintf(w, ": apiary-usage in=%d out=%d cc=%d cr=%d\n\n", turn.inTok, turn.outTok, turn.ccTok, turn.crTok)
			}
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			if flusher != nil {
				flusher.Flush()
			}
			return
		}
		toolCallsPayload := make([]map[string]any, 0, len(textCalls))
		for _, tc := range textCalls {
			toolCallsPayload = append(toolCallsPayload, map[string]any{
				"id":   tc.ID,
				"type": "function",
				"function": map[string]any{
					"name":      tc.Name,
					"arguments": tc.Arguments,
				},
			})
		}
		if turn.inTok > 0 || turn.outTok > 0 || turn.ccTok > 0 || turn.crTok > 0 {
			w.Header().Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=%d,cr=%d", turn.inTok, turn.outTok, turn.ccTok, turn.crTok))
		}
		msg := map[string]any{"role": "assistant", "content": nil, "tool_calls": toolCallsPayload}
		if prefix != "" {
			msg["content"] = prefix
		}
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
				"finish_reason": "tool_calls",
			}},
		})
		return
	}
	// Flush any held trailing text that turned out not to be a text tool call.
	if len(fullText) > len(turn.sentText) {
		emitChunk(map[string]any{"role": "assistant", "content": fullText[len(turn.sentText):]}, nil)
		turn.sentText = fullText
	}

	if turn.onCompleted != nil && turn.dbPath != "" && strings.TrimSpace(turn.sentText) != "" {
		if convUUID := agyConversationUUIDFromDB(turn.dbPath); convUUID != "" {
			turn.onCompleted(convUUID, turn.sentText, turn.workDir)
			// Retain the live agy terminal in the spares pool so the next turn of this conversation
			// skips cold-start latency (matching Magpie agy-tui leaveSpare).
			if turn.term != nil && turn.term.alive.Load() && turn.spareMeta != nil {
				turn.term.convID = convUUID
				turn.term.dbPath = turn.dbPath
				sKey := agySpareKey(turn.spareMeta.agyModel, turn.spareMeta.toolsHash, convUUID, turn.spareMeta.scopeKey)
				if h.spares.put(sKey, turn.term) {
					keptParked = true
				}
			}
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
	p, _, _ := buildTranscriptPromptWithMedia(req)
	return p
}

func buildTranscriptPromptWithMedia(req chatReq) (string, []agyMedia, error) {
	var media []agyMedia
	if len(req.Messages) == 1 && strings.EqualFold(req.Messages[0].Role, "user") {
		txt, err := extractMsgParts(req.Messages[0].Content, &media)
		return txt, media, err
	}
	var parts []string
	for _, m := range req.Messages {
		rawTxt, err := extractMsgParts(m.Content, &media)
		if err != nil {
			return "", nil, err
		}
		txt := strings.TrimSpace(rawTxt)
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
	return strings.Join(parts, "\n\n"), media, nil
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
