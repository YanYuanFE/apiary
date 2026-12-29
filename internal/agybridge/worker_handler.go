package agybridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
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
	AgyBin                                    string // path to official `agy` binary (>= 1.5.19)
	HomeDir                                   string // per-account isolated agy HOME
	ProxyURL                                  string // optional HTTP/SOCKS5 proxy URL when running in-process on host
	Identity                                  DeviceIdentity
	MaxActive                                 int
	MaxParked                                 int
	StartWait                                 time.Duration
	TurnTimeout                               time.Duration
	IdleTimeout, StreamIdleTimeout, Keepalive time.Duration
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
		c.TurnTimeout = agyDuration("AGY_TUI_TURN_TIMEOUT_MS", 15*time.Minute)
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = agyDuration("AGY_TUI_IDLE_TIMEOUT_MS", 4*time.Minute)
	}
	if c.StreamIdleTimeout <= 0 {
		c.StreamIdleTimeout = agyDuration("AGY_TUI_STREAM_IDLE_TIMEOUT_MS", 4*time.Minute)
	}
	if c.Keepalive <= 0 {
		c.Keepalive = agyDuration("AGY_TUI_KEEPALIVE_MS", 15*time.Second)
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

	modelsMu         sync.Mutex
	modelsFetched    time.Time
	modelsDiskCached bool
	cachedModels     []provider.ModelOption
	rawModels        []provider.ModelOption
	cachedTier       string
	cachedTierName   string
	tierProbed       bool
	rawModelIDs      map[string]bool
	modelRoutes      map[string]agyEffortRoute

	helpOnce      sync.Once
	noDefaultCust bool

	parkedMu sync.Mutex
	closing  bool
	parked   map[string]*parkedAgyTurn // sessionID -> live parked turn

	sessions agySessionCache
	spares   agySparePool
	sweepWG  sync.WaitGroup
}

type agyEffortRoute struct {
	byEffort      map[string]string
	efforts       []string
	defaultEffort string
}

func NewWorkerHandler(cfg Config) *WorkerHandler {
	cfg.normalize()
	if _, err := EnsureDeviceIdentity(cfg.HomeDir, cfg.Identity); err != nil {
		// Logged best-effort; per-exec agyCommand retries before launch.
	}
	h := &WorkerHandler{
		cfg:    cfg,
		sem:    make(chan struct{}, cfg.MaxActive),
		closed: make(chan struct{}),
	}
	if disk, ok, _ := readAgyModelsCacheFile(cfg.HomeDir); ok {
		h.modelsDiskCached = true
		h.cachedTier = disk.Tier
		h.cachedTierName = disk.TierName
		if len(disk.RawModels) > 0 {
			h.rawModels = disk.RawModels
			h.cachedModels = disk.Models
			rawIDs := make(map[string]bool, len(disk.RawModels))
			for _, rm := range disk.RawModels {
				rawIDs[rm.ID] = true
			}
			h.rawModelIDs = rawIDs
			_, h.modelRoutes = foldAgyModels(disk.RawModels)
		}
	}
	if cfg.HomeDir != "" {
		cleanStaleManagedMCPConfig(cfg.HomeDir)
	}
	h.sessions.open(cfg.HomeDir, &h.spares)
	if cfg.HomeDir != "" {
		h.sweepWG.Add(1)
		go h.runHomeSweeper()
	}
	return h
}

func (h *WorkerHandler) parkedConvIDs() map[string]bool {
	h.parkedMu.Lock()
	defer h.parkedMu.Unlock()
	if len(h.parked) == 0 {
		return nil
	}
	ids := make(map[string]bool, len(h.parked))
	for _, p := range h.parked {
		if p != nil && p.dbPath != "" {
			if id := agyConversationUUIDFromDB(p.dbPath); id != "" {
				ids[id] = true
			}
		}
	}
	return ids
}

func (h *WorkerHandler) runHomeSweeper() {
	defer h.sweepWG.Done()
	select {
	case <-h.closed:
		return
	default:
		h.sessions.sweepHome(time.Now(), h.parkedConvIDs())
	}
	ticker := time.NewTicker(agySweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-h.closed:
			return
		case <-ticker.C:
			h.sessions.sweepHome(time.Now(), h.parkedConvIDs())
		}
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
		h.sweepWG.Wait()
		h.sessions.close()
		h.spares.closeAll()
		h.parkedMu.Lock()
		h.closing = true
		all := make([]*parkedAgyTurn, 0, len(h.parked))
		for id, p := range h.parked {
			p.reaper.Stop()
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
	for i := range folded {
		folded[i].ContextLength = provider.AgyContextLength(folded[i].ID)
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
	return m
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

	env := AgyEnvWithIdentity(h.cfg.HomeDir, os.Environ(), h.cfg.Identity)
	if p := strings.TrimSpace(h.cfg.ProxyURL); p != "" {
		env = append(env, "HTTP_PROXY="+p, "HTTPS_PROXY="+p, "ALL_PROXY="+p, "http_proxy="+p, "https_proxy="+p, "all_proxy="+p)
	}
	runModels := func(args ...string) (string, string, error) {
		cmd := agyCommand(mctx, h.cfg.AgyBin, h.cfg.HomeDir, h.cfg.Identity, args...)
		cmd.Env = env
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		return stdout.String(), stderr.String(), err
	}
	logsBefore := snapshotAgyLogs(h.cfg.HomeDir)
	outStr, errStr, err := runModels("--settings", `{"modelProvider":""}`, "models")
	refusal := detectAgyStartupRefusal(errStr + "\n" + outStr)
	if err != nil && refusal == nil && mctx.Err() == nil {
		outStr, errStr, err = runModels("models")
		refusal = detectAgyStartupRefusal(errStr + "\n" + outStr)
	}
	rawModels := parseAgyModelsOutput(outStr)
	var probedTier, probedTierName string
	acpProbed := false
	if err != nil || len(rawModels) == 0 {
		if refusal != nil {
			if refusal.ErrCode == "agy_not_eligible" {
				rawModels, probedTier, probedTierName = probeAcpSessionWithIdentity(ctx, h.cfg.AgyBin, h.cfg.HomeDir, h.cfg.Identity, env, 15*time.Second)
				acpProbed = true
			} else {
				rawModels = nil
			}
			if len(rawModels) == 0 {
				se := guardAgyAuthFailure(refusal, h.cfg.HomeDir, readAgyTurnLogs(h.cfg.HomeDir, "", logsBefore), errStr+"\n"+outStr)
				return nil, &UsageRefusalError{Status: se.Status, ErrType: se.ErrType, ErrCode: se.ErrCode, Message: se.Message}
			}
		} else if err != nil {
			detail := strings.TrimSpace(firstNonEmpty(errStr, outStr))
			if detail != "" {
				return nil, fmt.Errorf("agy models failed: %w (%s)", err, detail[max(0, len(detail)-400):])
			}
			return nil, fmt.Errorf("agy models failed: %w", err)
		} else {
			return nil, fmt.Errorf("agy models returned no models for this account")
		}
	}
	if !acpProbed {
		_, probedTier, probedTierName = probeAcpSessionWithIdentity(ctx, h.cfg.AgyBin, h.cfg.HomeDir, h.cfg.Identity, env, 10*time.Second)
	}
	models, routes := foldAgyModels(rawModels)
	rawIDs := make(map[string]bool, len(rawModels))
	for _, rm := range rawModels {
		rawIDs[rm.ID] = true
	}

	now := time.Now()
	h.modelsMu.Lock()
	h.cachedModels = models
	h.rawModels = append([]provider.ModelOption(nil), rawModels...)
	h.rawModelIDs = rawIDs
	h.modelRoutes = routes
	h.modelsFetched = now
	if probedTier != "" {
		h.cachedTier = probedTier
		h.cachedTierName = probedTierName
		h.tierProbed = true
	}
	if writeAgyModelsCache(h.cfg.HomeDir, agyModelsDiskCache{
		FetchedAt: now.UTC(),
		Tier:      h.cachedTier,
		TierName:  h.cachedTierName,
		Models:    models,
		RawModels: rawModels,
	}) {
		h.modelsDiskCached = true
	}
	h.modelsMu.Unlock()
	return models, nil
}

// diskRawModels returns the account's cached raw `agy models` list from disk.
// If a previously cached disk file was removed (ENOENT), it clears the in-memory model list
// so removed caches never cause stale unlisted-model refusals (agy-tui 0.1.100).
func (h *WorkerHandler) diskRawModels() []provider.ModelOption {
	h.modelsMu.Lock()
	defer h.modelsMu.Unlock()
	disk, ok, missing := readAgyModelsCacheFile(h.cfg.HomeDir)
	if ok {
		h.modelsDiskCached = true
		if len(disk.RawModels) > 0 {
			h.rawModels = append([]provider.ModelOption(nil), disk.RawModels...)
			rawIDs := make(map[string]bool, len(disk.RawModels))
			for _, rm := range disk.RawModels {
				rawIDs[rm.ID] = true
			}
			h.rawModelIDs = rawIDs
			h.cachedModels, h.modelRoutes = foldAgyModels(disk.RawModels)
			return append([]provider.ModelOption(nil), h.rawModels...)
		}
		h.rawModels = nil
		return nil
	}
	if missing {
		if h.modelsDiskCached {
			h.modelsDiskCached = false
			h.rawModels = nil
			h.cachedModels = nil
			h.rawModelIDs = nil
			h.modelRoutes = nil
			h.modelsFetched = time.Time{}
		}
		return nil
	}
	return append([]provider.ModelOption(nil), h.rawModels...)
}

func (h *WorkerHandler) modelListEntry(agyModel string) (name string, listed bool) {
	if agyModel == "" {
		return "", false
	}
	h.modelsMu.Lock()
	list := h.rawModels
	h.modelsMu.Unlock()
	if len(list) == 0 {
		list = h.diskRawModels()
	}
	for _, m := range list {
		if m.ID == agyModel {
			return m.Name, true
		}
	}
	return "", false
}

func (h *WorkerHandler) checkModelSwap(term *agyLiveTerminal, agyModel string, onScreen bool) (*agyScreenError, bool) {
	if term == nil || agyModel == "" {
		return nil, false
	}
	name, listed := h.modelListEntry(agyModel)
	screen := ""
	if onScreen {
		screen = term.screen()
	}
	swap := detectAgyModelSwap(screen, readAgyTurnLogs(h.cfg.HomeDir, term.workDir, term.logsBefore), name, listed)
	return agyModelFailure(agyModel, swap)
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
	rep, err := FetchUsageWithIdentity(r.Context(), h.cfg.AgyBin, h.cfg.HomeDir, h.cfg.ProxyURL, h.cfg.Identity)
	if err != nil {
		var refusal *UsageRefusalError
		if errors.As(err, &refusal) {
			msg := refusal.Message
			if refusal.ErrCode == "agy_not_eligible" {
				h.modelsMu.Lock()
				tier, tierName := h.cachedTier, h.cachedTierName
				h.modelsMu.Unlock()
				if tier != "" {
					plan := firstNonEmpty(agyTierPlan(tier, tierName), tier)
					if note := servedIneligibleNote(plan); note != "" {
						msg = note
					}
				}
			}
			writeErr(w, refusal.Status, refusal.ErrType, refusal.ErrCode, msg)
			return
		}
		writeErr(w, http.StatusBadGateway, "api_error", "agy_usage_error", err.Error())
		return
	}
	h.modelsMu.Lock()
	tier, tierName, shouldProbe := h.cachedTier, h.cachedTierName, h.cachedTier == "" && !h.tierProbed
	if shouldProbe {
		h.tierProbed = true
	}
	h.modelsMu.Unlock()
	if shouldProbe && strings.TrimSpace(h.cfg.AgyBin) != "" {
		env := AgyEnvWithIdentity(h.cfg.HomeDir, os.Environ(), h.cfg.Identity)
		if p := strings.TrimSpace(h.cfg.ProxyURL); p != "" {
			env = append(env, "HTTP_PROXY="+p, "HTTPS_PROXY="+p, "ALL_PROXY="+p, "http_proxy="+p, "https_proxy="+p, "all_proxy="+p)
		}
		_, probedTier, probedTierName := probeAcpSessionWithIdentity(r.Context(), h.cfg.AgyBin, h.cfg.HomeDir, h.cfg.Identity, env, 8*time.Second)
		if probedTier != "" {
			tier, tierName = probedTier, probedTierName
			h.modelsMu.Lock()
			h.cachedTier = probedTier
			h.cachedTierName = probedTierName
			if writeAgyModelsCache(h.cfg.HomeDir, agyModelsDiskCache{
				FetchedAt: h.modelsFetched.UTC(),
				Tier:      probedTier,
				TierName:  probedTierName,
				Models:    h.cachedModels,
				RawModels: h.rawModels,
			}) {
				h.modelsDiskCached = true
			}
			h.modelsMu.Unlock()
		}
	}
	if plan := agyTierPlan(tier, tierName); plan != "" {
		rep.PlanType = plan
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
	ToolChoice        any           `json:"tool_choice"`
	ParallelToolCalls *bool         `json:"parallel_tool_calls"`
	Messages          []chatMessage `json:"messages"`
	Tools             []any         `json:"tools"`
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
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, guard.MaxRequestBytes+1))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "read_body_error", err.Error())
		return
	}
	if len(rawBody) > guard.MaxRequestBytes {
		writeErr(w, 413, "invalid_request_error", "request_too_large", "request body exceeds 512 MiB")
		return
	}
	var req chatReq
	if err := decodeToolJSON(rawBody, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", err.Error())
		return
	}

	if signedOut(h.cfg.HomeDir) {
		writeErr(w, 401, "authentication_error", "agy_auth_failed", "agy is signed out; sign in again")
		return
	}
	if r.Header.Get("X-Apiary-Join-Wakeup") == "1" {
		rejectIncomplete(w)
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

	convID := strings.TrimSpace(r.Header.Get("X-Apiary-Session-Id"))
	toolResults := extractTrailingToolResults(req)
	if convID == "" {
		for i := len(req.Messages) - 1; i >= 0 && req.Messages[i].Role != "tool"; i-- {
			if req.Messages[i].Role == "assistant" {
				toolResults = nil
				break
			}
		}
	}
	effort := extractAgyEffort(req, r.Header.Get("X-Magpie-Effort"))
	agyModel := h.resolveModelForTurn(r.Context(), req.Model, effort)
	if why := unlistedAgyModel(agyModel, h.diskRawModels()); why != "" {
		agyModelUnservedErr(req.Model, why).write(w)
		return
	}
	isGeminiModel := strings.HasPrefix(strings.ToLower(strings.TrimSpace(req.Model)), "gemini-") ||
		strings.HasPrefix(strings.ToLower(strings.TrimSpace(agyModel)), "gemini-")
	if hasCurrentPdf(req.Messages) && !isGeminiModel {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "unsupported_media", fmt.Sprintf("%s takes no PDF; a Gemini model does", req.Model))
		return
	}

	prompt, media, pdfs, mediaErr := buildTranscriptPromptWithMediaAndPDF(req, isGeminiModel)
	if mediaErr != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "unsupported_media", mediaErr.Error())
		return
	}
	if strings.TrimSpace(prompt) == "" && len(media) == 0 && len(pdfs) == 0 {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "empty_messages", "messages cannot be empty")
		return
	}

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
	if hasVideo(media) && !isGeminiModel {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "unsupported_media", fmt.Sprintf("%s takes no video; a Gemini model does", req.Model))
		return
	}

	// Try native `--conversation <uuid>` reuse for multi-turn chats scoped to the same GatewayKey
	// BEFORE enforcing the 180 KiB single-paste limit on the full replayed transcript, so long
	// conversations that only send a small new user message can still resume natively.
	scopeKey := ToolScope(strings.TrimSpace(r.Header.Get("X-Apiary-Gateway-Key-Id")), r.Header.Get("X-Apiary-Conversation"))
	var resumePrompt string
	var resumeMedia []agyMedia
	var resumePDFs []agyPDF
	var preferWorkDir string
	turnCtx, cancel := context.WithTimeout(r.Context(), h.cfg.TurnTimeout)
	defer cancel()
	var saveSessionKey func(convUUID, replyText, workDir string)
	if scopeKey != "" {
		saveSessionKey = func(convUUID, replyText, workDir string) {
			if convUUID == "" || strings.TrimSpace(replyText) == "" {
				return
			}
			nextKey := chatPrefix(scopeKey, agyModel+"|"+toolsHash, req, false, replyText)
			h.sessions.putPrefix(nextKey, convUUID, workDir, time.Now())
		}
	}
	if len(toolResults) > 0 && convID != "" {
		if parked := h.claimParkedTurn(turnCtx, convID, scopeKey, agyModel, toolsHash, req, toolResults); parked != nil {
			if !parked.cutHistory {
				parked.onCompleted = saveSessionKey
			}
			parked.history = req.Messages
			parked.parallelTools = parallelTools
			h.driveTurnLoop(turnCtx, w, req.Model, req.Stream, parked)
			return
		}
		if turnCtx.Err() != nil {
			if turnCtx.Err() == context.DeadlineExceeded {
				turnTimeoutError().write(w)
			}
			return
		}
	}
	if r.Header.Get("X-Apiary-Live-Only") == "1" || len(toolResults) > 0 && !completeExchange(req, toolResults) {
		rejectIncomplete(w)
		return
	}
	if strings.HasPrefix(convID, "agysess_") {
		convID = ""
	}
	if scopeKey != "" {
		if convID == "" && len(req.Messages) >= 3 && req.Messages[len(req.Messages)-1].Role == "user" {
			prefixKey := chatPrefix(scopeKey, agyModel+"|"+toolsHash, req, true, "")
			needCloak := messagesNeedCloak(req.Messages[:len(req.Messages)-1])
			if reusedUUID, reusedDir, ok := h.sessions.checkoutPrefix(turnCtx, prefixKey, h.cfg.HomeDir, time.Now(), needCloak); ok {
				var rMedia []agyMedia
				var rPDFs []agyPDF
				var rPDFSink *[]agyPDF
				if isGeminiModel {
					rPDFSink = &rPDFs
				}
				lastPart, rerr := extractMsgPartsWithPDF(budgetMedia(req.Messages)[len(req.Messages)-1].Content, &rMedia, rPDFSink, false, false)
				lastText := strings.TrimSpace(cloakAgyUser(lastPart))
				if rerr == nil && (lastText != "" || len(rMedia) > 0 || len(rPDFs) > 0) && len(lastText) <= maxPasteBytes {
					if len(rPDFs) > 0 {
						h.spares.dropConversation(reusedUUID)
					}
					convID = reusedUUID
					preferWorkDir = reusedDir
					resumePrompt = lastText
					resumeMedia = rMedia
					resumePDFs = rPDFs
				} else {
					h.sessions.release(reusedUUID)
				}
			}
		}
	}

	seededConv := false
	if convID != "" && (resumePrompt != "" || len(resumeMedia) > 0 || len(resumePDFs) > 0) && !seededConv {
		// Attempt native resume first (reusing warm spare PTY or prior workDir if available);
		// if agy rejects/exits early before prompt, transparently rebuild from the full transcript.
		if ok := h.runInteractiveTurn(turnCtx, req.Messages, w, req.Model, agyModel, scopeKey, convID, preferWorkDir, resumePrompt, resumeMedia, resumePDFs, req.Stream, parsedTools, toolsHash, parallelTools, true, false, saveSessionKey); ok {
			return
		}
		convID = ""
		preferWorkDir = ""
	}
	if convID == "" && len(prompt) > maxPasteBytes {
		steps, lastChunk, seedMedia, seedPDFs, serr := buildSeedStepsWithMediaAndPDF(req, maxPasteBytes, isGeminiModel)
		if serr == nil && len(steps) > 0 {
			if seededID, werr := WriteSeededConversation(h.cfg.HomeDir, "", steps); werr == nil && seededID != "" {
				convID = seededID
				prompt = lastChunk
				media = seedMedia
				pdfs = seedPDFs
				seededConv = true
			}
		}
		if convID == "" {
			writeErr(w, http.StatusBadRequest, "invalid_request_error", "prompt_too_large", "prompt exceeds agy single-paste 180KB limit")
			return
		}
	}
	h.runInteractiveTurn(turnCtx, req.Messages, w, req.Model, agyModel, scopeKey, convID, preferWorkDir, prompt, media, pdfs, req.Stream, parsedTools, toolsHash, parallelTools, false, seededConv, saveSessionKey)
}

func rejectIncomplete(w http.ResponseWriter) {
	w.Header().Set("X-Apiary-Keep-Parked", "1")
	writeErr(w, 400, "invalid_request_error", "incomplete_tool_results", "Resend the tool call history and all results together.")
}

func (h *WorkerHandler) parkTurn(p *parkedAgyTurn, calls []*agyPendingCall) bool {
	h.parkedMu.Lock()
	if h.closing {
		h.parkedMu.Unlock()
		return false
	}
	if h.parked == nil {
		h.parked = map[string]*parkedAgyTurn{}
	}
	var oldest *parkedAgyTurn
	if h.cfg.MaxParked > 0 && len(h.parked) >= h.cfg.MaxParked {
		for _, cur := range h.parked {
			if oldest == nil || cur.expiresAt.Before(oldest.expiresAt) {
				oldest = cur
			}
		}
		delete(h.parked, oldest.sessionID)
		oldest.reaper.Stop()
	}
	p.pendingOrder = calls
	p.pendingCalls = make(map[string]*agyPendingCall, len(calls))
	for _, c := range calls {
		p.pendingCalls[c.CallID] = c
	}
	ttl := parkWait(calls)
	p.expiresAt = time.Now().Add(ttl)
	h.parked[p.sessionID] = p
	expires := p.expiresAt
	p.reaper = time.AfterFunc(ttl, func() {
		h.parkedMu.Lock()
		expire := h.parked[p.sessionID] == p && p.expiresAt == expires
		if expire {
			delete(h.parked, p.sessionID)
		}
		h.parkedMu.Unlock()
		if expire {
			p.cleanup()
		}
	})
	h.parkedMu.Unlock()
	if oldest != nil {
		oldest.cleanup()
	}
	return true
}

// The gateway reserves one route for the whole batch. Recheck its
// scope, history and ordered declarations here before writing to the PTY.
func (h *WorkerHandler) claimParkedTurn(ctx context.Context, sid, scope, model, toolsHash string, req chatReq, results []agyIncomingToolResult) *parkedAgyTurn {
	if sid == "" || len(results) == 0 {
		return nil
	}
	h.parkedMu.Lock()
	p := h.parked[sid]
	if p == nil || p.spareMeta != nil && scope != p.spareMeta.scopeKey {
		h.parkedMu.Unlock()
		return nil
	}
	ids, cut := p.matches(req, results)
	if ids == nil {
		// Release superseded native state only for a complete, original batch.
		if !completeExchange(req, results) || len(results) != len(p.pendingCalls) {
			h.parkedMu.Unlock()
			return nil
		}
		for _, r := range results {
			if p.pendingCalls[r.CallID] == nil {
				h.parkedMu.Unlock()
				return nil
			}
		}
	}
	p.reaper.Stop()
	delete(h.parked, sid)
	h.parkedMu.Unlock()
	if ids == nil || time.Now().After(p.expiresAt) || p.spareMeta != nil && (p.spareMeta.agyModel != model || p.spareMeta.toolsHash != toolsHash) || !p.deliver(ctx, h.cfg.HomeDir, results, ids) {
		p.cleanup()
		return nil
	}
	p.cutHistory = p.cutHistory || cut
	return p
}

func (h *WorkerHandler) runInteractiveTurn(
	ctx context.Context,
	history []chatMessage,
	w http.ResponseWriter,
	clientModel, agyModel, scopeKey, convID, preferWorkDir, prompt string,
	media []agyMedia,
	pdfs []agyPDF,
	stream bool,
	parsedTools []agyMCPTool,
	toolsHash string,
	parallelTools bool,
	allowResumeFallback bool,
	seededConv bool,
	onCompleted func(convUUID, replyText, workDir string),
) bool {
	readPdf := len(pdfs) > 0
	var release func()
	if allowResumeFallback {
		release = func() { h.sessions.release(convID) }
		defer func() {
			if release != nil {
				release()
			}
		}()
	}
	// Try reusing a warm spare PTY first (conversation-bound spare if convID != "", or
	// pre-warmed fresh spare if convID == ""), matching Magpie agy-tui startTurn/spares.
	// Never reuse or pre-warm spares for PDF-reading turns so scoped read_file stays isolated.
	var term *agyLiveTerminal
	if !readPdf {
		spareLookupScope := ""
		if convID != "" {
			spareLookupScope = scopeKey
		}
		spareKey := agySpareKey(agyModel, toolsHash, convID, spareLookupScope)
		term = h.spares.take(ctx, spareKey)
	}
	if ctx.Err() != nil {
		if term != nil {
			term.cleanup()
		}
		if seededConv {
			forgetAgyConversation(h.cfg.HomeDir, convID)
		}
		if ctx.Err() == context.DeadlineExceeded {
			turnTimeoutError().write(w)
		}
		return true
	}

	if term == nil {
		var err error
		term, err = h.launchAgyTerminal(agyModel, convID, preferWorkDir, parsedTools, readPdf)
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
			if ctx.Err() == context.DeadlineExceeded {
				turnTimeoutError().write(w)
			}
			term.cleanup()
			if seededConv {
				forgetAgyConversation(h.cfg.HomeDir, convID)
			}
			return true
		}
		if term.bootErr != nil {
			bootSE := term.bootScreenErr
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
			if allowResumeFallback && status >= 500 {
				return false
			}
			if bootSE != nil {
				bootSE.write(w)
				return true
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

	if se := term.beforePaste(ctx); se != nil {
		term.cleanup()
		if seededConv {
			forgetAgyConversation(h.cfg.HomeDir, convID)
		}
		if ctx.Err() != context.Canceled {
			se.write(w)
		}
		return true
	}
	if convID != "" {
		known, resumed := waitAgyConversationResumed(
			ctx, h.cfg.HomeDir, term.workDir, convID, term.logsBefore, term.exitedCh,
			agyDuration("AGY_TUI_RESUME_SETTLE_MS", 1500*time.Millisecond),
		)
		if ctx.Err() != nil {
			term.cleanup()
			if seededConv {
				forgetAgyConversation(h.cfg.HomeDir, convID)
			}
			return true
		}
		if known && !resumed {
			term.cleanup()
			if seededConv {
				forgetAgyConversation(h.cfg.HomeDir, convID)
				writeErr(w, http.StatusBadGateway, "api_error", "agy_conversation_not_found", "agy ignored the seeded conversation; retry shortly")
				return true
			}
			if allowResumeFallback {
				return false
			}
			writeErr(w, http.StatusBadGateway, "api_error", "agy_conversation_not_found", "agy could not resume the requested conversation")
			return true
		}
	}
	if se, settling := h.checkModelSwap(term, agyModel, convID == ""); se != nil {
		if settling {
			// agy retries resolving --model once loadCodeAssist returns (0.7-3.8s, agy-tui 0.1.111).
			settleDeadline := time.Now().Add(agyDuration("AGY_TUI_MODEL_SETTLE_MS", 5*time.Second))
			for settling && time.Now().Before(settleDeadline) {
				timer := time.NewTimer(100 * time.Millisecond)
				stop := false
				select {
				case <-ctx.Done():
					stop = true
				case <-term.exitedCh:
					stop = true
				case <-timer.C:
				}
				timer.Stop()
				if stop {
					break
				}
				se, settling = h.checkModelSwap(term, agyModel, convID == "")
			}
		}
		if se != nil {
			term.cleanup()
			if seededConv {
				forgetAgyConversation(h.cfg.HomeDir, convID)
			}
			if ctx.Err() != context.Canceled {
				se.write(w)
			}
			return true
		}
	}

	// Pre-warm a fresh spare for the next new request only after the model/session check passed.
	if convID == "" && !readPdf {
		go h.prewarmFreshSpare(agyModel, parsedTools, toolsHash)
	}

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
		history:   history,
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
		readPdf:       readPdf,
		onCompleted:   onCompleted,
	}

	if readPdf {
		stagedPrompt, serr := stagePdfs(term.pdfDir, pdfs, prompt)
		if serr != nil {
			turn.cleanup()
			if seededConv {
				forgetAgyConversation(h.cfg.HomeDir, convID)
			}
			writeErr(w, http.StatusBadGateway, "api_error", "agy_pdf_stage_error", serr.Error())
			return true
		}
		prompt = stagedPrompt
	}

	turn.markStart(h.cfg.HomeDir)
	pasted := sanitizePaste(defuseSlashCommands(prompt))
	if !turn.attach(ctx, media) || pasted != "" && (!turn.writeTextPastes(ctx, pasted) || !waitAgy(ctx, 300*time.Millisecond)) || !turn.writeInput(ctx, "\r") {
		turn.cleanup()
		if seededConv {
			forgetAgyConversation(h.cfg.HomeDir, convID)
		}
		if ctx.Err() == context.DeadlineExceeded {
			turnTimeoutError().write(w)
		} else if ctx.Err() == nil {
			if allowResumeFallback {
				return false
			}
			writeErr(w, 502, "api_error", "agy_input_failed", "agy failed while accepting the message or attachments")
		}
		return true
	}
	turn.release = release
	release = nil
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

	progress := turnProgress{at: time.Now(), quiet: time.Now()}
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
			rawScreen := turn.screen()
			se = guardAgyAuthFailure(se, h.cfg.HomeDir, readAgyLogDelta(h.cfg.HomeDir, turn.workDir, turn.term.logsBefore, turn.logOffsets), rawScreen)
		}
		if !stream {
			se.write(w)
			return
		}
		ensureStreamStarted()
		if report := QuotaReport(clientModel, se.ErrCode, se.RetryAfterSeconds); report != nil {
			data, _ := json.Marshal(report)
			_, _ = fmt.Fprintf(w, ": apiary-quota %s\n\n", data)
		}
		detail := map[string]any{"type": se.ErrType, "code": se.ErrCode, "message": se.Message, "status": se.Status}
		if se.accountRefused() {
			detail["noRetry"] = true
		}
		if se.RetryAfterSeconds > 0 {
			detail["resets_in_seconds"] = se.RetryAfterSeconds
		}
		errPayload, _ := json.Marshal(map[string]any{"type": "error", "error": detail})
		_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", errPayload)
		if flusher != nil {
			flusher.Flush()
		}
	}

	ticker := time.NewTicker(livePollPeriod)
	defer ticker.Stop()

	var idleSince time.Time
	var lastApprovalDecline time.Time
	var wasBusy bool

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
		progress.quiet = time.Now()
		progress.pulsed = progress.bytes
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
	checkedFirstOutputSwap := false
	checkLateSwap := func() bool {
		if turn.term == nil || turn.spareMeta == nil {
			return false
		}
		if se, _ := h.checkModelSwap(turn.term, turn.spareMeta.agyModel, false); se != nil {
			if turn.seededConvID != "" {
				forgetAgyConversation(h.cfg.HomeDir, turn.seededConvID)
			}
			writeScreenErr(se)
			return true
		}
		return false
	}
	if len(turn.queued) > 0 {
		next := make(chan *agyPendingCall, 1)
		next <- turn.queued[0]
		turn.queued = turn.queued[1:]
		parkCh = next
	}
	for {
		select {
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded {
				if se := turn.failure(h.cfg.HomeDir, turn.screen(), true); se != nil {
					writeScreenErr(se)
				} else {
					writeScreenErr(turnTimeoutError())
				}
			}
			return
		case <-h.closed:
			return
		case firstCall := <-parkCh:
			if checkLateSwap() {
				return
			}
			calls := turn.collectCalls(ctx, h.cfg.HomeDir, resolveOwnDB, firstCall, h.cfg.MaxParked)
			if len(calls) == 0 {
				if ctx.Err() == context.DeadlineExceeded {
					writeScreenErr(turnTimeoutError())
				}
				return
			}
			// Capture and settle pre-park token usage, then advance stepBase & reset per-turn
			// accumulators so parked usage is neither lost nor double-counted on resume.
			if p := resolveOwnDB(); p != "" {
				if step, _ := turn.currentReply(h.cfg.HomeDir); step != nil {
					if len(step.Text) > len(turn.sentText) && strings.HasPrefix(step.Text, turn.sentText) {
						emitChunk(map[string]any{"role": "assistant", "content": step.Text[len(turn.sentText):]}, nil)
						turn.sentText = step.Text
					}
					if len(step.Thinking) > len(turn.sentThink) && strings.HasPrefix(step.Thinking, turn.sentThink) {
						emitChunk(map[string]any{"role": "assistant", "reasoning_content": step.Thinking[len(turn.sentThink):]}, nil)
						turn.sentThink = step.Thinking
					}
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
			turn.rawText = ""
			if turn.batchKnown {
				turn.stepBase = max(turn.stepBase, turn.batchStep)
			}
			turn.sentThink = ""

			// Rebuild the cache key from the next complete history after wakeup.
			turn.onCompleted = nil

			match := ""
			if turn.spareMeta != nil {
				match = toolMatchKey(turn.spareMeta.scopeKey, turn.history, callsForClient(calls))
			}
			if !h.parkTurn(turn, calls) {
				writeScreenErr(&agyScreenError{Status: 429, ErrType: "rate_limit_error", ErrCode: "max_parked_turns_reached", Message: "account reached maximum parked tool-call sessions"})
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
					_, _ = fmt.Fprintf(w, ": apiary-parked call_id=%s session_id=%s match=%s\n\n", c.CallID, turn.sessionID, match)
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
			if match != "" {
				w.Header().Set("X-Apiary-Tool-Match", match)
			}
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
			if se := turn.failure(h.cfg.HomeDir, turn.screen(), true); se != nil {
				writeScreenErr(se)
				return
			}
			// Final read in case agy flushed right before exit.
			stepDone := false
			if p := resolveOwnDB(); p != "" && turn.baseKnown {
				if step, _ := turn.currentReply(h.cfg.HomeDir); step != nil {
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
			if !stepDone || turn.sentText == "" {
				exitedAbnormal = true
			}
			goto done
		case <-ticker.C:
			rawScreen := turn.screen()
			resolveOwnDB()
			if answer := turn.transcriptAnswer(h.cfg.HomeDir, rawScreen, &progress); answer != "" {
				turn.rawText = answer
				goto done
			}
			if se := turn.failure(h.cfg.HomeDir, rawScreen, false); se != nil {
				writeScreenErr(se)
				return
			}
			if stream && time.Since(progress.quiet) >= h.cfg.Keepalive {
				if progress.bytes > progress.pulsed {
					emitChunk(map[string]any{}, nil)
				} else {
					ensureStreamStarted()
					_, _ = io.WriteString(w, ": working\n\n")
					if flusher != nil {
						flusher.Flush()
					}
				}
				progress.pulsed = progress.bytes
				progress.quiet = time.Now()
			}
			drawnAt, _ := turn.term.drawState()
			if se := progress.timeout(h.cfg, time.Now(), drawnAt); se != nil {
				if refusal := turn.failure(h.cfg.HomeDir, rawScreen, true); refusal != nil {
					se = refusal
				}
				writeScreenErr(se)
				return
			}
			// Fast-abort turns stuck in an upstream retry countdown before first output,
			// so the gateway can fail over cleanly instead of hanging until idle/turn timeout (agy-tui 0.1.109).
			if turn.sentText == "" && turn.sentThink == "" && progress.text+progress.thought == 0 {
				if retryDur := agyRetryTimeout(); retryDur > 0 && turn.term.checkRetryTimeout(time.Now(), retryDur) {
					stepLog := readAgyLogDelta(h.cfg.HomeDir, turn.workDir, turn.term.logsBefore, turn.logOffsets)
					secs := max(1, int(math.Round(retryDur.Seconds())))
					writeScreenErr(detectAgyRetryAbortFailure(rawScreen, stepLog, secs))
					return
				}
			}
			{
				if detectAgyPromptKind(rawScreen) == "approval" && time.Since(lastApprovalDecline) > time.Second {
					// Auto-decline agy's own built-in tool approval prompt (never accept).
					lastApprovalDecline = time.Now()
					turn.term.clearRetrying()
					_, _ = turn.ptmx.Write([]byte("\x1b"))
				}
				if detectAgyPromptKind(rawScreen) == "question" {
					// agy triggered its built-in ask_question prompt; return the question text
					// cleanly as the assistant reply instead of hanging until timeout.
					// Never pool or cache a terminal stuck on an interactive question modal.
					if qText := strings.TrimSpace(summarizePTYOutput(rawScreen)); qText != "" {
						turn.onCompleted = nil
						turn.rawText = qText
						emitChunk(map[string]any{"role": "assistant", "content": qText}, nil)
						turn.sentText = qText
						goto done
					}
				}
				cleanScreen := stripAgyANSI(rawScreen)
				lastBusy := strings.LastIndex(cleanScreen, busyMarker)
				lastReady := strings.LastIndex(cleanScreen, readyMarker)
				wasBusy = wasBusy || lastBusy >= 0
				if wasBusy && lastReady > lastBusy && turn.sentText == "" && turn.sentThink == "" && turn.eligibility.since.IsZero() {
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
			step, err := turn.currentReply(h.cfg.HomeDir)
			if err != nil || step == nil {
				continue
			}
			if progress.observe(step, time.Now()) && turn.term != nil {
				turn.term.clearRetrying()
			}
			if step.InputTokens > 0 || step.OutputTokens > 0 || step.CacheReadTokens > 0 || step.CacheCreationTokens > 0 {
				turn.inTok, turn.outTok, turn.ccTok, turn.crTok = step.InputTokens, step.OutputTokens, step.CacheCreationTokens, step.CacheReadTokens
			}
			if len(step.Thinking) > len(turn.sentThink) {
				if !checkedFirstOutputSwap && turn.sentText == "" && turn.sentThink == "" {
					checkedFirstOutputSwap = true
					if checkLateSwap() {
						return
					}
				}
				emitChunk(map[string]any{"role": "assistant", "reasoning_content": step.Thinking[len(turn.sentThink):]}, nil)
				turn.sentThink = step.Thinking
			}
			if len(step.Text) > len(turn.rawText) {
				turn.rawText = step.Text
				safeEnd := len(step.Text)
				if len(turn.offeredTools) > 0 {
					safeEnd = heldAgyTextCallIndex(step.Text)
				}
				if safeEnd > len(turn.sentText) {
					if !checkedFirstOutputSwap && turn.sentText == "" && turn.sentThink == "" {
						checkedFirstOutputSwap = true
						if checkLateSwap() {
							return
						}
					}
					emitChunk(map[string]any{"role": "assistant", "content": step.Text[len(turn.sentText):safeEnd]}, nil)
					turn.sentText = step.Text[:safeEnd]
				}
			}
			if step.Done && len(step.Text) > 0 {
				// A planner step may end at an MCP dispatch or a built-in PDF read_file call.
				// Wait for the actual callback or subsequent planner step rather than returning narration early.
				if len(turn.offeredTools) > 0 || turn.readPdf {
					row := lastPlanner(h.cfg.HomeDir, p, turn.transcriptOffset, false)
					if row != nil && len(row.Calls) > 0 && (row.Index == nil || *row.Index >= step.StepIndex) {
						continue
					}
					if row == nil && time.Since(progress.at) < 700*time.Millisecond {
						continue
					}
				}
				goto done
			}
		}
	}

done:
	if exitedAbnormal {
		if turn.seededConvID != "" {
			forgetAgyConversation(h.cfg.HomeDir, turn.seededConvID)
		}
		if se := turn.failure(h.cfg.HomeDir, turn.screen(), true); se != nil {
			writeScreenErr(se)
			return
		}
		writeScreenErr(&agyScreenError{Status: 502, ErrType: "api_error", ErrCode: "agy_exited_empty", Message: "agy process ended before completing its reply"})
		return
	}
	if checkLateSwap() {
		return
	}

	fullText := turn.rawText
	if fullText == "" {
		fullText = turn.sentText
	}
	if prefix, textCalls, isTextCalls := parseAgyTextCalls(fullText, turn.offeredTools, turn.parallelTools); isTextCalls {
		for i := range textCalls {
			tc := &textCalls[i]
			tc.Arguments = turn.mcpSrv.restoreArgs(tc.Name, tc.Arguments, nil)
		}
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

	if ctx.Err() == context.Canceled {
		return
	}
	if turn.onCompleted != nil && turn.dbPath != "" && strings.TrimSpace(turn.sentText) != "" {
		if convUUID := agyConversationUUIDFromDB(turn.dbPath); convUUID != "" {

			// Retain the live agy terminal in the spares pool only once the TUI has returned to its idle prompt
			// so the next turn skips cold-start latency without pasting into a busy turn or modal.
			if turn.term != nil && turn.term.alive.Load() && turn.spareMeta != nil && !turn.readPdf && !agySparesDisabled() {
				screenReady := func(raw string) bool {
					clean := stripAgyANSI(raw)
					lastBusy := strings.LastIndex(clean, busyMarker)
					lastReady := strings.LastIndex(clean, readyMarker)
					return lastReady >= 0 && lastReady > lastBusy && detectAgyPromptKind(raw) == ""
				}
				if turn.waitScreen(ctx, 2*time.Second, screenReady) {
					turn.term.convID = convUUID
					turn.term.dbPath = turn.dbPath
					sKey := agySpareKey(turn.spareMeta.agyModel, turn.spareMeta.toolsHash, convUUID, turn.spareMeta.scopeKey)
					if h.spares.put(sKey, turn.term) {
						keptParked = true
					}
				}
			}
			if !keptParked && turn.term != nil {
				turn.term.cleanup()
			}
			turn.onCompleted(convUUID, turn.sentText, turn.workDir)
			turn.releaseLease()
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
	s = strings.ReplaceAll(s, "\r\n", "\n")
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r == '\r':
			b.WriteByte('\n')
		case r == '\n', r == '\t':
			b.WriteRune(r)
		case r < 0x20, r == 0x7f, r >= 0x80 && r <= 0x9f:
			// Strip C0, DEL, and C1 (including 0x9b CSI) control runes so untrusted text
			// can never escape bracketed paste or inject keystrokes into the agy PTY.
		default:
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
	p, m, _, err := buildTranscriptPromptWithMediaAndPDF(req, false)
	return p, m, err
}

func buildTranscriptPromptWithMediaAndPDF(req chatReq, allowPDF bool) (string, []agyMedia, []agyPDF, error) {
	var media []agyMedia
	var pdfs []agyPDF
	var pdfSink *[]agyPDF
	if allowPDF {
		pdfSink = &pdfs
	}
	req.Messages = budgetMedia(req.Messages)
	if len(req.Messages) == 1 && strings.EqualFold(req.Messages[0].Role, "user") {
		txt, err := extractMsgPartsWithPDF(req.Messages[0].Content, &media, pdfSink, false, false)
		return cloakAgyUser(txt), media, pdfs, err
	}
	replayed := replayToolHistory(req.Messages)
	lastAsst := lastAssistantIndex(replayed)
	var sysParts []string
	type renderedTurn struct {
		role string
		text string
	}
	var turns []renderedTurn
	for idx, m := range replayed {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		isSys := role == "system" || role == "developer"
		dropOlderPDF := idx <= lastAsst
		rawTxt, err := extractMsgPartsWithPDF(m.Content, &media, pdfSink, dropOlderPDF, isSys)
		if err != nil {
			return "", nil, nil, err
		}
		txt := strings.TrimSpace(rawTxt)
		if txt == "" {
			continue
		}
		if isSys {
			sysParts = append(sysParts, cloakAgyOutgoing(txt))
		} else if role == "assistant" {
			turns = append(turns, renderedTurn{role: "assistant", text: cloakAgyUser(txt)})
		} else {
			turns = append(turns, renderedTurn{role: "user", text: cloakAgyUser(txt)})
		}
	}
	// Match Magpie turnOf formatting: plain system instructions (no "[System]" wrapper)
	// and "User: " / "Assistant: " turns (bare text when there is only a single user turn).
	var parts []string
	if len(sysParts) > 0 {
		parts = append(parts, strings.Join(sysParts, "\n\n"))
	}
	bare := len(turns) == 1 && turns[0].role == "user"
	for _, t := range turns {
		if bare {
			parts = append(parts, t.text)
		} else if t.role == "assistant" {
			parts = append(parts, "Assistant: "+t.text)
		} else {
			parts = append(parts, "User: "+t.text)
		}
	}
	return strings.Join(parts, "\n\n"), media, pdfs, nil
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
