package provider

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// ModelOption describes one selectable / routable model for a subscription provider.
type ModelOption struct {
	Efforts       []string     `json:"efforts,omitempty"`
	ContextLength int          `json:"context_length,omitempty"`
	ID            string       `json:"id"`
	Name          string       `json:"name"`
	Family        string       `json:"family,omitempty"`
	Provider      ProviderName `json:"provider,omitempty"`
	Gated         bool         `json:"gated,omitempty"` // true when discovered from an account's .claude.json / catalog rather than universal builtin
}

// ClaudeVolumeModels captures the account identity and model entitlements passively written by
// official Claude Code into <CLAUDE_CONFIG_DIR>/.claude.json and cache/model-catalog/*-cc.json
// (modeled after Magpie's claude_code_models.go & claude_code_catalog.go: Apiary never queries
// Anthropic's model API directly in Claude Code's name).
type ClaudeVolumeModels struct {
	Email        string
	PlanType     string
	ExtraModels  []ModelOption
	DeniedModels []string // canonical model IDs where modelAccessCache explicitly reported entitled=false
}

var claudeBuiltinCatalog = []ModelOption{
	{ID: "claude-fable-5-2", Name: "Claude Fable 5.2", Family: "fable"},
	{ID: "claude-opus-5-5", Name: "Claude Opus 5.5", Family: "opus"},
	{ID: "claude-sonnet-5-5", Name: "Claude Sonnet 5.5", Family: "sonnet"},
	{ID: "claude-haiku-5-5", Name: "Claude Haiku 5.5", Family: "haiku"},
	{ID: "claude-fable-5-1", Name: "Claude Fable 5.1", Family: "fable"},
	{ID: "claude-opus-5", Name: "Claude Opus 5", Family: "opus"},
	{ID: "claude-sonnet-5", Name: "Claude Sonnet 5", Family: "sonnet"},
	{ID: "claude-fable-5", Name: "Claude Fable 5", Family: "fable"},
	{ID: "claude-opus-4-8", Name: "Claude Opus 4.8", Family: "opus"},
	{ID: "claude-opus-4-7", Name: "Claude Opus 4.7", Family: "opus"},
	{ID: "claude-opus-4-6", Name: "Claude Opus 4.6", Family: "opus"},
	{ID: "claude-sonnet-4-6", Name: "Claude Sonnet 4.6", Family: "sonnet"},
	{ID: "claude-opus-4-5", Name: "Claude Opus 4.5", Family: "opus"},
	{ID: "claude-sonnet-4-5", Name: "Claude Sonnet 4.5", Family: "sonnet"},
	{ID: "claude-haiku-4-5", Name: "Claude Haiku 4.5", Family: "haiku"},
}

var grokBuiltinCatalog = []ModelOption{
	{ID: "grok-4.7", Name: "Grok 4.7", Family: "grok"},
	{ID: "grok-4.20", Name: "Grok 4.20", Family: "grok"},
	{ID: "grok-4-fast", Name: "Grok 4 Fast", Family: "grok"},
	{ID: "grok-code-fast-1", Name: "Grok Code Fast 1", Family: "grok"},
	{ID: "grok-3", Name: "Grok 3", Family: "grok"},
	{ID: "grok-3-mini", Name: "Grok 3 Mini", Family: "grok"},
}

var agyBuiltinCatalog = []ModelOption{
	{ID: "agy/claude-opus-5-5", Name: "Claude Opus 5.5 (agy)", Family: "Claude & GPT", Provider: ProviderAgy},
	{ID: "agy/claude-sonnet-5-5", Name: "Claude Sonnet 5.5 (agy)", Family: "Claude & GPT", Provider: ProviderAgy},
	{ID: "agy/claude-opus-4-6", Name: "Claude Opus 4.6 (agy)", Family: "Claude & GPT", Provider: ProviderAgy},
	{ID: "agy/claude-sonnet-4-6", Name: "Claude Sonnet 4.6 (agy)", Family: "Claude & GPT", Provider: ProviderAgy},
	{ID: "gpt-oss-120b", Name: "GPT-OSS 120B (agy)", Family: "Claude & GPT", Provider: ProviderAgy},
	{ID: "gemini-4-neon", Name: "Gemini 4 Neon (agy)", Family: "Gemini", Provider: ProviderAgy},
	{ID: "gemini-4-carbon", Name: "Gemini 4 Carbon (agy)", Family: "Gemini", Provider: ProviderAgy},
	{ID: "gemini-4-hydrogen", Name: "Gemini 4 Hydrogen (agy)", Family: "Gemini", Provider: ProviderAgy},
	{ID: "gemini-4-argon", Name: "Gemini 4 Argon (agy)", Family: "Gemini 4 Argon", Provider: ProviderAgy},
	{ID: "agy/gemini-3.8-flash", Name: "Gemini 3.8 Flash (agy)", Family: "Gemini", Provider: ProviderAgy},
}

var geminiBuiltinCatalog = []ModelOption{
	{ID: "gemini-3.1-pro-preview", Name: "Gemini 3.1 Pro Preview"},
	{ID: "gemini-3.8-flash", Name: "Gemini 3.8 Flash"},
	{ID: "gemini-2.5-pro", Name: "Gemini 2.5 Pro"},
	{ID: "gemini-2.5-flash", Name: "Gemini 2.5 Flash"},
}

// BuiltinModels returns a copy of the built-in model catalog for prov.
func BuiltinModels(prov ProviderName) []ModelOption {
	switch prov {
	case ProviderCodex:
		// Codex models are discovered live from upstream /backend-api/codex/models;
		// do not expose a stale hardcoded fallback catalog.
		return nil
	case ProviderGrok:
		return slices.Clone(grokBuiltinCatalog)
	case ProviderAgy:
		models := slices.Clone(agyBuiltinCatalog)
		for i := range models {
			models[i].ContextLength = AgyContextLength(models[i].ID)
		}
		return models
	case ProviderGemini:
		return slices.Clone(geminiBuiltinCatalog)
	default:
		return slices.Clone(claudeBuiltinCatalog)
	}
}

// InferProvider resolves the target provider and stripped model ID from an incoming model string.
// Explicit prefixes ("codex/", "grok/", "agy/", "agy-tui/", "claude/", "claude_code/", "gemini/")
// take precedence over heuristic matching.
func InferProvider(raw string) (ProviderName, string) {
	prov, model, _ := InferProviderExplicit(raw)
	return prov, model
}

// InferProviderExplicit resolves the target provider and stripped model ID from an incoming model
// string, also reporting whether the caller specified an explicit provider prefix.
func InferProviderExplicit(raw string) (ProviderName, string, bool) {
	trimmed := strings.TrimSpace(raw)
	low := strings.ToLower(trimmed)
	for _, entry := range []struct {
		prefix string
		prov   ProviderName
	}{
		{"codex/", ProviderCodex},
		{"chatgpt/", ProviderCodex},
		{"openai/", ProviderCodex},
		{"grok/", ProviderGrok},
		{"xai/", ProviderGrok},
		{"agy-tui/", ProviderAgy},
		{"agy/", ProviderAgy},
		{"antigravity/", ProviderAgy},
		{"claude_code/", ProviderClaudeCode},
		{"claude/", ProviderClaudeCode},
		{"anthropic/", ProviderClaudeCode},
		{"gemini/", ProviderGemini},
		{"google/", ProviderGemini},
	} {
		if strings.HasPrefix(low, entry.prefix) {
			return entry.prov, strings.TrimSpace(trimmed[len(entry.prefix):]), true
		}
	}
	switch {
	case strings.HasPrefix(low, "grok-") || low == "grok":
		return ProviderGrok, trimmed, false
	case strings.HasPrefix(low, "gpt-oss") || strings.HasPrefix(low, "gemini-4-"):
		return ProviderAgy, trimmed, false
	case strings.Contains(low, "codex") || strings.HasPrefix(low, "gpt-") || strings.HasPrefix(low, "o3") || strings.HasPrefix(low, "o4"):
		return ProviderCodex, trimmed, false
	case strings.Contains(low, "gemini"):
		return ProviderGemini, trimmed, false
	default:
		return ProviderClaudeCode, trimmed, false
	}
}

// ModelPool returns the quota pool key for a model under prov (used for fine-grained per-pool cooldowns).
// For Claude Code this returns the Claude model family ("opus", "sonnet", ...);
// for Agy TUI this maps to Antigravity's shared pools ("Claude & GPT", "Gemini 4 Argon", "Gemini").
func ModelPool(prov ProviderName, model string) string {
	low := strings.ToLower(strings.TrimSpace(model))
	switch prov {
	case ProviderAgy:
		switch {
		case strings.Contains(low, "argon"):
			return "Gemini 4 Argon"
		case strings.Contains(low, "gemini"):
			return "Gemini"
		case strings.Contains(low, "claude") || strings.Contains(low, "gpt"):
			return "Claude & GPT"
		default:
			return ""
		}
	case ProviderCodex:
		if strings.Contains(low, "codex") {
			return "codex"
		}
		if strings.Contains(low, "mini") {
			return "gpt-mini"
		}
		return "gpt"
	case ProviderGrok:
		// SuperGrok / X Premium+ bills all models from one shared credit pool (/v1/billing?format=credits).
		return "grok"
	default:
		return ModelFamily(model)
	}
}

// IsBuiltinClaudeModel reports whether model matches one of the universal built-in Anthropic Claude models.
func IsBuiltinClaudeModel(model string) bool {
	for _, b := range claudeBuiltinCatalog {
		if MatchModelRule(b.ID, model) {
			return true
		}
	}
	return false
}

// NormalizeModelID trims vendor prefixes ("anthropic/"), colon mode tags (":thinking"),
// and bracket window tags ("[1m]" even before suffixes like "claude-opus-5-5[1m]-thinking"),
// returning a lowercase model identifier suitable for canonical comparison and storage.
func NormalizeModelID(raw string) string {
	v := strings.ToLower(strings.TrimSpace(raw))
	for _, prefix := range []string{"anthropic/", "openai/", "google/", "codex/", "chatgpt/", "grok/", "xai/", "agy/", "agy-tui/", "antigravity/", "claude/", "claude_code/", "gemini/"} {
		if after, ok := strings.CutPrefix(v, prefix); ok {
			v = strings.TrimSpace(after)
			break
		}
	}
	// Strip any [...] window tag (e.g. "claude-mythos-5-1[1m]" or "claude-opus-5-5[1m]-thinking").
	for {
		openIdx := strings.IndexByte(v, '[')
		if openIdx <= 0 {
			break
		}
		closeRel := strings.IndexByte(v[openIdx:], ']')
		if closeRel <= 0 {
			break
		}
		v = strings.TrimSpace(v[:openIdx] + v[openIdx+closeRel+1:])
	}
	// Strip colon effort/reasoning suffix such as ":thinking" or ":high".
	if colonIdx := strings.IndexByte(v, ':'); colonIdx > 0 {
		v = strings.TrimSpace(v[:colonIdx])
	}
	return v
}

// CanonicalClaudeAPIID validates and normalizes a Claude model ID read from .claude.json or model-catalog.
func CanonicalClaudeAPIID(raw string) string {
	v := NormalizeModelID(raw)
	if !strings.HasPrefix(v, "claude-") || strings.ContainsAny(v, " /\t\r\n,*\"'\\") {
		return ""
	}
	return v
}

// IsFamilyShorthand reports whether id is a bare family rule ("opus", "sonnet", "haiku", "fable", "mythos").
func IsFamilyShorthand(id string) bool {
	switch strings.ToLower(strings.TrimSpace(id)) {
	case "opus", "sonnet", "haiku", "fable", "mythos":
		return true
	default:
		return false
	}
}

// IsLiteralModelID reports whether id is a concrete model ID suitable for listing in /v1/models
// (as opposed to a family shorthand like "sonnet" or a prefix glob like "claude-sonnet-*").
func IsLiteralModelID(id string) bool {
	clean := NormalizeModelID(id)
	if clean == "" || IsFamilyShorthand(clean) || strings.Contains(clean, "*") {
		return false
	}
	return true
}

// NormalizeModelList validates, deduplicates, and canonicalizes an account's allowed_models list.
// An empty slice means "all models supported by the account's subscription" (same as Magpie's AccountModels).
func NormalizeModelList(models []string) ([]string, error) {
	if len(models) == 0 {
		return []string{}, nil
	}
	if len(models) > 64 {
		return nil, errors.New("单个账号最多配置 64 个指定模型")
	}
	seen := make(map[string]bool, len(models))
	out := make([]string, 0, len(models))
	for _, raw := range models {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "*" {
			return nil, errors.New("若需接入全部模型，请选择「全部可用模型」（传空数组），不要填写通配符 *")
		}
		id := NormalizeModelID(raw)
		if id == "" {
			return nil, fmt.Errorf("模型标识不能为空: %q", raw)
		}
		if len(id) > 96 || strings.ContainsAny(id, " /\t\r\n,\"'\\") {
			return nil, fmt.Errorf("无效的模型标识: %q", raw)
		}
		if strings.Contains(id, "*") {
			prefix, ok := strings.CutSuffix(id, "*")
			if !ok || len(prefix) < 3 || strings.Contains(prefix, "*") {
				return nil, fmt.Errorf("通配规则仅支持前缀匹配（如 claude-sonnet-*）: %q", raw)
			}
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	return out, nil
}

func isSnapshotOrVariantSuffix(s string) bool {
	switch s {
	case "latest", "thinking", "fast", "low", "medium", "high", "xhigh", "max":
		return true
	}
	// 8-digit release snapshot suffix such as 20250929 or 20251101.
	// Never treat single version digits like "-5" (in claude-opus-5-5 vs claude-opus-5) as a snapshot!
	if len(s) == 8 {
		for i := 0; i < 8; i++ {
			if s[i] < '0' || s[i] > '9' {
				return false
			}
		}
		return true
	}
	return false
}

// BaseModelID strips snapshot dates and effort/speed variant tags (e.g. "-20250929", "-thinking", "-high", "-fast")
// while keeping distinct model versions like "claude-opus-5-5" separate from "claude-opus-5".
func BaseModelID(raw string) string {
	id := strings.ReplaceAll(NormalizeModelID(raw), ".", "-")
	for {
		idx := strings.LastIndexByte(id, '-')
		if idx <= 0 {
			return id
		}
		if isSnapshotOrVariantSuffix(id[idx+1:]) {
			id = id[:idx]
			continue
		}
		return id
	}
}

// MatchModelRule reports whether a configured model rule matches requestedModel.
// Supports exact match, dot-vs-dash spelling ("claude-sonnet-4.6" <-> "claude-sonnet-4-6"),
// date/latest/thinking/effort/fast suffixes, prefix glob ("claude-sonnet-*"), or family shorthand ("sonnet").
func MatchModelRule(rule, requestedModel string) bool {
	r := NormalizeModelID(rule)
	req := NormalizeModelID(requestedModel)
	if r == "" || req == "" {
		return false
	}
	if r == req {
		return true
	}
	if prefix, ok := strings.CutSuffix(r, "*"); ok && prefix != "" {
		return strings.HasPrefix(strings.ReplaceAll(req, ".", "-"), strings.ReplaceAll(prefix, ".", "-"))
	}
	if IsFamilyShorthand(r) {
		return ModelFamily(req) == r
	}
	return BaseModelID(r) == BaseModelID(req)
}

// AccountServesModel reports whether a non-Claude account (codex/grok/agy/gemini) can serve requestedModel.
// An empty allowedModels slice permits all non-denied models for that provider; a non-empty allowedModels slice
// requires matching at least one rule.
func AccountServesModel(allowedModels, deniedModels []string, requestedModel string) bool {
	req := NormalizeModelID(requestedModel)
	if req == "" {
		return true
	}
	for _, denied := range deniedModels {
		if MatchModelRule(denied, req) {
			return false
		}
	}
	if len(allowedModels) == 0 {
		return true
	}
	for _, allow := range allowedModels {
		if MatchModelRule(allow, req) {
			return true
		}
	}
	return false
}

// AccountServesClaudeModel reports whether a Claude Code account can serve requestedModel, modeled after Magpie's
// AccountServes + claudeLists:
//  1. Models explicitly marked entitled=false in .claude.json (deniedModels) are always rejected (including variants like -high/-fast).
//  2. Non-"claude-" models are rejected unless explicitly listed in allowedModels.
//  3. Gated non-builtin models discovered on at least one account in the pool (knownGatedModels, e.g. claude-mythos-5-1)
//     are ONLY served by accounts whose own extraModels offer them (or whose allowedModels explicitly name that model ID).
//  4. When allowedModels is non-empty, requestedModel must match at least one rule in allowedModels.
func AccountServesClaudeModel(allowedModels, extraModels, deniedModels, knownGatedModels []string, requestedModel string) bool {
	req := NormalizeModelID(requestedModel)
	if req == "" {
		req = "claude-sonnet-4-5"
	}
	for _, denied := range deniedModels {
		if MatchModelRule(denied, req) {
			return false
		}
	}

	explicitLiteralAllow := false
	matchedAllow := len(allowedModels) == 0
	for _, allow := range allowedModels {
		if MatchModelRule(allow, req) {
			matchedAllow = true
			if IsLiteralModelID(allow) {
				explicitLiteralAllow = true
			}
		}
	}
	if !matchedAllow {
		return false
	}

	if !strings.HasPrefix(req, "claude-") && !explicitLiteralAllow {
		return false
	}

	// Check Magpie's gated-model entitlement rule: if req is NOT a universal builtin model AND at least one
	// account's Claude Code reported req as an extra/gated model, require this account to offer it (or explicitly pin its literal ID).
	if !IsBuiltinClaudeModel(req) && len(knownGatedModels) > 0 {
		isKnownGated := false
		for _, gm := range knownGatedModels {
			if MatchModelRule(gm, req) {
				isKnownGated = true
				break
			}
		}
		if isKnownGated && !explicitLiteralAllow {
			hasExtra := false
			for _, ex := range extraModels {
				if MatchModelRule(ex, req) {
					hasExtra = true
					break
				}
			}
			if !hasExtra {
				return false
			}
		}
	}
	return true
}

type volumeMemoEntry struct {
	gen          uint64
	checkedAt    time.Time
	modTimeNano  int64
	size         int64
	tokenCatalog bool
	catPath      string
	catModNano   int64
	catSize      int64
	parsed       ClaudeVolumeModels
}

var (
	volumeMemoMu sync.RWMutex
	volumeMemo   = make(map[string]volumeMemoEntry)
	volumeGen    = make(map[string]uint64)
)

const (
	volumeStatTTL    = 5 * time.Second
	maxClaudeStateMB = 32 << 20
)

func cloneVolumeModels(src ClaudeVolumeModels) ClaudeVolumeModels {
	return ClaudeVolumeModels{
		Email:        src.Email,
		ExtraModels:  slices.Clone(src.ExtraModels),
		DeniedModels: slices.Clone(src.DeniedModels),
	}
}

// PurgeVolumeMemo drops cached discovery state for volumeDir and bumps its generation counter
// so any concurrent in-flight disk reader cannot overwrite the invalidated cache with stale data.
func PurgeVolumeMemo(volumeDir string) {
	if strings.TrimSpace(volumeDir) == "" {
		return
	}
	clean := filepath.Clean(volumeDir)
	volumeMemoMu.Lock()
	volumeGen[clean]++
	delete(volumeMemo, clean)
	volumeMemoMu.Unlock()
}

func statOptionalFile(path string) (modNano int64, size int64) {
	if path == "" {
		return 0, 0
	}
	st, err := os.Stat(path)
	if err != nil {
		return 0, 0
	}
	return st.ModTime().UnixNano(), st.Size()
}

// DiscoverClaudeVolume passively reads <volumeDir>/.claude.json (and any matching v2 model-catalog)
// with a 5-second stat throttle and mtime+size memoization on BOTH .claude.json and *-cc.json.
func DiscoverClaudeVolume(volumeDir string) ClaudeVolumeModels {
	if strings.TrimSpace(volumeDir) == "" {
		return ClaudeVolumeModels{}
	}
	cleanDir := filepath.Clean(volumeDir)
	now := time.Now()

	volumeMemoMu.RLock()
	startGen := volumeGen[cleanDir]
	cached, ok := volumeMemo[cleanDir]
	volumeMemoMu.RUnlock()
	if ok && now.Sub(cached.checkedAt) < volumeStatTTL {
		return cloneVolumeModels(cached.parsed)
	}

	commitMemo := func(entry volumeMemoEntry) ClaudeVolumeModels {
		volumeMemoMu.Lock()
		if volumeGen[cleanDir] == startGen {
			entry.gen = startGen
			volumeMemo[cleanDir] = entry
		} else if newer, exists := volumeMemo[cleanDir]; exists {
			volumeMemoMu.Unlock()
			return cloneVolumeModels(newer.parsed)
		}
		volumeMemoMu.Unlock()
		return cloneVolumeModels(entry.parsed)
	}

	tokenCatalog := isTokenVolume(cleanDir)
	statePath := filepath.Join(cleanDir, ".claude.json")
	st, err := os.Stat(statePath)
	if os.IsNotExist(err) && tokenCatalog {
		var out ClaudeVolumeModels
		addTokenModels(cleanDir, func(id, name string) {
			if name == "" {
				name = id
			}
			if !IsBuiltinClaudeModel(id) {
				out.ExtraModels = append(out.ExtraModels, ModelOption{ID: id, Name: name, Family: ModelFamily(id), Gated: true})
			}
		})
		return commitMemo(volumeMemoEntry{checkedAt: now, tokenCatalog: true, parsed: out})
	}
	if err != nil {
		entry := volumeMemoEntry{checkedAt: now}
		if ok && !os.IsNotExist(err) {
			entry = cached
			entry.checkedAt = now
		}
		return commitMemo(entry)
	}

	modNano := st.ModTime().UnixNano()
	sz := st.Size()

	// Fast path: neither .claude.json nor its resolved model-catalog file (if any) changed in mtime or size!
	if ok && !tokenCatalog && !cached.tokenCatalog && cached.modTimeNano == modNano && cached.size == sz {
		curCatMod, curCatSz := statOptionalFile(cached.catPath)
		if curCatMod == cached.catModNano && curCatSz == cached.catSize {
			cached.checkedAt = now
			return commitMemo(cached)
		}
	}

	parsed, catPath, catMod, catSz, perr := parseClaudeVolumeFiles(cleanDir, statePath)
	if perr != nil && ok {
		cached.checkedAt = now
		return commitMemo(cached)
	}

	return commitMemo(volumeMemoEntry{
		checkedAt:    now,
		modTimeNano:  modNano,
		tokenCatalog: tokenCatalog,
		size:         sz,
		catPath:      catPath,
		catModNano:   catMod,
		catSize:      catSz,
		parsed:       parsed,
	})
}

func readBoundedFile(path string, maxBytes int64) ([]byte, os.FileInfo, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, nil, err
	}
	if st.Size() > maxBytes {
		return nil, st, fmt.Errorf("file %s exceeds %d bytes", filepath.Base(path), maxBytes)
	}
	b, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, nil, err
	}
	if int64(len(b)) > maxBytes {
		return nil, st, fmt.Errorf("file %s exceeds %d bytes", filepath.Base(path), maxBytes)
	}
	return b, st, nil
}

func parseClaudeVolumeFiles(volumeDir, statePath string) (ClaudeVolumeModels, string, int64, int64, error) {
	b, _, err := readBoundedFile(statePath, maxClaudeStateMB)
	if err != nil {
		return ClaudeVolumeModels{}, "", 0, 0, err
	}
	var raw struct {
		Options []struct {
			Value    *string `json:"value"`
			Label    string  `json:"label"`
			Disabled bool    `json:"disabled"`
		} `json:"additionalModelOptionsCache"`
		Access []struct {
			APIName  string `json:"apiName"`
			Entitled *bool  `json:"entitled"`
		} `json:"modelAccessCache"`
		Account struct {
			Email           string `json:"emailAddress"`
			Org             string `json:"organizationUuid"`
			Account         string `json:"accountUuid"`
			PlanDisplayName string `json:"planDisplayName"`
		} `json:"oauthAccount"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return ClaudeVolumeModels{}, "", 0, 0, err
	}

	out := ClaudeVolumeModels{
		Email:    strings.TrimSpace(raw.Account.Email),
		PlanType: detectClaudePlanType(volumeDir, raw.Account.PlanDisplayName),
	}
	seenExtra := make(map[string]int)
	deniedSet := make(map[string]bool)

	addExtra := func(id, name string) {
		if id == "" || IsBuiltinClaudeModel(id) {
			return
		}
		if idx, exists := seenExtra[id]; exists {
			if out.ExtraModels[idx].Name == out.ExtraModels[idx].ID && name != "" {
				out.ExtraModels[idx].Name = strings.TrimSpace(name)
			}
			return
		}
		label := strings.TrimSpace(name)
		if label == "" {
			label = id
		}
		seenExtra[id] = len(out.ExtraModels)
		out.ExtraModels = append(out.ExtraModels, ModelOption{
			ID:     id,
			Name:   label,
			Family: ModelFamily(id),
			Gated:  true,
		})
	}

	for _, o := range raw.Options {
		if o.Value == nil || o.Disabled {
			continue
		}
		addExtra(CanonicalClaudeAPIID(*o.Value), o.Label)
	}
	for _, a := range raw.Access {
		id := CanonicalClaudeAPIID(a.APIName)
		if id == "" || a.Entitled == nil {
			continue
		}
		if *a.Entitled {
			delete(deniedSet, id)
			addExtra(id, "")
		} else {
			deniedSet[id] = true
		}
	}

	var catPath string
	var catMod, catSz int64
	org := strings.TrimSpace(raw.Account.Org)
	acct := strings.TrimSpace(raw.Account.Account)
	if isTokenVolume(volumeDir) {
		addTokenModels(volumeDir, func(id, name string) {
			if !deniedSet[id] {
				addExtra(id, name)
			}
		})
	} else if org != "" && acct != "" && filepath.Base(org) == org && org != "." && org != ".." && !strings.ContainsAny(org, `/\`) {
		sum := sha256.Sum256([]byte(acct))
		catName := org + "-" + hex.EncodeToString(sum[:])[:12] + "-cc.json"
		catPath = filepath.Join(volumeDir, "cache", "model-catalog", catName)
		if cb, cst, cerr := readBoundedFile(catPath, maxClaudeStateMB); cerr == nil {
			catMod = cst.ModTime().UnixNano()
			catSz = cst.Size()
			var catRaw struct {
				Version int `json:"version"`
				Catalog *struct {
					Surface string `json:"surface"`
					Config  *struct {
						Models []struct {
							ID   string `json:"id"`
							Name string `json:"name"`
						} `json:"models"`
					} `json:"config"`
				} `json:"catalog"`
			}
			if json.Unmarshal(cb, &catRaw) == nil &&
				catRaw.Version == 2 &&
				catRaw.Catalog != nil &&
				catRaw.Catalog.Surface == "cc" &&
				catRaw.Catalog.Config != nil {
				for _, m := range catRaw.Catalog.Config.Models {
					id := CanonicalClaudeAPIID(m.ID)
					if id != "" && !deniedSet[id] {
						addExtra(id, m.Name)
					}
				}
			}
		}
	}

	if len(deniedSet) > 0 {
		out.DeniedModels = make([]string, 0, len(deniedSet))
		for id := range deniedSet {
			out.DeniedModels = append(out.DeniedModels, id)
		}
		slices.Sort(out.DeniedModels)
		out.ExtraModels = slices.DeleteFunc(out.ExtraModels, func(m ModelOption) bool {
			return slices.ContainsFunc(out.DeniedModels, func(d string) bool {
				return MatchModelRule(d, m.ID)
			})
		})
	}
	return out, catPath, catMod, catSz, nil
}

// detectClaudePlanType reads Claude Code's .credentials.json (subscriptionType / rateLimitTier)
// and .claude.json planDisplayName, normalizing to canonical plan tiers matching Magpie account.go.
func detectClaudePlanType(volumeDir, planDisplayName string) string {
	var subType, rateTier string
	if volumeDir != "" {
		if b, _, err := readBoundedFile(filepath.Join(volumeDir, ".credentials.json"), 1<<20); err == nil {
			var creds struct {
				OAuth struct {
					SubscriptionType string `json:"subscriptionType"`
					RateLimitTier    string `json:"rateLimitTier"`
				} `json:"claudeAiOauth"`
			}
			if json.Unmarshal(b, &creds) == nil {
				subType = strings.TrimSpace(creds.OAuth.SubscriptionType)
				rateTier = strings.TrimSpace(creds.OAuth.RateLimitTier)
			}
		}
	}
	return normalizeClaudePlanType(subType, rateTier, planDisplayName)
}

func normalizeClaudePlanType(subType, rateTier, displayName string) string {
	lowTier := strings.ToLower(strings.TrimSpace(rateTier))
	lowSub := strings.ToLower(strings.TrimSpace(subType))
	lowDisp := strings.ToLower(strings.TrimSpace(displayName))
	switch {
	case strings.Contains(lowTier, "max_20x") || strings.Contains(lowDisp, "20x") || strings.Contains(lowDisp, "ultra"):
		return "ultra"
	case strings.Contains(lowTier, "max_5x") || strings.Contains(lowSub, "max") || strings.Contains(lowDisp, "max"):
		return "max"
	case strings.Contains(lowSub, "enterprise") || strings.Contains(lowDisp, "enterprise"):
		return "enterprise"
	case strings.Contains(lowSub, "team") || strings.Contains(lowDisp, "team"):
		return "team"
	case strings.Contains(lowSub, "pro") || strings.Contains(lowDisp, "pro"):
		return "pro"
	case strings.Contains(lowSub, "free") || strings.Contains(lowDisp, "free"):
		return "free"
	default:
		if lowSub != "" {
			return lowSub
		}
		return ""
	}
}

func agyCompactOverrideActive() bool {
	for _, kv := range os.Environ() {
		if k, v, ok := strings.Cut(kv, "="); ok && strings.EqualFold(k, "AGY_CLI_AUTO_COMPACT_OVERRIDE") {
			return strings.TrimSpace(v) != ""
		}
	}
	return true
}

// AgyContextLength mirrors agy-tui contextOf, including unfolded model IDs.
func AgyContextLength(id string) int {
	id = NormalizeModelID(id)
	for _, suffix := range []string{"-minimal", "-low", "-medium", "-high", "-xhigh", "-max"} {
		if base, ok := strings.CutSuffix(id, suffix); ok {
			id = base
			break
		}
	}
	switch id {
	case "gemini-4-neon":
		// Gemini 4 Neon's server-default auto-compaction is 512K, while its raw
		// window is 1M when AGY_CLI_AUTO_COMPACT_OVERRIDE is active (default 100%,
		// agy-tui 0.1.98). Keep 512K only when explicitly cleared to "".
		if !agyCompactOverrideActive() {
			return 524288
		}
		return 1048576
	case "gpt-oss-120b":
		return 131072
	case "claude-opus-4-6", "claude-sonnet-4-6", "claude-opus-4-6-thinking", "claude-sonnet-4-6-thinking":
		return 250000
	}
	if strings.HasPrefix(id, "claude-") {
		return 1000000
	}
	return 1048576
}

// Restrict token catalogs to dedicated account volumes. Claude also accepts
// the setup token via settings.json when no .setup_token file exists.
func isTokenVolume(dir string) bool {
	if _, err := os.Stat(filepath.Join(dir, ".credentials.json")); !os.IsNotExist(err) {
		return false
	}
	st, err := os.Lstat(filepath.Join(dir, ".setup_token"))
	if err == nil && st.Mode().IsRegular() && st.Size() > 0 {
		return true
	}
	b, _, err := readBoundedFile(filepath.Join(dir, "settings.json"), maxClaudeStateMB)
	var settings struct{ Env map[string]string }
	return err == nil && json.Unmarshal(b, &settings) == nil && strings.HasPrefix(strings.TrimSpace(settings.Env["CLAUDE_CODE_OAUTH_TOKEN"]), "sk-ant-oat")
}

// Setup-token volumes belong to one account. A newer badges file is
// authoritative for membership, but the full catalog supplies display names.
func addTokenModels(dir string, add func(string, string)) {
	type model struct{ ID, Name string }
	type catalog struct {
		Version   int
		FetchedAt float64
		Catalog   struct {
			Surface string
			Config  struct{ Models []model }
		}
	}
	newest := func(pattern string) *catalog {
		var best *catalog
		matches, _ := filepath.Glob(filepath.Join(dir, "cache", "model-catalog", pattern))
		for _, p := range matches {
			st, err := os.Lstat(p)
			if err != nil || !st.Mode().IsRegular() {
				continue
			}
			b, _, err := readBoundedFile(p, maxClaudeStateMB)
			var c catalog
			if err == nil && json.Unmarshal(b, &c) == nil && c.Version == 2 && c.Catalog.Surface == "cc" && c.Catalog.Config.Models != nil && (best == nil || c.FetchedAt > best.FetchedAt) {
				best = &c
			}
		}
		return best
	}
	full, ids := newest("tok-*-cc.json"), newest("tok-*-cc.badges.json")
	names := map[string]string{}
	if full != nil {
		for _, m := range full.Catalog.Config.Models {
			names[CanonicalClaudeAPIID(m.ID)] = m.Name
		}
		if ids == nil || ids.FetchedAt <= full.FetchedAt {
			ids = full
		}
	}
	if ids == nil {
		return
	}
	seen := map[string]bool{}
	for _, m := range ids.Catalog.Config.Models {
		id := CanonicalClaudeAPIID(m.ID)
		if id != "" && !seen[id] {
			add(id, names[id])
			seen[id] = true
		}
	}
}
