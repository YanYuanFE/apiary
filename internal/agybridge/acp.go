package agybridge

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/apiary-dev/apiary/internal/provider"
)

var agyTierPlans = map[string]string{
	"g1-ultra-tier":      "Google AI Ultra",
	"g1-ultra-lite-tier": "Google AI Ultra",
	"g1-pro-tier":        "Google AI Pro",
}

func agyTierNameOf(name string) string {
	collapsed := strings.Join(strings.Fields(strings.TrimSpace(name)), " ")
	runes := []rune(collapsed)
	if len(runes) > 80 {
		return string(runes[:80])
	}
	return collapsed
}

// agyTierPlan mirrors Magpie agy-tui 0.1.82 tierPlan(tier, name).
func agyTierPlan(tier, name string) string {
	tier = strings.TrimSpace(tier)
	if tier == "" {
		return ""
	}
	given := agyTierNameOf(name)
	if plan, ok := agyTierPlans[tier]; ok {
		if given != "" && strings.HasPrefix(given, plan) {
			rest := given[len(plan):]
			if rest == "" {
				return plan
			}
			r, _ := utf8.DecodeRuneInString(rest)
			if !unicode.IsLetter(r) && !unicode.IsNumber(r) {
				return given
			}
		}
		return plan
	}
	return given
}

func servedIneligibleNote(plan string) string {
	if strings.TrimSpace(plan) == "" {
		return ""
	}
	return "agy acp reports an active tier (" + plan + ") for this account, but agy usage still reports it as ineligible for Antigravity."
}

type agyModelsDiskCache struct {
	FetchedAt time.Time              `json:"fetched_at,omitempty"`
	Tier      string                 `json:"tier,omitempty"`
	TierName  string                 `json:"tier_name,omitempty"`
	Models    []provider.ModelOption `json:"models,omitempty"`
	RawModels []provider.ModelOption `json:"raw_models,omitempty"`
}

func agyModelsCachePath(home string) string {
	if strings.TrimSpace(home) == "" {
		return ""
	}
	return filepath.Join(home, ".apiary-agy-models.json")
}

// readAgyModelsCacheFile reads the per-account disk cache. missing is true only when
// the cache file does not exist (ENOENT), matching agy-tui 0.1.100 readModelList.
func readAgyModelsCacheFile(home string) (cache agyModelsDiskCache, ok bool, missing bool) {
	path := agyModelsCachePath(home)
	if path == "" {
		return agyModelsDiskCache{}, false, true
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return agyModelsDiskCache{}, false, os.IsNotExist(err)
	}
	var c agyModelsDiskCache
	if json.Unmarshal(b, &c) != nil {
		return agyModelsDiskCache{}, false, false
	}
	return c, true, false
}

func readAgyModelsCache(home string) agyModelsDiskCache {
	c, _, _ := readAgyModelsCacheFile(home)
	return c
}

func writeAgyModelsCache(home string, c agyModelsDiskCache) bool {
	path := agyModelsCachePath(home)
	if path == "" {
		return false
	}
	b, err := json.Marshal(c)
	if err != nil {
		return false
	}
	return writePrivateFile(path, b) == nil
}

type acpOption struct {
	ID, Category, Value, Name, ModelID string
	Options                            []acpOption
}

type acpSession struct {
	Meta struct {
		Antigravity struct {
			Tier struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"tier"`
		} `json:"antigravity"`
	} `json:"_meta"`
	ConfigOptions []acpOption
	Models        struct{ AvailableModels []acpOption }
	SessionID     string
}

func (session acpSession) offered() (out []provider.ModelOption) {
	if strings.TrimSpace(session.Meta.Antigravity.Tier.ID) == "" {
		return nil
	}
	seen := map[string]bool{}
	add := func(id, name string) {
		if !agyModelIDRe.MatchString(id) || seen[id] {
			return
		}
		seen[id] = true
		out = append(out, provider.ModelOption{ID: id, Name: firstNonEmpty(name, id), Family: provider.ModelPool(provider.ProviderAgy, id), Provider: provider.ProviderAgy})
	}
	var visit func([]acpOption)
	visit = func(items []acpOption) {
		for _, it := range items {
			if it.Value != "" {
				add(it.Value, it.Name)
			} else {
				visit(it.Options)
			}
		}
	}
	for _, opt := range session.ConfigOptions {
		if opt.Category == "model" || opt.ID == "model" {
			visit(opt.Options)
		}
	}
	for _, m := range session.Models.AvailableModels {
		add(firstNonEmpty(m.ModelID, m.ID), m.Name)
	}
	return out
}

// Some paid accounts also have an ineligible free tier. Only an ACP
// session with a serving tier and actual model choices can override that refusal.
func acpModels(ctx context.Context, bin string, env []string) []provider.ModelOption {
	models, _, _ := probeAcpSession(ctx, bin, env, 15*time.Second)
	return models
}

// probeAcpSession launches a short-lived `agy acp` session to extract both offered models
// and _meta.antigravity.tier ({id, name}), matching Magpie agy-tui 0.1.82 probeAcpSession.
func probeAcpSession(ctx context.Context, bin string, env []string, timeout time.Duration) ([]provider.ModelOption, string, string) {
	return probeAcpSessionWithIdentity(ctx, bin, "", DeviceIdentity{}, env, timeout)
}

func probeAcpSessionWithIdentity(ctx context.Context, bin, baseHomeDir string, id DeviceIdentity, env []string, timeout time.Duration) ([]provider.ModelOption, string, string) {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	dir, err := os.MkdirTemp("", "ws-m-*")
	if err != nil {
		return nil, "", ""
	}
	defer os.RemoveAll(dir)
	cmd := agyCommand(ctx, bin, baseHomeDir, id, "acp", "--disable-telemetry")
	cmd.Dir = dir
	cmd.Env = env
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, "", ""
	}
	defer stdin.Close()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, "", ""
	}
	if cmd.Start() != nil {
		return nil, "", ""
	}
	defer func() { cancel(); _ = cmd.Wait() }()
	// Close the pipe on timeout even if a helper inherited the write end.
	stop := context.AfterFunc(ctx, func() { _ = stdout.Close() })
	defer stop()
	enc := json.NewEncoder(stdin)
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(nil, 4<<20)
	rpc := func(id int, method string, params, result any) bool {
		if enc.Encode(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}) != nil {
			return false
		}
		for scanner.Scan() {
			var reply struct {
				ID     int
				Result json.RawMessage
				Error  any
			}
			if json.Unmarshal(scanner.Bytes(), &reply) != nil || reply.ID != id {
				continue
			}
			return reply.Error == nil && json.Unmarshal(reply.Result, result) == nil
		}
		return false
	}
	var init struct {
		AgentCapabilities struct {
			Session struct{ Close any } `json:"sessionCapabilities"`
			Legacy  struct{ Close any } `json:"session_capabilities"`
		}
	}
	params := map[string]any{"protocolVersion": 1, "clientInfo": map[string]string{"name": "acp-client", "version": "1.0.0"}, "clientCapabilities": map[string]any{"terminal": false, "fs": map[string]bool{"readTextFile": false, "writeTextFile": false}}}
	if !rpc(1, "initialize", params, &init) {
		return nil, "", ""
	}
	var session acpSession
	if !rpc(2, "session/new", map[string]any{"cwd": dir, "mcpServers": []any{}}, &session) {
		return nil, "", ""
	}
	caps := init.AgentCapabilities
	if session.SessionID != "" && (caps.Session.Close != nil && caps.Session.Close != false || caps.Legacy.Close != nil && caps.Legacy.Close != false) {
		timer := time.AfterFunc(250*time.Millisecond, cancel)
		defer timer.Stop()
		rpc(3, "session/close", map[string]string{"sessionId": session.SessionID}, new(any))
	}
	tier := strings.TrimSpace(session.Meta.Antigravity.Tier.ID)
	tierName := agyTierNameOf(session.Meta.Antigravity.Tier.Name)
	return session.offered(), tier, tierName
}
