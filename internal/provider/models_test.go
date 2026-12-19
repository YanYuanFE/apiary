package provider

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAccountServesModelVariantsAndGatedEntitlement(t *testing.T) {
	// 1. DeniedModels must block effort/speed/window variants like -high, -fast, :thinking, [1m]-thinking.
	for _, variant := range []string{
		"claude-opus-5-5",
		"claude-opus-5-5-high",
		"claude-opus-5-5-fast",
		"claude-opus-5-5:thinking",
		"anthropic/claude-opus-5-5[1m]-thinking",
	} {
		if AccountServesClaudeModel(nil, nil, []string{"claude-opus-5-5"}, nil, variant) {
			t.Fatalf("DeniedModels must reject variant %q", variant)
		}
	}

	// 2. AllowedModels must match effort/date/window variants while keeping claude-opus-5 distinct from claude-opus-5-5.
	allowed := []string{"claude-sonnet-4-5", "claude-haiku-4-5"}
	for _, okModel := range []string{
		"claude-sonnet-4-5",
		"claude-sonnet-4-5-20250929",
		"claude-sonnet-4.5-high",
		"anthropic/claude-sonnet-4-5[1m]:thinking",
		"claude-haiku-4-5-latest",
		"", // default turn model resolves to claude-sonnet-4-5
	} {
		if !AccountServesClaudeModel(allowed, nil, nil, nil, okModel) {
			t.Fatalf("expected allowed=%v to serve %q", allowed, okModel)
		}
	}
	if AccountServesClaudeModel([]string{"claude-opus-5"}, nil, nil, nil, "claude-opus-5-5") {
		t.Fatal("claude-opus-5 rule must not match claude-opus-5-5")
	}

	// 3. Non-Claude models must be rejected on unrestricted Claude accounts.
	if AccountServesClaudeModel(nil, nil, nil, nil, "o3-mini") {
		t.Fatal("unrestricted claude_code account must reject o3-mini")
	}

	// 4. Pool-wide gated models (e.g. claude-mythos-5-1) must ONLY route to accounts offering them in extraModels.
	knownGated := []string{"claude-mythos-5-1"}
	if AccountServesClaudeModel(nil, nil, nil, knownGated, "claude-mythos-5-1") {
		t.Fatal("ordinary unrestricted account without ExtraModels must NOT serve gated claude-mythos-5-1")
	}
	if !AccountServesClaudeModel(nil, []string{"claude-mythos-5-1"}, nil, knownGated, "claude-mythos-5-1-high") {
		t.Fatal("entitled account with ExtraModels must serve claude-mythos-5-1-high")
	}

	// 5. Non-Claude providers (grok/codex/agy/gemini) with empty allowedModels must allow their own models.
	for _, m := range []string{"grok-4.7", "grok-4.6", "gpt-5.4", "gemini-2.5-pro"} {
		if !AccountServesModel(nil, nil, m) {
			t.Fatalf("unrestricted non-Claude account must serve %q", m)
		}
	}
	if AccountServesModel(nil, []string{"grok-4.7"}, "grok-4.7") {
		t.Fatal("denied non-Claude model must be rejected")
	}
	if !AccountServesModel([]string{"grok-4.7"}, nil, "grok-4.7") || AccountServesModel([]string{"grok-4.7"}, nil, "grok-4.6") {
		t.Fatal("explicit allowedModels must restrict non-Claude accounts to matching rules")
	}
}

func TestNormalizeModelListValidation(t *testing.T) {
	for _, bad := range [][]string{
		{""},
		{"   "},
		{"anthropic/"},
		{"*"},
		{"claude-*-5"},
		{"claude-sonnet-5-5,claude-haiku-5-5"},
	} {
		if got, err := NormalizeModelList(bad); err == nil {
			t.Fatalf("expected validation error for %v, got %v", bad, got)
		}
	}

	got, err := NormalizeModelList([]string{"anthropic/Claude-Sonnet-5-5[1m]", "claude-sonnet-*"})
	if err != nil || len(got) != 2 || got[0] != "claude-sonnet-5-5" || got[1] != "claude-sonnet-*" {
		t.Fatalf("unexpected normalized list: %v, err=%v", got, err)
	}
	if !IsLiteralModelID("claude-sonnet-5-5") || IsLiteralModelID("sonnet") || IsLiteralModelID("claude-sonnet-*") {
		t.Fatal("IsLiteralModelID classification mismatch")
	}
}

func TestDiscoverClaudeVolumeDetectsLateCatalogWithoutStateChange(t *testing.T) {
	vol := t.TempDir()
	PurgeVolumeMemo(vol)

	acctUUID := "acct-uuid-123"
	orgUUID := "org-uuid-456"
	sum := sha256.Sum256([]byte(acctUUID))
	catName := orgUUID + "-" + hex.EncodeToString(sum[:])[:12] + "-cc.json"
	catDir := filepath.Join(vol, "cache", "model-catalog")
	if err := os.MkdirAll(catDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Step 1: Only .claude.json exists right after OAuth login (no *-cc.json yet).
	stateJSON := `{
		"oauthAccount": {
			"emailAddress": "pro-user@example.com",
			"organizationUuid": "org-uuid-456",
			"accountUuid": "acct-uuid-123"
		},
		"modelAccessCache": [
			{"apiName": "claude-opus-5-5", "entitled": false},
			{"apiName": "claude-sonnet-5-5", "entitled": true}
		]
	}`
	if err := os.WriteFile(filepath.Join(vol, ".claude.json"), []byte(stateJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	got1 := DiscoverClaudeVolume(vol)
	if got1.Email != "pro-user@example.com" || len(got1.ExtraModels) != 0 {
		t.Fatalf("step 1 unexpected discovery (builtin sonnet must not be marked extra): %+v", got1)
	}
	if len(got1.DeniedModels) != 1 || got1.DeniedModels[0] != "claude-opus-5-5" {
		t.Fatalf("step 1 unexpected denied models: %+v", got1.DeniedModels)
	}

	// Step 2: Claude Code writes *-cc.json WITHOUT touching .claude.json; expire stat TTL and re-discover!
	catJSON := `{
		"version": 2,
		"fetchedAt": 1763000000000,
		"catalog": {
			"surface": "cc",
			"config": {
				"models": [
					{"id": "claude-sonnet-5-5", "name": "Claude Sonnet 5.5"},
					{"id": "claude-mythos-5-1[1m]", "name": "Claude Mythos 5.1"}
				]
			}
		}
	}`
	if err := os.WriteFile(filepath.Join(catDir, catName), []byte(catJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	// Backdate checkedAt to simulate 5s stat window passing without Purging memo!
	volumeMemoMu.Lock()
	entry := volumeMemo[filepath.Clean(vol)]
	entry.checkedAt = time.Now().Add(-10 * time.Second)
	volumeMemo[filepath.Clean(vol)] = entry
	volumeMemoMu.Unlock()

	got2 := DiscoverClaudeVolume(vol)
	if len(got2.ExtraModels) != 1 || got2.ExtraModels[0].ID != "claude-mythos-5-1" {
		t.Fatalf("expected late *-cc.json catalog to be detected without .claude.json change, got %+v", got2.ExtraModels)
	}
}

func TestTokenCatalogUsesNewestMembership(t *testing.T) {
	dir := t.TempDir()
	cat := filepath.Join(dir, "cache", "model-catalog")
	if err := os.MkdirAll(cat, 0700); err != nil {
		t.Fatal(err)
	}
	put := func(name, b string) {
		if err := os.WriteFile(name, []byte(b), 0600); err != nil {
			t.Fatal(err)
		}
		PurgeVolumeMemo(dir)
	}
	put(filepath.Join(dir, ".setup_token"), "sk-ant-oat-test")
	put(filepath.Join(dir, ".claude.json"), "{}")
	put(filepath.Join(cat, "tok-abc-cc.badges.json"), `{"version":2,"fetchedAt":20,"catalog":{"surface":"cc","config":{"models":[{"id":"claude-mythos-5-2"}]}}}`)
	if got := DiscoverClaudeVolume(dir).ExtraModels; len(got) != 1 || got[0].ID != "claude-mythos-5-2" {
		t.Fatal(got)
	}
	put(filepath.Join(cat, "tok-def-cc.json"), `{"version":2,"fetchedAt":10,"catalog":{"surface":"cc","config":{"models":[{"id":"claude-mythos-5-2","name":"Mythos"},{"id":"claude-stale"}]}}}`)
	if got := DiscoverClaudeVolume(dir).ExtraModels; len(got) != 1 || got[0].Name != "Mythos" {
		t.Fatal(got)
	}
	if err := os.Remove(filepath.Join(dir, ".setup_token")); err != nil {
		t.Fatal(err)
	}
	put(filepath.Join(dir, "settings.json"), `{"env":{"CLAUDE_CODE_OAUTH_TOKEN":"sk-ant-oat-test"}}`)
	if got := DiscoverClaudeVolume(dir).ExtraModels; len(got) != 1 || got[0].ID != "claude-mythos-5-2" {
		t.Fatal(got)
	}
	put(filepath.Join(dir, ".credentials.json"), "{}")
	if got := DiscoverClaudeVolume(dir).ExtraModels; len(got) != 0 {
		t.Fatal(got)
	}
}
