package scheduler

import (
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
)

func TestSmartPrioritizesExpiringSoonQuota(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	seats := []Seat{
		{
			AccountID:      "fresh-week",
			Provider:       provider.ProviderClaudeCode,
			Status:         hive.StatusReady,
			MaxActive:      3,
			Quota7dUsedPct: 10,
			Reset7dAt:      now.Add(6 * 24 * time.Hour),
		},
		{
			AccountID:      "expiring-today",
			Provider:       provider.ProviderClaudeCode,
			Status:         hive.StatusReady,
			MaxActive:      3,
			Quota7dUsedPct: 85,
			Reset7dAt:      now.Add(4 * time.Hour),
		},
	}

	picked := Pick(seats, RequestContext{
		Provider: provider.ProviderClaudeCode,
		Model:    "claude-sonnet-4-5",
		Now:      now,
	}, StrategySmart)

	if len(picked) != 2 || picked[0].AccountID != "expiring-today" {
		t.Fatalf("expected expiring-today first, got %+v", picked)
	}
}

func TestModelFamilyCooldownDoesNotBlockOtherFamilies(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	seat := Seat{
		AccountID:       "acc-1",
		Provider:        provider.ProviderClaudeCode,
		Status:          hive.StatusReady,
		MaxActive:       3,
		FamilyCooldowns: map[string]time.Time{"opus": now.Add(2 * time.Hour)},
	}

	if got := Pick([]Seat{seat}, RequestContext{Provider: provider.ProviderClaudeCode, Model: "claude-opus-4-5", Now: now}, StrategySmart); len(got) != 0 {
		t.Fatalf("expected opus to be cooled down, got %+v", got)
	}
	if got := Pick([]Seat{seat}, RequestContext{Provider: provider.ProviderClaudeCode, Model: "claude-sonnet-4-5", Now: now}, StrategySmart); len(got) != 1 {
		t.Fatalf("expected sonnet to remain eligible, got %+v", got)
	}
}

func TestToolWakeupPinsDrainingPod(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	seats := []Seat{
		{AccountID: "pod-a", Provider: provider.ProviderClaudeCode, Status: hive.StatusDraining, MaxActive: 3},
		{AccountID: "pod-b", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 3},
	}

	picked := Pick(seats, RequestContext{
		Provider:     provider.ProviderClaudeCode,
		Model:        "claude-sonnet-4-5",
		StickyPodID:  "pod-a",
		IsToolWakeup: true,
		Now:          now,
	}, StrategySmart)

	if len(picked) == 0 || picked[0].AccountID != "pod-a" {
		t.Fatalf("expected tool wakeup to stay pinned to draining pod-a, got %+v", picked)
	}
}

func TestAllowedModelsRoutesOpusToMaxAccountOnly(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	seats := []Seat{
		{
			AccountID:     "pro-sonnet-only",
			Provider:      provider.ProviderClaudeCode,
			Status:        hive.StatusReady,
			MaxActive:     2,
			AllowedModels: []string{"claude-sonnet-5-5", "claude-haiku-5-5"},
		},
		{
			AccountID: "max-all-models",
			Provider:  provider.ProviderClaudeCode,
			Status:    hive.StatusReady,
			MaxActive: 2,
		},
	}

	opusPicked := Pick(seats, RequestContext{
		Provider: provider.ProviderClaudeCode,
		Model:    "claude-opus-5-5",
		Now:      now,
	}, StrategySmart)
	if len(opusPicked) != 1 || opusPicked[0].AccountID != "max-all-models" {
		t.Fatalf("expected opus to route exclusively to max-all-models, got %+v", opusPicked)
	}

	sonnetPicked := Pick(seats, RequestContext{
		Provider: provider.ProviderClaudeCode,
		Model:    "claude-sonnet-5-5",
		Now:      now,
	}, StrategySmart)
	if len(sonnetPicked) != 2 {
		t.Fatalf("expected both accounts to serve sonnet, got %+v", sonnetPicked)
	}
}

func TestQuotaExhaustionBlocksOnlyUntilReset(t *testing.T) {
	now := time.Now()
	base := Seat{AccountID: "a", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 1}
	req := RequestContext{Provider: provider.ProviderClaudeCode, Model: "claude-sonnet-4-5", Now: now}

	cases := []struct {
		name  string
		mut   func(*Seat)
		allow bool
	}{
		{"5h full, unknown reset", func(s *Seat) { s.Quota5hUsedPct = 100 }, false},
		{"5h full, reset future", func(s *Seat) { s.Quota5hUsedPct = 100; s.Reset5hAt = now.Add(time.Hour) }, false},
		{"5h full, reset passed", func(s *Seat) { s.Quota5hUsedPct = 100; s.Reset5hAt = now.Add(-time.Minute) }, true},
		{"7d full, reset future", func(s *Seat) { s.Quota7dUsedPct = 100; s.Reset7dAt = now.Add(time.Hour) }, false},
		{"7d full, reset passed", func(s *Seat) { s.Quota7dUsedPct = 101; s.Reset7dAt = now.Add(-time.Second) }, true},
		{"extra usage overrides", func(s *Seat) { s.Quota7dUsedPct = 100; s.ExtraUsageEnabled = true }, true},
	}
	for _, c := range cases {
		s := base
		c.mut(&s)
		if got := s.Eligible(req); got != c.allow {
			t.Errorf("%s: Eligible=%v want %v", c.name, got, c.allow)
		}
	}
}

func TestGroupIsolationIsStrictForUnboundKeys(t *testing.T) {
	now := time.Now()
	shared := Seat{AccountID: "s", Provider: provider.ProviderClaudeCode, GroupID: "shared:1", Status: hive.StatusReady, MaxActive: 1}
	plain := Seat{AccountID: "p", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 1}
	unbound := RequestContext{Provider: provider.ProviderClaudeCode, Model: "claude-sonnet-4-5", Now: now}
	bound := unbound
	bound.RequiredGroupID = "shared:1"

	if shared.Eligible(unbound) {
		t.Fatal("unbound key must not use a grouped hive")
	}
	if !plain.Eligible(unbound) {
		t.Fatal("unbound key must use ungrouped hive")
	}
	if !shared.Eligible(bound) || plain.Eligible(bound) {
		t.Fatal("bound key must use only its own group's hives")
	}
}

func TestHasShortCooldownSeatAndDiagnoseUnavailable(t *testing.T) {
	now := time.Now()
	req := RequestContext{
		Provider:        provider.ProviderCodex,
		Model:           "gpt-6-luna",
		RequiredGroupID: "shared:solo",
		Now:             now,
	}

	// 1. Short 5s overload cooldown -> waitable via HasShortCooldownSeat.
	shortCD := Seat{
		AccountID:       "solo-1",
		Provider:        provider.ProviderCodex,
		GroupID:         "shared:solo",
		Status:          hive.StatusReady,
		MaxActive:       5,
		FamilyCooldowns: map[string]time.Time{"gpt": now.Add(5 * time.Second)},
	}
	if rem, ok := HasShortCooldownSeat([]Seat{shortCD}, req, 10*time.Second); !ok || rem <= 0 || rem > 5*time.Second {
		t.Fatalf("expected short cooldown seat to be waitable, got ok=%v rem=%v", ok, rem)
	}
	if reason := DiagnoseUnavailable([]Seat{shortCD}, req); !strings.HasPrefix(reason, "cooling_down") {
		t.Fatalf("DiagnoseUnavailable(shortCD) = %q, want cooling_down*", reason)
	}

	// 2. Long 30s cooldown -> exceeds 10s cap, not short-waitable.
	longCD := shortCD
	longCD.FamilyCooldowns = map[string]time.Time{"gpt": now.Add(30 * time.Second)}
	if _, ok := HasShortCooldownSeat([]Seat{longCD}, req, 10*time.Second); ok {
		t.Fatalf("expected 30s cooldown seat NOT to be short-waitable under 10s cap")
	}

	// 3. Exhausted pool quota -> never short-waitable, diagnosed as quota_exhausted.
	exhausted := Seat{
		AccountID:      "solo-2",
		Provider:       provider.ProviderCodex,
		GroupID:        "shared:solo",
		Status:         hive.StatusReady,
		MaxActive:      5,
		ExhaustedPools: map[string]time.Time{"gpt": now.Add(24 * time.Hour)},
	}
	if _, ok := HasShortCooldownSeat([]Seat{exhausted}, req, 10*time.Second); ok {
		t.Fatalf("expected exhausted pool seat NOT to be short-waitable")
	}
	if reason := DiagnoseUnavailable([]Seat{exhausted}, req); reason != "quota_exhausted" {
		t.Fatalf("DiagnoseUnavailable(exhausted) = %q, want quota_exhausted", reason)
	}
}

func TestSmartOrdersWindowsInWholeHours(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	req := RequestContext{Provider: provider.ProviderCodex, Model: "gpt-5", Now: now}
	weekly := Seat{AccountID: "weekly", Status: hive.StatusReady, Provider: req.Provider, Reset7dAt: now.Add(2 * 24 * time.Hour), Quota7dUsedPct: 94}
	same, short, low, expired := weekly, weekly, weekly, weekly
	same.AccountID, same.Reset7dAt, same.Quota7dUsedPct = "same", weekly.Reset7dAt.Add(time.Minute*25), 1
	short.AccountID, short.Reset7dAt, short.Reset5hAt, short.Quota7dUsedPct = "short", time.Time{}, now.Add(time.Hour), 0
	low.AccountID, low.Reset7dAt, low.Quota5hUsedPct = "low", now.Add(time.Hour), 92
	expired.AccountID, expired.Reset7dAt = "expired", now.Add(-time.Hour)
	got := Pick([]Seat{expired, weekly, same, low, short}, req, StrategySmart)
	for i, id := range []string{"short", "same", "weekly", "expired", "low"} {
		if len(got) <= i || got[i].AccountID != id {
			t.Fatalf("rank %d expected %s: %+v", i, id, got)
		}
	}
}

func TestSmartTiesPreferIdleThenHigherPace(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	req := RequestContext{Provider: provider.ProviderAgy, Model: "gemini-3.8-flash", Now: now}
	a := Seat{AccountID: "a", Provider: req.Provider, Status: hive.StatusReady}
	b := a
	b.AccountID = "b"
	check := func(want string) {
		t.Helper()
		got := Pick([]Seat{a, b}, req, StrategySmart)
		if len(got) != 2 || got[0].AccountID != want {
			t.Fatalf("want %s first, got %+v", want, got)
		}
	}
	check("a")
	a.ActiveConcurrency = 1
	check("b")
	b.Quota7dUsedPct = 80
	check("b")
	b.ActiveConcurrency = 1
	check("a")
	a.Quota7dUsedPct = 95
	check("b")
	a.Reset7dAt = now.Add(-time.Minute)
	check("a") // the expired window's 95% reading no longer applies
	a.Reset7dAt, b.Reset7dAt = now.Add(144*time.Hour), now.Add(146*time.Hour)
	check("a") // different renewal hours retain Magpie's order
	req.StickyPodID = "b"
	check("b")
}

func TestCrossProviderUnknownModelNeedsExplicitSupport(t *testing.T) {
	req := RequestContext{Provider: provider.ProviderCodex, Model: "future-model", RequireCatalog: true}
	s := Seat{AccountID: "a", Provider: req.Provider, Status: hive.StatusReady}
	if s.Eligible(req) {
		t.Fatal("empty allowlist accepted an unknown cross-provider model")
	}
	s.AllowedModels = []string{req.Model}
	if !s.Eligible(req) {
		t.Fatal("explicitly supported model was excluded")
	}
	s.DeniedModels = []string{req.Model}
	if s.Eligible(req) {
		t.Fatal("allowlist overrode a denied model")
	}
}

func TestDrainRotatesOnlyOnExhaustion(t *testing.T) {
	req := RequestContext{Provider: provider.ProviderCodex, Model: "gpt-5", Now: time.Now(), Drain: &DrainState{}}
	a := Seat{AccountID: "a", Provider: req.Provider, Status: hive.StatusReady, MaxActive: 1}
	b := a
	b.AccountID = "b"
	b.Quota5hUsedPct = 88
	check := func(want string) {
		t.Helper()
		got := Pick([]Seat{a, b}, req, StrategyDrain)
		if len(got) == 0 || got[0].AccountID != want {
			t.Fatalf("want %s, got %+v", want, got)
		}
	}
	check("a")
	a.ActiveConcurrency = 1
	check("b")
	a.ActiveConcurrency = 0
	check("a")
	a.CooldownUntil = req.Now.Add(time.Minute)
	check("b")
	req.Now = req.Now.Add(time.Hour)
	check("a")
	a.Quota5hUsedPct = 100
	check("b")
	a.Quota5hUsedPct = 0
	check("b")
	req.Model = "gpt-5-mini"
	check("a")
	req.Model = "gpt-5"
	check("b")
	req.Drain.Exhausted(req, "b")
	check("a")
	if s, err := ParseStrategy(" DrAin "); err != nil || s != StrategyDrain {
		t.Fatal(s, err)
	}
	if _, err := ParseStrategy("typo"); err == nil {
		t.Fatal("accepted unknown routing strategy")
	}
}

func TestAgySmartUsesRequestedPool(t *testing.T) {
	now := time.Now()
	a := Seat{AccountID: "a", Provider: provider.ProviderAgy, Status: hive.StatusReady, PoolQuotas: map[string]provider.PoolQuota{
		"Gemini":       {Used5h: 94, Used7d: 5, Reset5h: now.Add(time.Hour)},
		"Claude & GPT": {Used5h: 1, Used7d: 11},
	}}
	b := Seat{AccountID: "b", Provider: a.Provider, Status: a.Status, PoolQuotas: map[string]provider.PoolQuota{
		"Gemini":       {Used5h: 10, Used7d: 7, Reset5h: now.Add(time.Hour)},
		"Claude & GPT": {Used7d: 100, Reset7d: now.Add(time.Hour)},
	}}
	req := RequestContext{Provider: a.Provider, Now: now, Model: "gemini-3.8-flash"}
	seats := []Seat{a, b}
	if got := Pick(seats, req, StrategySmart); len(got) != 2 || got[0].AccountID != "b" {
		t.Fatal(got)
	}
	req.Model = "claude-sonnet-5-5"
	if got := Pick(seats, req, StrategySmart); len(got) != 1 || got[0].AccountID != "a" {
		t.Fatal(got)
	}
	// Accounts without a separate "Gemini 4 Argon" bucket fall back to the "Gemini" pool (agy-tui 0.1.95).
	exhaustedGemini := Seat{AccountID: "g-empty", Provider: a.Provider, Status: hive.StatusReady, PoolQuotas: map[string]provider.PoolQuota{
		"Gemini": {Used7d: 100, Reset7d: now.Add(time.Hour)},
	}}
	freshGemini := Seat{AccountID: "g-ok", Provider: a.Provider, Status: hive.StatusReady, PoolQuotas: map[string]provider.PoolQuota{
		"Gemini": {Used7d: 20, Reset7d: now.Add(time.Hour)},
	}}
	req.Model = "gemini-4-argon"
	if got := Pick([]Seat{exhaustedGemini, freshGemini}, req, StrategySmart); len(got) != 1 || got[0].AccountID != "g-ok" {
		t.Fatalf("expected Argon to fall back to Gemini pool when no Argon bucket exists, got %+v", got)
	}
}
