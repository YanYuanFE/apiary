package store

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func TestAgySeparateQuotaWindows(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id, err := identity.Generate(1, "America/Los_Angeles", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	err = s.CreateHiveAccount(ctx, HiveAccount{ID: "agy", Provider: provider.ProviderAgy, Label: "mock", Status: hive.StatusReady}, id, "admin")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	short, long := now.Add(time.Hour).Format(time.RFC3339), now.Add(140*time.Hour).Format(time.RFC3339)
	rep := &provider.UsageReport{UsageScope: "full", Quota5hUsedPct: 80, Quota7dUsedPct: 10, Reset5hAt: short, Reset7dAt: long, Windows: []provider.UsageWindow{{Pool: "Gemini", Key: "5h", Utilization: 80, ResetsAt: short}, {Pool: "Gemini", Key: "7d", Utilization: 10, ResetsAt: long}}}
	if err := s.MergeHiveQuotaReport(ctx, "agy", provider.ProviderAgy, rep); err != nil {
		t.Fatal(err)
	}
	a, err := s.GetHiveAccount(ctx, "agy")
	if err != nil {
		t.Fatal(err)
	}
	if a.Quota5hUsedPct != 80 || a.Quota7dUsedPct != 10 || a.Reset5hAt != short || a.Reset7dAt != long {
		t.Fatal(a)
	}
	rep.Windows = append(rep.Windows, provider.UsageWindow{Pool: "Claude & GPT", Key: "5h", Utilization: 100, ResetsAt: short})
	limits := map[string]string{}
	mergeAgyWindows(limits, rep, now)
	if limits["quota:Claude & GPT"] != short || limits["quota:Gemini"] != "" {
		t.Fatal(limits)
	}
	mergeAgyWindows(limits, &provider.UsageReport{UsageScope: "partial", Windows: []provider.UsageWindow{{Pool: "Gemini", Key: "7d", Utilization: 40, ResetsAt: long}}}, now)
	var pools map[string]provider.PoolQuota
	if json.Unmarshal([]byte(limits[provider.PoolQuotaMetadata]), &pools) != nil || pools["Gemini"].Used5h != 80 || pools["Gemini"].Used7d != 40 || pools["Claude & GPT"].Used5h != 100 {
		t.Fatal(limits)
	}
}

func TestArgonExhaustionFollowsAccountBuckets(t *testing.T) {
	for _, dedicated := range []bool{false, true} {
		limits := map[string]string{provider.PoolQuotaMetadata: `{"Gemini":{}}`}
		pool := "Gemini"
		if dedicated {
			pool = "Gemini 4 Argon"
			limits[provider.PoolQuotaMetadata] = `{"Gemini":{},"Gemini 4 Argon":{}}`
		}
		mergeAgyWindows(limits, &provider.UsageReport{UsageScope: "partial", Windows: []provider.UsageWindow{{Pool: "Gemini 4 Argon", Utilization: 100}}}, time.Now())
		if limits["quota:"+pool] == "" || dedicated && limits["quota:Gemini"] != "" {
			t.Fatal(limits)
		}
	}
}

func TestAgyRestrictionHoldSurvivesQuotaMergeAndBlocksProbes(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id, err := identity.Generate(1, "America/Los_Angeles", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateHiveAccount(ctx, HiveAccount{ID: "agy-tos", Provider: provider.ProviderAgy, Label: "tos", Status: hive.StatusReady}, id, "admin"); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordFamilyCooldown(ctx, "agy-tos", "hold:restricted", 2*time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAccountAlert(ctx, "agy-tos", "agy_account_disabled", "This service has been disabled for violation of Terms of Service"); err != nil {
		t.Fatal(err)
	}

	// Passive usage poll returning 200 OK with low quota must NOT erase hold:restricted.
	now := time.Now().UTC()
	rep := &provider.UsageReport{
		UsageScope:    "full",
		Quota5hUsedPct: 0,
		Quota7dUsedPct: 7,
		Windows: []provider.UsageWindow{
			{Pool: "Gemini", Key: "7d", Utilization: 7, ResetsAt: now.Add(24 * time.Hour).Format(time.RFC3339)},
		},
	}
	if err := s.MergeHiveQuotaReport(ctx, "agy-tos", provider.ProviderAgy, rep); err != nil {
		t.Fatal(err)
	}
	acc, err := s.GetHiveAccount(ctx, "agy-tos")
	if err != nil {
		t.Fatal(err)
	}
	seat := acc.RoutingSeat()
	if !seat.RestrictedUntil.After(now.Add(time.Hour)) {
		t.Fatalf("expected hold:restricted to survive MergeHiveQuotaReport, got RestrictedUntil=%v (raw=%s)", seat.RestrictedUntil, acc.FamilyLimitsJSON)
	}
	req := scheduler.RequestContext{Provider: provider.ProviderAgy, Model: "gemini-4-neon", Now: now}
	if seat.Eligible(req) {
		t.Fatal("restricted seat must not be eligible")
	}
	if _, probeable := seat.CooldownProbeEligible(req); probeable {
		t.Fatal("restricted seat must not be speculatively probed")
	}

	// Manual ClearAccountCooldown lifts the restriction hold.
	if err := s.ClearAccountCooldown(ctx, "agy-tos"); err != nil {
		t.Fatal(err)
	}
	acc, err = s.GetHiveAccount(ctx, "agy-tos")
	if err != nil {
		t.Fatal(err)
	}
	if !acc.RoutingSeat().Eligible(req) {
		t.Fatalf("expected seat to be eligible after ClearAccountCooldown, raw=%s", acc.FamilyLimitsJSON)
	}
}

func TestAgyUnservedModelCooldownScopedAndPersistent(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, filepath.Join(t.TempDir(), "apiary.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id, err := identity.Generate(1, "America/Los_Angeles", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.CreateHiveAccount(ctx, HiveAccount{ID: "agy-unserved", Provider: provider.ProviderAgy, Label: "unserved", Status: hive.StatusReady, MaxActiveConcurrency: 2}, id, "admin"); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordFamilyCooldown(ctx, "agy-unserved", "unserved:gemini-4-neon", 24*time.Hour); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	rep := &provider.UsageReport{
		UsageScope: "full",
		Windows: []provider.UsageWindow{
			{Pool: "Gemini", Key: "7d", Utilization: 5, ResetsAt: now.Add(24 * time.Hour).Format(time.RFC3339)},
		},
	}
	if err := s.MergeHiveQuotaReport(ctx, "agy-unserved", provider.ProviderAgy, rep); err != nil {
		t.Fatal(err)
	}
	acc, err := s.GetHiveAccount(ctx, "agy-unserved")
	if err != nil {
		t.Fatal(err)
	}
	seat := acc.RoutingSeat()
	neonReq := scheduler.RequestContext{Provider: provider.ProviderAgy, Model: "agy/gemini-4-neon", Now: now}
	carbonReq := scheduler.RequestContext{Provider: provider.ProviderAgy, Model: "gemini-4-carbon", Now: now}
	if seat.Eligible(neonReq) {
		t.Fatalf("unserved model must be ineligible on this seat, raw=%s", acc.FamilyLimitsJSON)
	}
	if !seat.Eligible(carbonReq) {
		t.Fatalf("sibling model in same pool must stay eligible, raw=%s", acc.FamilyLimitsJSON)
	}
	if err := s.ClearAccountCooldown(ctx, "agy-unserved"); err != nil {
		t.Fatal(err)
	}
	acc, err = s.GetHiveAccount(ctx, "agy-unserved")
	if err != nil {
		t.Fatal(err)
	}
	if !acc.RoutingSeat().Eligible(neonReq) {
		t.Fatalf("expected unserved model eligible after ClearAccountCooldown, raw=%s", acc.FamilyLimitsJSON)
	}
}
