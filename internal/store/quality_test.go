package store

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/quality"
)

func TestQualityAccountScopeControlsRecoveryAndPersistence(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "quality.db")
	s, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { s.Close() }()
	for _, id := range []string{"a", "b", "c", "foreign"} {
		ident, err := identity.Generate(1, "UTC", "en_US.UTF-8")
		if err != nil {
			t.Fatal(err)
		}
		acc := HiveAccount{ID: id, Status: hive.StatusReady, Provider: provider.ProviderCodex}
		if id == "foreign" {
			acc.GroupID = "other"
		}
		if err := s.CreateHiveAccount(ctx, acc, ident, "admin"); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC()
	p := quality.Profile{Model: "gpt-5.4", Effort: "high", Mode: "full", Bank: quality.Bank}
	save := func(id string, score float64) quality.Run {
		r := quality.Run{Profile: p, Account: id, Started: now, Finished: now, Score: &score}
		if id == "foreign" {
			r.Group = "other"
		}
		if score < 0 {
			r.Error = "http_503"
			r.Score = nil
		}
		if err := s.SaveQualityRun(ctx, &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	assert := func(want string) {
		t.Helper()
		states, err := s.QualityRouting(ctx)
		if err != nil || states["a"] != want {
			t.Fatalf("want %s: %v err=%v", want, states, err)
		}
		a, err := s.GetHiveAccount(ctx, "a")
		if err != nil || a.Status != hive.StatusReady {
			t.Fatal("changed auth")
		}
	}
	first := save("b", 80)
	if err := s.Calibrate(ctx, "a", first.ID); err == nil {
		t.Fatal("cross-account calibration")
	}
	if err := s.Calibrate(ctx, "b", first.ID); err != nil {
		t.Fatal(err)
	}
	save("foreign", 100)
	now = now.Add(7 * time.Hour)
	save("a", 40)
	save("a", 40)
	assert("suspect") // expired peer
	save("b", 80)
	if _, err := s.UpdateHiveAllowedModels(ctx, "b", []string{"gpt-5.5"}, "admin"); err != nil {
		t.Fatal(err)
	}
	save("a", 40)
	assert("suspect")
	if _, err := s.UpdateHiveAllowedModels(ctx, "b", nil, "admin"); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateHiveQuotaSnapshot(ctx, "b", 100, 0, "", ""); err != nil {
		t.Fatal(err)
	}
	save("a", 40)
	assert("suspect")
	if err := s.UpdateHiveQuotaSnapshot(ctx, "b", 0, 0, "", ""); err != nil {
		t.Fatal(err)
	}
	if err := s.ObserveModel(ctx, "b", quality.Observation{Mismatch: true, At: now}); err != nil {
		t.Fatal(err)
	}
	save("a", 40)
	assert("suspect")
	now = now.Add(time.Minute)
	save("b", 80)
	save("c", 30)
	save("a", 40)
	assert("suspect") // widespread
	save("c", 80)
	save("a", 52)
	assert("suspect") // 65% resets streak
	save("a", 51)
	assert("suspect")
	save("a", -1)
	assert("suspect")
	save("a", 51)
	assert("degraded")
	if err := s.ObserveModel(ctx, "a", quality.Observation{Mismatch: true, Actual: "gpt-5-mini"}); err != nil {
		t.Fatal(err)
	}
	if err := s.ObserveModel(ctx, "a", quality.Observation{Actual: "gpt-5"}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	assert("degraded")
	p.Model = "gpt-5.5"
	save("a", 100)
	save("a", 100)
	assert("degraded")
	p.Model = "gpt-5.4"
	save("a", 68)
	assert("recovering")
	save("a", 67)
	assert("degraded")
	save("a", 68)
	save("a", 68)
	assert("healthy")
	m, err := s.QualitySummaries(ctx)
	if err != nil || m["a"].Mismatches != 1 || m["a"].Last.Actual != "gpt-5" || m["a"].Mismatch.Actual != "gpt-5-mini" {
		t.Fatalf("bad observations %+v %v", m, err)
	}
	if err := s.ClearQuality(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	history, err := s.QualityHistory(ctx, "a")
	if err != nil || len(history) < 10 || history[0].Baseline == nil || *history[0].Baseline != 80 {
		t.Fatal("history")
	}
	var audits int
	if err := s.readDB.QueryRow("SELECT COUNT(*) FROM audit_logs WHERE target_type='codex_quality' AND action IN ('assess','calibrate','clear')").Scan(&audits); err != nil || audits < 5 {
		t.Fatal("missing audit")
	}
	old := time.Now().UTC().Add(-31 * 24 * time.Hour)
	now = old
	oldBase := save("b", 75)
	if err := s.Calibrate(ctx, "b", oldBase.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ReserveQualityBudget(ctx, old, 1); err != nil {
		t.Fatal(err)
	}
	save("c", 65)
	if n, err := s.PruneOldLogs(ctx, 0); err != nil || n < 2 {
		t.Fatal("pruning", n, err)
	}
	if bases, err := s.QualityBaselines(ctx); err != nil || len(bases) != 1 || bases[0].ID != oldBase.ID {
		t.Fatal("pruned current baseline")
	}
	now = time.Now().UTC()
	if err := s.ReplaceCodexSubscription(ctx, "b", func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if bases, err := s.QualityBaselines(ctx); err != nil || len(bases) != 0 {
		t.Fatal("leaked calibration")
	}
	save("a", 0)
	assert("unknown")
	for n := range 3 {
		ok, err := s.ReserveQualityBudget(ctx, now, 2)
		if err != nil || ok != (n < 2) {
			t.Fatal("budget")
		}
	}
	if left, err := s.QualityBudget(ctx, now.Add(24*time.Hour), 2); err != nil || left != 2 {
		t.Fatal("new day")
	}
}
