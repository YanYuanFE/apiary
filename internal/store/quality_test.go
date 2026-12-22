package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/quality"
)

func TestStoreQualityLifecycle(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	acc := HiveAccount{
		ID:       "hv-codex-1",
		Provider: provider.ProviderCodex,
		Label:    "Codex 1",
		Status:   hive.StatusReady,
	}
	ident, err := identity.Generate(1, "UTC", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateHiveAccount(ctx, acc, ident, "admin"); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := st.ObserveModel(ctx, acc.ID, quality.Observation{
		Requested: "gpt-6.3-astra", Actual: "gpt-6.3-astra", Source: "response.completed", At: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.ObserveModel(ctx, acc.ID, quality.Observation{
		Requested: "gpt-6.3-astra", Actual: "gpt-5-mini", Source: "response.completed", Mismatch: true, At: now,
	}); err != nil {
		t.Fatal(err)
	}

	score := 100.0
	if err := st.SaveQualityResult(ctx, acc.ID, &quality.Result{
		Model:    "gpt-6.3-astra",
		Effort:   "medium",
		Passed:   3,
		Total:    3,
		Score:    &score,
		Finished: now,
	}); err != nil {
		t.Fatal(err)
	}

	sums, err := st.QualitySummaries(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := sums[acc.ID]
	if got.Observed != 2 || got.Mismatches != 1 || got.Mismatch == nil || got.Mismatch.Actual != "gpt-5-mini" {
		t.Fatalf("unexpected observation summary: %+v", got)
	}
	if got.LastRun == nil || got.LastRun.Score == nil || *got.LastRun.Score != 100 || got.LastRun.Passed != 3 {
		t.Fatalf("unexpected last run summary: %+v", got.LastRun)
	}

	// Failed credential swap must roll back quality reset.
	if err := st.ReplaceCodexSubscription(ctx, acc.ID, func() error { return errors.New("disk full") }); err == nil {
		t.Fatal("expected error")
	}
	sums, _ = st.QualitySummaries(ctx)
	if sums[acc.ID].Observed != 2 {
		t.Fatalf("expected rollback to preserve quality row, got %+v", sums[acc.ID])
	}

	// Successful swap clears old quality evidence.
	if err := st.ReplaceCodexSubscription(ctx, acc.ID, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	sums, _ = st.QualitySummaries(ctx)
	if _, exists := sums[acc.ID]; exists {
		t.Fatalf("expected quality row cleared on subscription replace, got %+v", sums[acc.ID])
	}
}
