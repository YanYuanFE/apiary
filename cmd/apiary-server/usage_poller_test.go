package main

import (
	"context"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/store"
)

func TestUsagePollerResumesAfterSlowAccounts(t *testing.T) {
	if usagePollTimeout(provider.ProviderCodex) != 20*time.Second ||
		usagePollTimeout(provider.ProviderAgy) != 45*time.Second ||
		usagePollTimeout(provider.ProviderGrok) != 15*time.Second {
		t.Fatal("usage request budget changed")
	}
	synctest.Test(t, func(t *testing.T) {
		accounts := make([]store.HiveAccount, 40)
		for i := range accounts {
			accounts[i] = store.HiveAccount{ID: strconv.Itoa(i), Status: hive.StatusReady, Provider: provider.ProviderCodex}
		}
		accounts = append(accounts, store.HiveAccount{Provider: provider.ProviderClaudeCode, Status: hive.StatusReady}, store.HiveAccount{Provider: provider.ProviderCodex, Status: hive.StatusAuthExpired})
		var poller usagePoller
		var reached atomic.Bool
		var active atomic.Int32
		for round := range 2 {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			updated := poller.poll(ctx, accounts, func(a store.HiveAccount) bool {
				if a.Status != hive.StatusReady || a.Provider != provider.ProviderCodex {
					t.Errorf("unexpected account %v", a)
					return false
				}
				if active.Add(1) > 4 {
					t.Error("exceeded parallel poll limit")
				}
				defer active.Add(-1)
				id, _ := strconv.Atoi(a.ID)
				if id < 32 {
					select {
					case <-time.After(16500 * time.Millisecond):
					case <-ctx.Done():
					}
					return false
				}
				reached.Store(true)
				return true
			})
			cancel()
			if active.Load() != 0 || updated != (round == 1) || reached.Load() != updated {
				t.Fatalf("round %d: updated=%v, reached tail=%v, active=%d", round, updated, reached.Load(), active.Load())
			}
		}
	})
}

func TestExpiredAgyRecoveryAndSharedPool(t *testing.T) {
	ctx := t.Context()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "usage.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	id, err := identity.Generate(1, "UTC", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	a := store.HiveAccount{ID: "agy-expired", Provider: provider.ProviderAgy, Status: hive.StatusAuthExpired, FamilyLimitsJSON: `{"meta:pool_quota":"{\"Gemini\":{}}"}`}
	if err = st.CreateHiveAccount(ctx, a, id, "admin"); err != nil {
		t.Fatal(err)
	}
	if got := accountModelPool(a, "gemini-4-argon"); got != "Gemini" {
		t.Fatal(got)
	}
	var p usagePoller
	updated := p.poll(ctx, []store.HiveAccount{a}, func(acc store.HiveAccount) bool {
		if restoreAgyUsage(ctx, st, acc, &provider.UsageReport{UsageScope: "full"}) {
			t.Error("restored empty usage")
		}
		return restoreAgyUsage(ctx, st, acc, &provider.UsageReport{UsageScope: "full", Windows: []provider.UsageWindow{{Pool: "Gemini", Key: "5h"}}})
	})
	got, err := st.GetHiveAccount(ctx, a.ID)
	if err != nil || !updated || got.Status != hive.StatusReady {
		t.Fatal(updated, got, err)
	}
}
