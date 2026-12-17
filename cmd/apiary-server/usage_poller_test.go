package main

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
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
