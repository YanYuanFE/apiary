package gateway

import (
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func TestQualityRoutingAllStrategies(t *testing.T) {
	a := scheduler.Seat{AccountID: "a", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 2}
	b := a
	b.AccountID = "b"
	req := scheduler.RequestContext{Provider: a.Provider, StickyPodID: "a", Now: time.Now()}
	tr := NewPodLoadTracker()
	for _, model := range []string{"gpt-5.4", "gpt-5.5-mini"} {
		req.Model = model
		for _, strategy := range []scheduler.Strategy{"smart", "drain", "fastest", "least_used", "pace"} {
			for _, held := range []bool{true, false} {
				a.QualityHold = held
				a.QualitySuspect = !held
				picked, free, ok := pickAndAcquire([]scheduler.Seat{a, b}, req, strategy, tr, false, nil)
				if !ok || picked.AccountID != "b" {
					t.Fatalf("strategy=%s held=%v got=%s", strategy, held, picked.AccountID)
				}
				free()
				_, free, ok = pickAndAcquire([]scheduler.Seat{a, b}, req, strategy, tr, false, map[string]bool{"b": true})
				if ok == held {
					t.Fatalf("%s retry", strategy)
				}
				if ok {
					free()
				}
			}
		}
	}
	b.QualitySuspect = true
	for _, list := range [][]scheduler.Seat{{a, b}, {b, a}} {
		picked, free, ok := pickAndAcquire(list, req, scheduler.StrategySmart, tr, false, nil)
		if !ok || picked.AccountID != "a" {
			t.Fatal("lost same-tier affinity")
		}
		free()
	}
	a.QualityHold = true
	a.Status = hive.StatusCooldown
	a.RestingUntil = time.Now().Add(time.Minute)
	if _, ok := a.CooldownProbeEligible(req); ok || a.CanServe(req) {
		t.Fatal("bypassed hold")
	}
	req.IsToolWakeup = true
	if !a.Eligible(req) {
		t.Fatal("orphaned parked call")
	}
}
