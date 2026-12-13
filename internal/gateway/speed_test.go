package gateway

import (
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func TestSpeedRanking(t *testing.T) {
	tr := NewPodLoadTracker()
	now := time.Now()
	req := scheduler.RequestContext{Model: "gpt-5", Provider: provider.ProviderCodex, Now: now}
	seats := []scheduler.Seat{{AccountID: "a", Provider: req.Provider, Status: hive.StatusReady}, {AccountID: "b", Provider: req.Provider, Status: hive.StatusReady}, {AccountID: "c", Provider: req.Provider, Status: hive.StatusReady}}
	pick := func(want string) {
		t.Helper()
		s, release, ok := pickAndAcquire(seats, req, scheduler.StrategyFastest, tr, false, nil)
		if !ok || s.AccountID != want {
			t.Fatalf("got %q want %q", s.AccountID, want)
		}
		release()
	}
	tr.speed.record("a", req.Model, 50, 20, 1000, now)
	for _, id := range "aaaabaaaac" {
		pick(string(id))
	}
	tr.speed.record("b", req.Model, 100, 200, 1000, now)
	pick("b")
	req.StickyPodID = "c"
	pick("c")
	req.StickyPodID = ""
	req.Model = "other"
	pick("a")
	req.Model = "gpt-5"
	req.Now = now.Add(time.Hour + time.Second)
	pick("a")
	req.Now = now
	tr.PurgeAccount("b")
	pick("a")
}

func TestSpeedDecayAndBands(t *testing.T) {
	now := time.Now()
	var m speedMetric
	m.add(100, now)
	m.add(400, now.Add(20*time.Minute))
	if m.mean != 300 {
		t.Fatal(m.mean)
	}
	req := scheduler.RequestContext{Model: "gpt-5", Provider: provider.ProviderCodex, Now: now}
	var seats []scheduler.Seat
	for i, v := range []float64{110, 100, 80, 120, 0} {
		s := scheduler.Seat{AccountID: string(rune('a' + i)), TTFTMs: v, Status: hive.StatusReady, Provider: req.Provider}
		if i == 2 {
			s.Quota7dUsedPct = 99
		}
		seats = append(seats, s)
	}
	var ids string
	for _, s := range scheduler.Pick(seats, req, scheduler.StrategyFastest) {
		ids += s.AccountID
	}
	if ids != "abdec" {
		t.Fatal(ids)
	}
}

func TestDecodeSamples(t *testing.T) {
	w := telemetryResponseWriter{ttftMs: 1000, firstText: 1000, lastContent: 2900, reasoningTokens: 60}
	if tokens, ms := w.decodeSample(100, 3000); tokens != 40 || ms != 2000 {
		t.Fatal(tokens, ms)
	}
	w.firstReasoning = 1000
	if tokens, ms := w.decodeSample(100, 3000); tokens != 100 || ms != 2000 {
		t.Fatal(tokens, ms)
	}
	w.lastContent = 1050
	for _, duration := range []int64{1000, 1200, 3000} {
		if tokens, _ := w.decodeSample(100, duration); tokens != 0 {
			t.Fatal(duration, tokens)
		}
	}
}
