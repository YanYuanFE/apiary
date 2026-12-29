package gateway

import (
	"context"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/scheduler"
)

type overloadKey struct{ account, model string }
type overloadRun struct {
	last, until time.Time
	step        int
}

const (
	overloadForget     = 30 * time.Minute
	overloadCap        = 10 * time.Minute
	proxyBackoffBase   = 15 * time.Second
	proxyBackoffCap    = 2 * time.Minute
	proxyBackoffForget = 10 * time.Minute
)

func overloadScope(s scheduler.Seat, model string) overloadKey {
	return overloadKey{s.AccountID, strings.TrimSpace(model)}
}

// Cap the exponential base before jitter. A vendor's longer wait has its
// own ten-minute cap, independent of the jittered delay.
func overloadRest(base time.Duration, step int, jitter float64, wait time.Duration) time.Duration {
	d := min(30*base<<max(0, step-1), 600*base)
	d = time.Duration(float64(d) * jitter)
	if wait > d {
		return min(wait, overloadCap)
	}
	return d
}

// A model's vendor overload is independent of its quota pool. Concurrent
// refusals during a rest do not advance the exponential backoff.
func (gw *Gateway) noteOverload(s scheduler.Seat, model string, now time.Time, wait time.Duration) time.Time {
	gw.overloadMu.Lock()
	defer gw.overloadMu.Unlock()
	if gw.overloads == nil {
		gw.overloads = make(map[overloadKey]overloadRun)
	}
	k := overloadScope(s, model)
	run := gw.overloads[k]
	if now.Sub(run.last) >= overloadForget {
		run = overloadRun{}
	}
	if !now.Before(run.until) {
		run.step = min(run.step+1, 6)
	}
	base := gw.OverloadRetryBase
	if base <= 0 {
		base = time.Second
	}
	until := now.Add(overloadRest(base, run.step, 0.8+rand.Float64()*0.4, wait))
	if until.After(run.until) {
		run.until = until
	}
	run.last = now
	gw.overloads[k] = run
	return run.until
}

// noteProxyBackoff applies a short in-memory exponential backoff (15s -> 30s -> 60s -> 120s)
// for an account whose egress proxy failed before upstream answered, preventing dead proxies
// from being selected first on every incoming request without mutating DB account state.
func (gw *Gateway) noteProxyBackoff(accountID string, now time.Time) time.Time {
	if accountID == "" {
		return time.Time{}
	}
	gw.overloadMu.Lock()
	defer gw.overloadMu.Unlock()
	if gw.proxyBackoffs == nil {
		gw.proxyBackoffs = make(map[string]overloadRun)
	}
	run := gw.proxyBackoffs[accountID]
	if now.Sub(run.last) >= proxyBackoffForget {
		run = overloadRun{}
	}
	if now.Before(run.until) {
		run.last = now
		gw.proxyBackoffs[accountID] = run
		return run.until
	}
	run.step = min(run.step+1, 4)
	base := gw.ProxyBackoffBase
	if base <= 0 {
		base = proxyBackoffBase
	}
	dur := min(base<<max(0, run.step-1), proxyBackoffCap)
	run.until = now.Add(dur)
	run.last = now
	gw.proxyBackoffs[accountID] = run
	return run.until
}

// ClearProxyBackoff immediately clears any in-memory proxy transport backoff for accountID
// (e.g. when its egress node is updated or the account is rotated/purged).
func (gw *Gateway) ClearProxyBackoff(accountID string) {
	if gw == nil || accountID == "" {
		return
	}
	gw.overloadMu.Lock()
	delete(gw.proxyBackoffs, accountID)
	gw.overloadMu.Unlock()
}

func (gw *Gateway) servedModel(s scheduler.Seat, model string) {
	gw.overloadMu.Lock()
	defer gw.overloadMu.Unlock()
	delete(gw.overloads, overloadScope(s, model))
	delete(gw.proxyBackoffs, s.AccountID)
}

func (gw *Gateway) seatsForModel(ctx context.Context, model string) ([]scheduler.Seat, error) {
	seats, err := gw.SeatsFunc(ctx)
	if err != nil {
		return nil, err
	}
	gw.overloadMu.Lock()
	defer gw.overloadMu.Unlock()
	if len(gw.overloads) == 0 && len(gw.proxyBackoffs) == 0 {
		return seats, nil
	}
	now := time.Now()
	for k, run := range gw.overloads {
		if now.Sub(run.last) >= overloadForget {
			delete(gw.overloads, k)
		}
	}
	for acc, run := range gw.proxyBackoffs {
		if now.Sub(run.last) >= proxyBackoffForget {
			delete(gw.proxyBackoffs, acc)
		}
	}
	out := slices.Clone(seats)
	for i, s := range out {
		if until := gw.overloads[overloadScope(s, model)].until; until.After(out[i].OverloadUntil) {
			out[i].OverloadUntil = until
		}
		if until := gw.proxyBackoffs[s.AccountID].until; until.After(out[i].OverloadUntil) {
			out[i].OverloadUntil = until
		}
	}
	return out, nil
}

func overloadWait(seats []scheduler.Seat, req scheduler.RequestContext) time.Duration {
	var earliest time.Time
	for _, s := range seats {
		if !s.OverloadUntil.After(req.Now) {
			continue
		}
		if until, ok := s.CooldownProbeEligible(req); ok && (earliest.IsZero() || until.Before(earliest)) {
			earliest = until
		}
	}
	if earliest.IsZero() {
		return 0
	}
	return earliest.Sub(req.Now)
}
