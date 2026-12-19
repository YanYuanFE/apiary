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

const overloadForget = 30 * time.Minute
const overloadCap = 10 * time.Minute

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

func (gw *Gateway) servedModel(s scheduler.Seat, model string) {
	gw.overloadMu.Lock()
	defer gw.overloadMu.Unlock()
	delete(gw.overloads, overloadScope(s, model))
}

func (gw *Gateway) seatsForModel(ctx context.Context, model string) ([]scheduler.Seat, error) {
	seats, err := gw.SeatsFunc(ctx)
	if err != nil {
		return nil, err
	}
	gw.overloadMu.Lock()
	defer gw.overloadMu.Unlock()
	if len(gw.overloads) == 0 {
		return seats, nil
	}
	now := time.Now()
	for k, run := range gw.overloads {
		if now.Sub(run.last) >= overloadForget {
			delete(gw.overloads, k)
		}
	}
	out := slices.Clone(seats)
	for i, s := range out {
		if until := gw.overloads[overloadScope(s, model)].until; until.After(s.OverloadUntil) {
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
