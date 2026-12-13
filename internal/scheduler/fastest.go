package scheduler

import (
	"cmp"
	"slices"
	"sync"
)

// SpeedProbes rotates unmeasured accounts once every five mixed-pool picks.
// Each gateway owns its probe state, separate from sticky reservations.
type SpeedProbes struct {
	mu    sync.Mutex
	picks map[drainPool]uint64
}

func (p *SpeedProbes) next(req RequestContext, n int) int {
	if p == nil || n == 0 {
		return -1
	}
	key := drainPool{req.RequiredGroupID, req.Provider, req.Model}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.picks == nil {
		p.picks = make(map[drainPool]uint64)
	}
	if _, ok := p.picks[key]; !ok && len(p.picks) >= 4096 {
		clear(p.picks)
	}
	p.picks[key]++
	count := p.picks[key]
	if count%5 != 0 {
		return -1
	}
	return int((count/5 - 1) % uint64(n))
}

func rankBySpeed(seats []Seat, req RequestContext) []Seat {
	var measured, unknown, spent []int
	var rates []float64
	for i, s := range seats {
		tier, _, _ := s.smartRank(req.Now)
		switch {
		case tier == 2:
			spent = append(spent, i)
		case s.TTFTMs <= 0:
			unknown = append(unknown, i)
		default:
			measured = append(measured, i)
			if s.TokensPerSecond > 0 {
				rates = append(rates, s.TokensPerSecond)
			}
		}
	}
	// Estimate a 200-token reply. A missing throughput uses the pool median.
	var median float64
	if len(rates) > 0 {
		slices.Sort(rates)
		median = rates[len(rates)/2]
	}
	cost := make([]float64, len(seats))
	for _, i := range measured {
		rate := seats[i].TokensPerSecond
		if rate <= 0 {
			rate = median
		}
		cost[i] = seats[i].TTFTMs
		if rate > 0 {
			cost[i] += 200000 / rate
		}
	}
	slices.SortFunc(measured, func(a, b int) int { return cmp.Compare(cost[a], cost[b]) })
	// Restore pool order within each 10% band, anchored at the fastest
	// member. A pairwise tolerance comparison would not be transitive.
	for start := 0; start < len(measured); {
		end := start + 1
		for end < len(measured) && cost[measured[end]] <= 1.1*cost[measured[start]] {
			end++
		}
		slices.Sort(measured[start:end])
		start = end
	}
	out := make([]Seat, 0, len(seats))
	if len(measured) > 0 && req.StickyPodID == "" {
		if i := req.Probes.next(req, len(unknown)); i >= 0 {
			out = append(out, seats[unknown[i]])
			unknown = slices.Delete(unknown, i, i+1)
		}
	}
	for _, group := range [][]int{measured, unknown, spent} {
		for _, idx := range group {
			out = append(out, seats[idx])
		}
	}
	return out
}
