package gateway

import (
	"math"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/scheduler"
)

const speedTTL = time.Hour

type speedKey struct{ account, model string }
type speedMetric struct {
	at           time.Time
	mean, weight float64
}

func (m *speedMetric) add(v float64, now time.Time) {
	elapsed := max(now.Sub(m.at), 0)
	if elapsed > speedTTL {
		m.weight = 0
	} else {
		m.weight *= math.Exp2(-float64(elapsed) / float64(20*time.Minute))
	}
	m.weight++
	m.mean += (v - m.mean) / m.weight
	m.at = now
}
func (m speedMetric) value(now time.Time) float64 {
	if now.Sub(m.at) > speedTTL {
		return 0
	}
	return m.mean
}

type speedSample struct{ first, rate speedMetric }
type speedTracker struct {
	mu      sync.Mutex
	samples map[speedKey]speedSample
	probes  scheduler.SpeedProbes
}

func (s *speedTracker) record(account, model string, first, tokens, decodeMs int64, now time.Time) {
	if first <= 0 {
		return
	}
	key := speedKey{account, model}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.samples == nil {
		s.samples = make(map[speedKey]speedSample)
	}
	sample, exists := s.samples[key]
	if !exists && len(s.samples) >= 4096 {
		var oldest speedKey
		var at time.Time
		for k, v := range s.samples {
			if at.IsZero() || v.first.at.Before(at) {
				oldest, at = k, v.first.at
			}
		}
		delete(s.samples, oldest)
	}
	sample.first.add(float64(first), now)
	if tokens > 0 && decodeMs > 0 {
		sample.rate.add(float64(tokens)*1000/float64(decodeMs), now)
	}
	s.samples[key] = sample
}
func (s *speedTracker) apply(seats []scheduler.Seat, model string, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, seat := range seats {
		if m, ok := s.samples[speedKey{seat.AccountID, model}]; ok {
			seats[i].TTFTMs = m.first.value(now)
			seats[i].TokensPerSecond = m.rate.value(now)
		}
	}
}
func (s *speedTracker) forget(account string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.samples {
		if k.account == account {
			delete(s.samples, k)
		}
	}
}

// Exclude hidden reasoning and replies buffered upstream. In these cases
// the observed time between the first and last token understates decode time.
func (w *telemetryResponseWriter) decodeSample(out, ms int64) (int64, int64) {
	start, from, think := w.ttftMs, w.ttftMs, w.reasoningTokens
	answer := out - think
	if start <= 0 || answer < 0 {
		return 0, 0
	}
	if think > 0 {
		if w.firstText > 0 {
			from = w.firstText
		}
		if w.firstReasoning == 0 {
			if w.firstText == 0 {
				return 0, 0
			}
			out, start = answer, w.firstText
		}
	}
	window := ms - start
	if out <= 0 || window < 100 || out > 10*window || window < 1000 && start > 4*window {
		return 0, 0
	}
	tail := ms - from
	if flow := w.lastContent - w.firstText; flow > 0 && flow*4 < tail {
		return 0, 0
	}
	if think > 0 && w.firstText > 0 && float64(answer)*float64(w.firstText-w.ttftMs) > 20*float64(think)*float64(tail) {
		return 0, 0
	}
	return out, window
}
