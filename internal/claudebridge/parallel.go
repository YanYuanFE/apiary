package claudebridge

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"time"
)

// Concurrent requests answering the same assistant message share one
// collector. No callback or active lease is taken until the batch is whole.
type parallelResults struct {
	want    map[string]bool
	results []ToolResultInput
	order   map[string]int
	parts   []resultPart
	ready   chan struct{}
	done    chan struct{}
	shared  bool
	result  *TurnResult
	failure *batchFailure
}

type resultPart struct {
	index          int
	history        resultHistory
	followup       string
	followupImages []ImageInput
}

// The collector publishes the outcome before closing done. A sibling
// hasn't committed headers yet, even if the collector was streaming.
type batchFailure struct {
	status              int
	kind, code, message string
}

func (p *parallelResults) fail(status int, kind, code, message string) {
	if p != nil {
		p.failure = &batchFailure{status, kind, code, message}
	}
}

func (p *parallelResults) reject(w http.ResponseWriter, status int, kind, code, message string) {
	p.fail(status, kind, code, message)
	writeWorkerErr(w, status, kind, code, message)
}

func newParallelResults(calls []ToolCallEvent) *parallelResults {
	if len(calls) < 2 {
		return nil
	}
	p := &parallelResults{want: make(map[string]bool), ready: make(chan struct{}), done: make(chan struct{})}
	p.order = make(map[string]int, len(calls))
	for i, call := range calls {
		p.order[call.CallID] = i
		p.want[call.CallID] = true
	}
	return p
}

func (p *parallelResults) retry() *parallelResults {
	next := &parallelResults{want: make(map[string]bool), ready: make(chan struct{}), done: make(chan struct{})}
	next.order = p.order
	for id := range p.want {
		next.want[id] = true
	}
	return next
}

// The first submitter owns collection. A timeout leaves all original
// callbacks parked so a caller can resend the full batch.
func (s *TUISession) joinResults(ctx context.Context, turn *CanonicalTurn) (*parallelResults, bool, error) {
	s.mu.Lock()
	p := s.pending
	if p == nil {
		s.mu.Unlock()
		return nil, true, nil
	}
	seen := map[string]bool{}
	for _, tr := range turn.ToolResults {
		if !p.want[tr.ToolUseID] || seen[tr.ToolUseID] {
			s.mu.Unlock()
			return nil, false, errPartialBatch
		}
		seen[tr.ToolUseID] = true
	}
	owner := len(p.results) == 0
	if owner {
		p.shared = len(turn.ToolResults) < len(p.want)
	}
	for id := range seen {
		p.want[id] = false
	}
	p.results = append(p.results, turn.ToolResults...)
	if len(turn.ToolResults) > 0 {
		p.parts = append(p.parts, resultPart{p.order[turn.ToolResults[0].ToolUseID], turn.resultHistory, turn.latest, turn.followupImages})
	}
	if len(p.results) == len(p.want) {
		close(p.ready)
	}
	s.mu.Unlock()

	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-p.ready:
	case <-timer.C:
	case <-ctx.Done():
	case <-s.done:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(p.results) != len(p.want) {
		if s.pending == p {
			s.pending = p.retry()
			close(p.ready)
		}
		return nil, false, errPartialBatch
	}
	if owner {
		turn.ToolResults = p.results
		if p.shared {
			// Match the original assistant's call order, regardless of which
			// request reached the worker first.
			slices.SortFunc(p.parts, func(a, b resultPart) int { return a.index - b.index })
			merged := resultHistory{results: make(map[string]turnKey)}
			var following []string
			var followImgs []ImageInput
			for _, part := range p.parts {
				h := part.history
				if h.base != (turnKey{}) {
					merged.base = h.base
				}
				for id, value := range h.results {
					merged.results[id] = value
				}
				if len(part.followupImages) > 0 {
					followImgs = append(followImgs, part.followupImages...)
				}
				if part.followup != "" {
					if slices.Contains(following, part.followup) {
						continue
					}
					following = append(following, part.followup)
				}
				merged.extra = append(merged.extra, h.extra...)
			}
			turn.latest = strings.Join(following, "\n\n")
			turn.followupImages = followImgs
			if merged.active() {
				turn.heard = merged.digest()
			}
		}
	}
	return p, owner, nil
}

func (s *TUISession) completeBatch(p *parallelResults) {
	s.mu.Lock()
	if s.pending == p {
		s.pending = nil
		if p.result == nil {
			// Restore the rendezvous after a failed reservation.
			s.pending = p.retry()
		}
	}
	s.mu.Unlock()
	close(p.done)
}

func (p *parallelResults) reply(ctx context.Context, w http.ResponseWriter, turn CanonicalTurn, id string) {
	select {
	case <-ctx.Done():
		return
	case <-p.done:
	}
	if e := p.failure; e != nil {
		if e.code == "hive_busy" {
			w.Header().Set("X-Apiary-Keep-Parked", "1")
		}
		writeWorkerErr(w, e.status, e.kind, e.code, e.message)
		return
	}
	if p.result == nil {
		writeWorkerErr(w, 400, "invalid_request_error", "tool_batch_aborted", "The shared tool turn did not complete")
		return
	}
	// Only the collector reports usage and quota to the gateway.
	res := *p.result
	res.billed, res.Quota = &UsageMetrics{}, nil
	if turn.Stream {
		sw := newSSEWriter(w, turn.Endpoint, turn.Model, id)
		sw.writeBlocks(res.replyBlocks())
		sw.Finish(id, &res)
	} else {
		writeJSONTurnResponse(w, turn.Endpoint, turn.Model, id, &res)
	}
}
