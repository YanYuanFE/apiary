package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/quality"
)

type qualitySnapshot struct {
	Jobs           map[string]qualityJob      `json:"jobs"`
	Settings       qualitySettings            `json:"settings"`
	CustomSettings bool                       `json:"custom_settings"`
	Accounts       map[string]quality.Summary `json:"accounts"`
	Baselines      []quality.Baseline         `json:"baselines"`
	Remaining      int                        `json:"remaining"`
	Models         []provider.ModelOption     `json:"models,omitempty"`
	DefaultModel   string                     `json:"default_model,omitempty"`
}

// Never wait on a Worker or read the catalog on the progress path.
func (q *qualityService) snapshot(ctx context.Context) (qualitySnapshot, error) {
	q.mu.Lock()
	snap := qualitySnapshot{Jobs: make(map[string]qualityJob, len(q.jobs)), Settings: q.settings, CustomSettings: q.settings.Model != ""}
	for id, j := range q.jobs {
		snap.Jobs[id] = *j
	}
	q.mu.Unlock()
	if !snap.CustomSettings {
		snap.Settings.Model = pickLatestCodexModel(nil)
	}
	var err error
	snap.Accounts, err = q.store.QualitySummaries(ctx)
	if err != nil {
		return snap, err
	}
	snap.Baselines, err = q.store.QualityBaselines(ctx)
	if err != nil {
		return snap, err
	}
	snap.Remaining, err = q.store.QualityBudget(ctx, time.Now(), snap.Settings.Daily)
	return snap, err
}

func (q *qualityService) handleModels(w http.ResponseWriter, r *http.Request) {
	if q.refreshModels != nil {
		q.refreshModels(r.Context())
	}
	writeJSON(w, 200, q.availableModels(r.Context()))
}

func (q *qualityService) notify() {
	if q.updates != nil {
		q.updates.Broadcast("quality")
	}
}

// Subscribers get a fresh snapshot on reconnect. Notifications contain no
// account data and are coalesced if multiple probes advance together.
func (q *qualityService) events(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	sub := q.updates.Subscribe()
	defer q.updates.Unsubscribe(sub)
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Accel-Buffering", "no")
	rc := http.NewResponseController(w)
	tick := time.NewTicker(15 * time.Second)
	defer tick.Stop()
	for {
		snap, err := q.snapshot(ctx)
		if err != nil {
			return
		}
		b, err := json.Marshal(snap)
		if err != nil {
			return
		}
		if _, err = fmt.Fprintf(w, "data: %s\n\n", b); err != nil || rc.Flush() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-q.ctx.Done():
			return
		case <-tick.C:
		case <-sub:
			for n := len(sub); n > 0; n-- {
				<-sub
			}
		}
	}
}
