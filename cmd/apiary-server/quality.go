package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/gateway"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/quality"
	"github.com/apiary-dev/apiary/internal/store"
)

type workerModels struct {
	Models    []provider.ModelOption `json:"models"`
	Source    string                 `json:"source"`
	Error     string                 `json:"error"`
	ErrorCode string                 `json:"error_code"`
}

func readWorkerModels(ctx context.Context, sockPath string, force bool, waitLimit time.Duration, onUnauthorized func(http.Header)) (workerModels, int, error) {
	var result workerModels
	client, err := waitForWorkerUnixClientWithWait(ctx, sockPath, 30*time.Second, waitLimit)
	if err != nil {
		return result, 0, err
	}
	u := "http://worker/_internal/models"
	if force {
		u += "?refresh=1"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return result, 0, err
	}
	res, err := client.Do(req)
	if err != nil {
		return result, 0, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusUnauthorized && onUnauthorized != nil {
		onUnauthorized(res.Header)
	}
	err = json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&result)
	return result, res.StatusCode, err
}

func sameSubscription(a, b *codexbridge.Credentials) bool {
	if a.AccountID != "" && b.AccountID != "" && a.AccountID != b.AccountID {
		return false
	}
	if a.Subject != "" && b.Subject != "" && a.Subject != b.Subject {
		return false
	}
	if a.Email != "" && b.Email != "" {
		return strings.EqualFold(a.Email, b.Email)
	}
	if a.AccountID != "" && a.AccountID == b.AccountID {
		return true
	}
	return a.Subject != "" && a.Subject == b.Subject
}

type qualityJob struct {
	quality.Profile
	Account string `json:"account_id"`
	Done    int    `json:"done"`
	Total   int    `json:"total"`
	cancel  context.CancelFunc
}

type qualitySnapshot struct {
	Jobs     map[string]qualityJob      `json:"jobs"`
	Accounts map[string]quality.Summary `json:"accounts"`
	Models   []provider.ModelOption     `json:"models,omitempty"`
}

type qualityService struct {
	ctx        context.Context
	store      *store.Store
	lock       func(string) func()
	start      func(context.Context, string) (string, bool, error)
	stop       func(context.Context, string)
	running    func(string) bool
	socketPath func(string) string
	updates    *sseHub
	load       *gateway.PodLoadTracker
	mu         sync.Mutex
	jobs       map[string]*qualityJob
	pending    []string
	runningCnt int
	wg         sync.WaitGroup
}

func (q *qualityService) register(mux *http.ServeMux) {
	q.jobs = map[string]*qualityJob{}
	q.updates = newSSEHub()
	mux.HandleFunc("/api/v1/codex/quality", q.handle)
	mux.HandleFunc("GET /api/v1/codex/quality/events", q.events)
}

func (q *qualityService) notify() {
	if q.updates != nil {
		q.updates.Broadcast("quality")
	}
}

func (q *qualityService) liveModels(ctx context.Context, probeWorker bool) []provider.ModelOption {
	var lists [][]provider.ModelOption
	if ms := codexbridge.SharedCodexModels(); len(ms) > 0 {
		lists = append(lists, ms)
	}
	accs, err := q.store.ListHiveAccounts(ctx, provider.ProviderCodex)
	if err != nil {
		return codexbridge.MergeCodexModelLists(lists...)
	}

	// On cold start before any Codex worker has fetched /models, probe READY running
	// workers (prioritizing non-free plans first) and merge their live catalogs instead
	// of stopping at the first worker (which might be a 5-model Free account).
	if len(lists) == 0 && probeWorker && q.running != nil && q.socketPath != nil {
		ordered := append([]store.HiveAccount(nil), accs...)
		slices.SortStableFunc(ordered, func(a, b store.HiveAccount) int {
			aPlan := strings.ToLower(strings.TrimSpace(extractMetaFromFamilyLimits(a.FamilyLimitsJSON, "meta:plan_type")))
			bPlan := strings.ToLower(strings.TrimSpace(extractMetaFromFamilyLimits(b.FamilyLimitsJSON, "meta:plan_type")))
			aFree := aPlan == "free" || aPlan == "free_workspace"
			bFree := bPlan == "free" || bPlan == "free_workspace"
			if aFree != bFree {
				if !aFree {
					return -1
				}
				return 1
			}
			if len(a.AllowedModels) != len(b.AllowedModels) {
				if len(a.AllowedModels) > len(b.AllowedModels) {
					return -1
				}
				return 1
			}
			return strings.Compare(a.ID, b.ID)
		})
		probed := 0
		for _, a := range ordered {
			if a.Status != hive.StatusReady || !q.running(a.ID) {
				continue
			}
			parsed, status, perr := readWorkerModels(ctx, q.socketPath(a.ID), false, 3*time.Second, nil)
			if perr == nil && status == http.StatusOK && len(parsed.Models) > 0 {
				lists = append(lists, parsed.Models)
				probed++
				if probed >= 3 {
					break
				}
			}
		}
	}

	// Also union persisted AllowedModels from READY Codex accounts so a server restart
	// where only a Free account has refreshed /models still surfaces paid-plan models
	// in the quality probe picker (matching Magpie's multi-account poolModels union).
	if stored := storedCodexModelOptions(accs); len(stored) > 0 {
		lists = append(lists, stored)
	}
	return codexbridge.MergeCodexModelLists(lists...)
}

func storedCodexModelOptions(accs []store.HiveAccount) []provider.ModelOption {
	ordered := append([]store.HiveAccount(nil), accs...)
	slices.SortStableFunc(ordered, func(a, b store.HiveAccount) int {
		aPlan := strings.ToLower(strings.TrimSpace(extractMetaFromFamilyLimits(a.FamilyLimitsJSON, "meta:plan_type")))
		bPlan := strings.ToLower(strings.TrimSpace(extractMetaFromFamilyLimits(b.FamilyLimitsJSON, "meta:plan_type")))
		aFree := aPlan == "free" || aPlan == "free_workspace"
		bFree := bPlan == "free" || bPlan == "free_workspace"
		if aFree != bFree {
			if !aFree {
				return -1
			}
			return 1
		}
		if len(a.AllowedModels) != len(b.AllowedModels) {
			if len(a.AllowedModels) > len(b.AllowedModels) {
				return -1
			}
			return 1
		}
		return strings.Compare(a.ID, b.ID)
	})
	var out []provider.ModelOption
	seen := make(map[string]bool)
	for _, a := range ordered {
		if a.Status != hive.StatusReady || len(a.AllowedModels) == 0 {
			continue
		}
		for _, raw := range a.AllowedModels {
			id := strings.TrimSpace(raw)
			if id == "" || seen[id] {
				continue
			}
			seen[id] = true
			out = append(out, provider.ModelOption{
				ID:     id,
				Name:   id,
				Family: provider.ModelPool(provider.ProviderCodex, id),
			})
		}
	}
	return out
}

func (q *qualityService) snapshot(ctx context.Context, probeModels bool) (qualitySnapshot, error) {
	q.mu.Lock()
	snap := qualitySnapshot{Jobs: make(map[string]qualityJob, len(q.jobs))}
	for id, j := range q.jobs {
		snap.Jobs[id] = *j
	}
	q.mu.Unlock()
	var err error
	snap.Accounts, err = q.store.QualitySummaries(ctx)
	if err == nil {
		snap.Models = q.liveModels(ctx, probeModels)
	}
	return snap, err
}

func (q *qualityService) enqueue(id string, p quality.Profile) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ctx.Err() != nil || q.jobs[id] != nil {
		return false
	}
	q.jobs[id] = &qualityJob{Profile: p, Account: id, Total: quality.TotalChecks()}
	q.pending = append(q.pending, id)
	q.dispatch()
	q.notify()
	return true
}

func (q *qualityService) dispatch() {
	for q.runningCnt < 2 && len(q.pending) > 0 && q.ctx.Err() == nil {
		id := q.pending[0]
		q.pending = q.pending[1:]
		job := q.jobs[id]
		ctx, cancel := context.WithTimeout(q.ctx, 5*time.Minute)
		job.cancel = cancel
		q.runningCnt++
		q.wg.Go(func() {
			defer cancel()
			q.run(ctx, job)
			q.mu.Lock()
			q.runningCnt--
			delete(q.jobs, id)
			q.dispatch()
			q.notify()
			q.mu.Unlock()
		})
	}
}

func (q *qualityService) cancelLocked(id string) {
	if job := q.jobs[id]; job != nil {
		if job.cancel != nil {
			job.cancel()
			return
		}
		q.pending = slices.DeleteFunc(q.pending, func(s string) bool { return s == id })
		delete(q.jobs, id)
	}
}

func (q *qualityService) run(ctx context.Context, j *qualityJob) {
	id := j.Account
	unlock := q.lock(id)
	defer unlock()
	if ctx.Err() != nil {
		return
	}
	a, err := q.store.GetHiveAccount(ctx, id)
	if err != nil {
		return
	}
	var res quality.Result
	switch {
	case !a.CanProbe(j.Model):
		res = quality.Result{Model: j.Model, Effort: j.Effort, Verdict: quality.VerdictError, Total: quality.TotalChecks(), Error: "not_ready", Finished: time.Now().UTC()}
	default:
		release, ok := q.load.TryAcquireInGroup(a.GroupID, id, a.MaxActiveConcurrency, false)
		if !ok {
			res = quality.Result{Model: j.Model, Effort: j.Effort, Verdict: quality.VerdictError, Total: quality.TotalChecks(), Error: "busy", Finished: time.Now().UTC()}
			break
		}
		defer release()
		res = q.probe(ctx, a, j.Profile)
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		// Manual cancel or server shutdown: preserve any prior valid score instead of overwriting it.
		q.load.Signal()
		return
	}
	if ctx.Err() != nil {
		res.Verdict = quality.VerdictError
		res.Summary = ""
		res.Score = nil
		res.Error = "timeout"
		res.Finished = time.Now().UTC()
	}
	saveCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := q.store.SaveQualityResult(saveCtx, id, &res); err != nil {
		log.Printf("save quality result %s: %v", id, err)
	}
	q.load.Signal()
}

func (q *qualityService) probe(ctx context.Context, a *store.HiveAccount, p quality.Profile) quality.Result {
	sock, started, err := q.start(ctx, a.ID)
	if err != nil {
		return quality.Result{Model: p.Model, Effort: p.Effort, Verdict: quality.VerdictError, Total: quality.TotalChecks(), Error: "worker_start", Finished: time.Now().UTC()}
	}
	if started {
		defer q.stop(ctx, a.ID)
	}
	client, err := waitForWorkerUnixClient(ctx, sock, 2*time.Minute)
	if err != nil {
		return quality.Result{Model: p.Model, Effort: p.Effort, Verdict: quality.VerdictError, Total: quality.TotalChecks(), Error: "worker_unreachable", Finished: time.Now().UTC()}
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return quality.Runner{
		Client: client,
		BeforeRequest: func(ctx context.Context) error {
			cur, err := q.store.GetHiveAccount(ctx, a.ID)
			if err != nil || cur.GroupID != a.GroupID || !cur.CanProbe(p.Model) {
				return errors.New("account_changed")
			}
			return nil
		},
		OnQuota: func(ctx context.Context, raw string) error {
			var report provider.UsageReport
			if err := json.Unmarshal([]byte(raw), &report); err != nil {
				return err
			}
			return q.store.MergeHiveQuotaReport(ctx, a.ID, provider.ProviderCodex, &report)
		},
		Progress: func(done, total int) {
			q.mu.Lock()
			if job := q.jobs[a.ID]; job != nil {
				job.Done = done
				job.Total = total
				q.notify()
			}
			q.mu.Unlock()
		},
	}.Execute(ctx, p)
}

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
		snap, err := q.snapshot(ctx, false)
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

func (q *qualityService) handle(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	failed := func() { writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "账号质量数据读写失败"}) }
	invalid := func() { writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请检查 Codex 账号与检测参数"}) }

	if r.Method == http.MethodGet {
		snap, err := q.snapshot(ctx, true)
		if err != nil {
			failed()
			return
		}
		writeJSON(w, http.StatusOK, snap)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Action   string   `json:"action"`
		Account  string   `json:"account_id"`
		Accounts []string `json:"accounts"`
		All      bool     `json:"all"`
		Model    string   `json:"model"`
		Effort   string   `json:"effort"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil {
		invalid()
		return
	}
	switch req.Action {
	case "run":
		effort := strings.TrimSpace(req.Effort)
		if effort == "" {
			effort = "low"
		}
		p := quality.Profile{Model: strings.TrimSpace(req.Model), Effort: effort}
		if !p.Valid() || req.All == (len(req.Accounts) > 0) {
			invalid()
			return
		}
		accounts, err := q.store.ListHiveAccounts(ctx, provider.ProviderCodex)
		if err != nil {
			failed()
			return
		}
		byID := make(map[string]store.HiveAccount, len(accounts))
		for _, a := range accounts {
			byID[a.ID] = a
			if req.All {
				req.Accounts = append(req.Accounts, a.ID)
			}
		}
		seen := map[string]bool{}
		for _, id := range req.Accounts {
			if seen[id] || byID[id].ID == "" {
				invalid()
				return
			}
			seen[id] = true
		}
		started, skipped := []string{}, []string{}
		for _, id := range req.Accounts {
			if !byID[id].CanProbe(p.Model) || !q.enqueue(id, p) {
				skipped = append(skipped, id)
			} else {
				started = append(started, id)
			}
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"queued": started, "skipped": skipped})
		return

	case "clear", "cancel":
		a, err := q.store.GetHiveAccount(ctx, req.Account)
		if err != nil || a.Provider != provider.ProviderCodex {
			invalid()
			return
		}
		if req.Action == "clear" {
			q.mu.Lock()
			if q.jobs[a.ID] != nil {
				q.mu.Unlock()
				writeJSON(w, http.StatusConflict, map[string]string{"error": "请先结束检测"})
				return
			}
			err = q.store.ClearQuality(ctx, a.ID)
			q.mu.Unlock()
			if err != nil {
				failed()
				return
			}
		} else {
			q.mu.Lock()
			q.cancelLocked(a.ID)
			q.mu.Unlock()
		}
	default:
		invalid()
		return
	}
	q.notify()
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}
