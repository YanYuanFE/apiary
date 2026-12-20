package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/gateway"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/quality"
	"github.com/apiary-dev/apiary/internal/store"
)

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

type qualitySettings struct {
	Auto          bool   `json:"auto"`
	AutoPause     bool   `json:"auto_pause"`
	Hours         int    `json:"hours"`
	RecoveryHours int    `json:"recovery_hours"`
	Daily         int    `json:"daily"`
	Model         string `json:"model"`
	Effort        string `json:"effort"`
}

func (c qualitySettings) profile(mode string) quality.Profile {
	p := quality.Profile{Model: c.Model, Effort: c.Effort, Bank: quality.Bank, Mode: mode}
	if mode == "fingerprint" {
		p.Bank = quality.FingerprintBank
	}
	return p
}
func (c qualitySettings) valid() bool {
	// An empty model follows discovery until the administrator pins one.
	if c.Model == "" {
		c.Model = pickLatestCodexModel(nil)
	}
	return c.profile("quick").Valid() && c.Hours >= 1 && c.Hours <= 168 && c.RecoveryHours >= 1 && c.RecoveryHours <= 168 && c.Daily >= 1 && c.Daily <= 1000
}

const settingsKey = "codex_quality"

type qualityJob struct {
	quality.Profile
	Account string `json:"account_id"`
	Source  string `json:"source"`
	Done    int    `json:"done"`
	Total   int    `json:"total"`
	cancel  context.CancelFunc
}
type qualityService struct {
	ctx           context.Context
	store         *store.Store
	dir           string
	lock          func(string) func()
	start         func(context.Context, string) (string, bool, error)
	stop          func(context.Context, string)
	models        func(context.Context) qualityModelList
	refreshModels func(context.Context)
	updates       *sseHub
	load          *gateway.PodLoadTracker
	mu            sync.Mutex
	settings      qualitySettings
	jobs          map[string]*qualityJob
	pending       []string
	running       int
	wg            sync.WaitGroup
}

func (q *qualityService) register(mux *http.ServeMux) error {
	q.jobs = map[string]*qualityJob{}
	q.settings = qualitySettings{Effort: "high", Hours: 24, RecoveryHours: 6, Daily: 8}
	raw, found, err := q.store.GetSetting(q.ctx, settingsKey)
	if err != nil {
		return err
	}
	if found {
		if json.Unmarshal([]byte(raw), &q.settings) != nil || !q.settings.valid() {
			return errors.New("invalid codex_quality settings")
		}
	}
	q.updates = newSSEHub()
	mux.HandleFunc("/api/v1/codex/quality", q.handle)
	mux.HandleFunc("GET /api/v1/codex/quality/models", q.handleModels)
	mux.HandleFunc("GET /api/v1/codex/quality/events", q.events)
	q.wg.Go(func() {
		tick := time.NewTicker(time.Minute)
		defer tick.Stop()
		for {
			select {
			case <-q.ctx.Done():
				return
			case now := <-tick.C:
				if q.refreshModels != nil && q.config().Auto {
					q.refreshModels(q.ctx)
				}
				q.inspect(now.UTC())
			}
		}
	})
	return nil
}

func (q *qualityService) config() qualitySettings {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.settings
}

var (
	codexGPTVersionRe = regexp.MustCompile(`^gpt-(\d+)(?:\.(\d+))?(?:\b|[-.])`)
	codexOVersionRe   = regexp.MustCompile(`^o(\d+)(?:\.(\d+))?(?:\b|[-.])`)
)

type codexModelRank struct {
	tier     int
	major    int
	minor    int
	flagship int
}

func rankCodexModel(id string) codexModelRank {
	low := strings.ToLower(strings.TrimSpace(id))
	flagship := 1
	for _, kw := range []string{"mini", "nano", "spark", "review", "reserve"} {
		if strings.Contains(low, kw) {
			flagship = 0
			break
		}
	}
	if m := codexGPTVersionRe.FindStringSubmatch(low); m != nil {
		maj, _ := strconv.Atoi(m[1])
		min, _ := strconv.Atoi(m[2])
		return codexModelRank{tier: 3, major: maj, minor: min, flagship: flagship}
	}
	if m := codexOVersionRe.FindStringSubmatch(low); m != nil {
		maj, _ := strconv.Atoi(m[1])
		min, _ := strconv.Atoi(m[2])
		return codexModelRank{tier: 2, major: maj, minor: min, flagship: flagship}
	}
	if strings.HasPrefix(low, "gpt-") {
		return codexModelRank{tier: 1, flagship: flagship}
	}
	return codexModelRank{tier: 0, flagship: flagship}
}

func compareCodexModelRank(a, b codexModelRank) int {
	if a.tier != b.tier {
		return b.tier - a.tier
	}
	if a.major != b.major {
		return b.major - a.major
	}
	if a.minor != b.minor {
		return b.minor - a.minor
	}
	if a.flagship != b.flagship {
		return b.flagship - a.flagship
	}
	return 0
}

func normalizeQualityModels(raw []provider.ModelOption) []provider.ModelOption {
	if len(raw) == 0 {
		raw = provider.BuiltinModels(provider.ProviderCodex)
	}
	index := make(map[string]int, len(raw))
	out := make([]provider.ModelOption, 0, len(raw))
	for _, m := range raw {
		id := strings.TrimSpace(m.ID)
		if !quality.ValidModel(id) {
			continue
		}
		if i, ok := index[id]; ok {
			if len(m.Efforts) == 0 {
				out[i].Efforts = nil
			}
			if len(out[i].Efforts) > 0 {
				for _, effort := range m.Efforts {
					if !slices.Contains(out[i].Efforts, effort) {
						out[i].Efforts = append(out[i].Efforts, effort)
					}
				}
			}
			continue
		}
		index[id] = len(out)
		name := strings.TrimSpace(m.Name)
		if name == "" {
			name = id
		}
		out = append(out, provider.ModelOption{ID: id, Name: name, Family: m.Family, Efforts: slices.Clone(m.Efforts)})
	}
	if len(out) == 0 {
		return provider.BuiltinModels(provider.ProviderCodex)
	}
	slices.SortStableFunc(out, func(a, b provider.ModelOption) int {
		return compareCodexModelRank(rankCodexModel(a.ID), rankCodexModel(b.ID))
	})
	return out
}

func pickLatestCodexModel(models []provider.ModelOption) string {
	norm := normalizeQualityModels(models)
	if len(norm) > 0 {
		return norm[0].ID
	}
	return "gpt-5.4"
}

func (q *qualityService) availableModels(ctx context.Context) qualityModelList {
	if q.models != nil {
		if list := q.models(ctx); len(list.Models) > 0 {
			return list
		}
	}
	return mergeQualityCatalog(nil, nil)
}

func (q *qualityService) enqueue(id string, p quality.Profile, source string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.ctx.Err() != nil || q.jobs[id] != nil || source == "auto" && !q.settings.Auto {
		return false
	}
	q.jobs[id] = &qualityJob{Profile: p, Account: id, Source: source}
	q.pending = append(q.pending, id)
	q.dispatch()
	q.notify()
	return true
}

// Called with q.mu held. Deduplicate by account even for different models.
func (q *qualityService) dispatch() {
	for q.running < 2 && len(q.pending) > 0 && q.ctx.Err() == nil {
		id := q.pending[0]
		q.pending = q.pending[1:]
		job := q.jobs[id]
		ctx, cancel := context.WithTimeout(q.ctx, 90*time.Minute)
		job.cancel = cancel
		q.running++
		q.wg.Go(func() {
			defer cancel()
			q.run(ctx, job)
			q.mu.Lock()
			q.running--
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
	run := quality.Run{Profile: j.Profile, Account: id, Source: j.Source, Started: time.Now().UTC()}
	a, err := q.store.GetHiveAccount(ctx, id)
	if err != nil {
		return
	}
	run.Group = a.GroupID
	cached, err := q.store.CodexCatalogFor(ctx, id)
	if err != nil {
		return
	}
	eligible := supportsProbe(*a, j.Profile, cached)
	if j.Source == "auto" {
		cfg := q.config()
		if !cfg.Auto || !eligible {
			return
		}
		if ok, err := q.store.ReserveQualityBudget(ctx, run.Started, cfg.Daily); err != nil || !ok {
			return
		}
	}
	switch {
	case !eligible:
		run.Error = "not_ready"
	default:
		release, ok := q.load.TryAcquireInGroup(a.GroupID, id, a.MaxActiveConcurrency, false)
		if !ok {
			run.Error = "busy"
			break
		}
		defer release()
		q.probe(ctx, &run)
	}
	run.Finished = time.Now().UTC()
	if ctx.Err() != nil {
		run.Score = nil
		run.Error = ctx.Err().Error()
		run.Dimensions = nil
		run.Fingerprint = nil
	}
	save, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := q.store.SaveQualityRun(save, &run); err != nil {
		log.Printf("save quality run %s: %v", id, err)
		return
	}
	q.load.Signal()
}

func (q *qualityService) probe(ctx context.Context, run *quality.Run) {
	sock, started, err := q.start(ctx, run.Account)
	if err != nil {
		run.Error = "worker_start"
		return
	}
	if started {
		defer q.stop(ctx, run.Account)
	}
	client, err := waitForWorkerUnixClient(ctx, sock, 10*time.Minute)
	if err != nil {
		run.Error = "worker_unreachable"
		return
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	runner := quality.Runner{Client: client, DataDir: q.dir, BeforeRequest: func(ctx context.Context) error {
		a, err := q.store.GetHiveAccount(ctx, run.Account)
		if err != nil || a.GroupID != run.Group || !a.CanProbe(run.Model) {
			return errors.New("account_changed")
		}
		return nil
	}, OnQuota: func(ctx context.Context, raw string) error {
		var report provider.UsageReport
		if err := json.Unmarshal([]byte(raw), &report); err != nil {
			return err
		}
		return q.store.MergeHiveQuotaReport(ctx, run.Account, provider.ProviderCodex, &report)
	}, Progress: func(done, total int) {
		q.mu.Lock()
		defer q.mu.Unlock()
		if job := q.jobs[run.Account]; job != nil {
			job.Done = done
			job.Total = total
			q.notify()
		}
	}}
	runner.Execute(ctx, run)
}

func (q *qualityService) inspect(now time.Time) {
	cfg := q.config()
	if !cfg.Auto {
		return
	}
	accounts, err := q.store.ListHiveAccounts(q.ctx, provider.ProviderCodex)
	if err != nil {
		return
	}
	cached, err := q.store.CodexCatalogs(q.ctx)
	if err != nil {
		return
	}
	if cfg.Model == "" {
		cfg.Model = mergeQualityCatalog(accounts, cached).DefaultModel
	}
	states, err := q.store.QualitySummaries(q.ctx)
	if err != nil {
		return
	}
	bases, err := q.store.QualityBaselines(q.ctx)
	if err != nil {
		return
	}
	remaining, err := q.store.QualityBudget(q.ctx, now, cfg.Daily)
	if err != nil || remaining <= 0 {
		return
	}
	// Oldest due accounts first, so a small daily budget rotates through the pool.
	slices.SortStableFunc(accounts, func(a, b store.HiveAccount) int {
		x, y := states[a.ID].Attempt, states[b.ID].Attempt
		if x == nil && y == nil {
			return 0
		}
		if x == nil {
			return -1
		}
		if y == nil {
			return 1
		}
		return x.Compare(*y)
	})
	for _, a := range accounts {
		s := states[a.ID]
		p, hours := cfg.profile("quick"), cfg.Hours
		if s.Held() && s.Confirmation != nil {
			p, hours = *s.Confirmation, cfg.RecoveryHours
		} else if s.Status == quality.Suspect || s.Mismatches > 0 && s.Status != quality.Healthy {
			p, hours = cfg.profile("full"), cfg.RecoveryHours
			if s.ReviewProfile != nil {
				p = *s.ReviewProfile
			}
		}
		if s.Attempt != nil && now.Sub(*s.Attempt) < time.Duration(hours)*time.Hour {
			continue
		}
		if !supportsProbe(a, p, cached[a.ID]) {
			continue
		}
		// With only a full calibration available, inspect against that profile.
		calibrated := func(p quality.Profile) bool {
			return slices.ContainsFunc(bases, func(b quality.Baseline) bool { return b.Profile == p && b.Group == a.GroupID })
		}
		if p.Mode == "quick" && !calibrated(p) && calibrated(cfg.profile("full")) {
			p.Mode = "full"
		}
		if q.enqueue(a.ID, p, "auto") {
			remaining--
			if remaining == 0 {
				return
			}
		}
	}
}

var errInvalidSettings = errors.New("invalid quality settings")

// Apply only the controls the administrator changed. A pause toggle must
// neither copy a manual selection nor cancel a running inspection.
func (q *qualityService) updateSettings(ctx context.Context, raw json.RawMessage) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	next := q.settings
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if len(raw) == 0 || raw[0] != '{' || dec.Decode(&next) != nil || !next.valid() {
		return errInvalidSettings
	}
	b, _ := json.Marshal(next)
	if err := q.store.UpsertSetting(ctx, settingsKey, string(b), "admin"); err != nil {
		return err
	}
	prev := q.settings
	q.settings = next
	if prev.Auto && !next.Auto || prev.Model != next.Model || prev.Effort != next.Effort {
		for id, j := range q.jobs {
			if j.Source == "auto" {
				q.cancelLocked(id)
			}
		}
	}
	return nil
}

func (q *qualityService) handle(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	failed := func() { writeJSON(w, 500, map[string]string{"error": "账号质量数据读写失败"}) }
	invalid := func() {
		writeJSON(w, 400, map[string]string{"error": "请检查 Codex 账号、检测参数和基线分数"})
	}
	if r.Method == http.MethodGet {
		if id := r.URL.Query().Get("account_id"); id != "" {
			history, err := q.store.QualityHistory(ctx, id)
			if err != nil {
				failed()
				return
			}
			writeJSON(w, 200, map[string]any{"runs": history})
			return
		}
		snap, err := q.snapshot(ctx)
		if err != nil {
			failed()
			return
		}
		if r.URL.Query().Get("progress") != "1" {
			models := q.availableModels(ctx)
			snap.Models = models.Models
			snap.DefaultModel = models.DefaultModel
			if !snap.CustomSettings {
				snap.Settings.Model = snap.DefaultModel
			}
		}
		writeJSON(w, 200, snap)
		return
	}
	if r.Method != http.MethodPost {
		w.WriteHeader(405)
		return
	}
	var req struct {
		Action   string          `json:"action"`
		Account  string          `json:"account_id"`
		Accounts []string        `json:"accounts"`
		All      bool            `json:"all"`
		RunID    int64           `json:"run_id"`
		Settings json.RawMessage `json:"settings"`
		Mode     string          `json:"mode"`
		Model    string          `json:"model"`
		Effort   string          `json:"effort"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil {
		invalid()
		return
	}
	switch req.Action {
	case "settings":
		err := q.updateSettings(ctx, req.Settings)
		if errors.Is(err, errInvalidSettings) {
			invalid()
			return
		}
		if err != nil {
			failed()
			return
		}
	case "run":
		p := qualitySettings{Model: req.Model, Effort: req.Effort}.profile(req.Mode)
		if !p.Valid() || req.All == (len(req.Accounts) > 0) {
			invalid()
			return
		}
		accounts, err := q.store.ListHiveAccounts(ctx, provider.ProviderCodex)
		if err != nil {
			failed()
			return
		}
		cached, err := q.store.CodexCatalogs(ctx)
		if err != nil {
			failed()
			return
		}
		byID := map[string]store.HiveAccount{}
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
			if !supportsProbe(byID[id], p, cached[id]) || !q.enqueue(id, p, "manual") {
				skipped = append(skipped, id)
			} else {
				started = append(started, id)
			}
		}
		writeJSON(w, 202, map[string]any{"queued": started, "skipped": skipped})
		return
	case "clear", "baseline", "cancel":
		a, err := q.store.GetHiveAccount(ctx, req.Account)
		if err != nil || a.Provider != provider.ProviderCodex {
			invalid()
			return
		}
		switch req.Action {
		case "clear":
			q.mu.Lock()
			if q.jobs[a.ID] != nil {
				q.mu.Unlock()
				writeJSON(w, 409, map[string]string{"error": "请先结束检测"})
				return
			}
			err = q.store.ClearQuality(ctx, a.ID)
			q.mu.Unlock()
			if err != nil {
				failed()
				return
			}
		case "baseline":
			if q.store.Calibrate(ctx, a.ID, req.RunID) != nil {
				invalid()
				return
			}
		case "cancel":
			q.mu.Lock()
			q.cancelLocked(a.ID)
			q.mu.Unlock()
		}
	default:
		invalid()
		return
	}
	q.load.Signal()
	q.notify()
	writeJSON(w, 200, map[string]bool{"ok": true})
}
