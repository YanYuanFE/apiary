package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/gateway"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/quality"
	"github.com/apiary-dev/apiary/internal/store"
)

func TestQualityAdminPinnedWorker(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	dir, err := os.MkdirTemp("/tmp", "quality-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	db, err := store.Open(ctx, filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, id := range []string{"chosen", "other", "grok"} {
		ident, _ := identity.Generate(1, "UTC", "en_US.UTF-8")
		a := store.HiveAccount{ID: id, Provider: provider.ProviderCodex, Status: hive.StatusReady}
		if id == "grok" {
			a.Provider = provider.ProviderGrok
		}
		if err := db.CreateHiveAccount(ctx, a, ident, "test"); err != nil {
			t.Fatal(err)
		}
	}
	socket := filepath.Join(dir, "sock")
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	var turns atomic.Int32
	var fail, regroup, quota atomic.Bool
	fail.Store(true)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			return
		}
		if r.URL.Path != "/v1/responses" || r.Header.Get("X-Magpie-Account") != "" {
			t.Error("misrouted")
		}
		var body struct {
			Input []map[string]any
			Model string
		}
		if json.NewDecoder(r.Body).Decode(&body) != nil || body.Model != "gpt-5.4" {
			t.Error("invalid body")
		}
		turns.Add(1)
		if quota.Swap(false) {
			w.Header().Set("X-Apiary-Quota", `{"quota_5h_used_pct":100}`)
		}
		if regroup.Swap(false) {
			if err := db.UpdateHiveGroup(ctx, "chosen", "new", "admin"); err != nil {
				t.Error(err)
			}
		}
		if len(body.Input) == 1 {
			fmt.Fprint(w, `{"status":"completed","output":[{"type":"function_call","name":"submit_answer","call_id":"a","arguments":"{}"}],"usage":{"input_tokens":2,"output_tokens":3}}`)
			return
		}
		if fail.Load() {
			http.Error(w, "sensitive detail", 503)
			return
		}
		fmt.Fprint(w, `{"status":"completed","output":[{"type":"message","content":"ok"}],"usage":{"input_tokens":2,"output_tokens":3}}`)
	})}
	go srv.Serve(listener)
	defer srv.Close()
	svc := &qualityService{ctx: ctx, store: db, dir: dir, load: gateway.NewPodLoadTracker(), lock: func(string) func() { return func() {} }, start: func(_ context.Context, id string) (string, bool, error) {
		if id != "chosen" {
			t.Errorf("fell back to %s", id)
		}
		return socket, false, nil
	}}
	mux := http.NewServeMux()
	if err := svc.register(mux); err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); svc.wg.Wait() }()
	post := func(data string, code int) {
		t.Helper()
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", "/api/v1/codex/quality", strings.NewReader(data)))
		if w.Code != code {
			t.Fatalf("%d %s", w.Code, w.Body.String())
		}
	}
	run := `{"action":"run","accounts":["chosen"],"mode":"quick","model":"gpt-5.4","effort":"high"}`
	post(strings.Replace(run, "chosen", "grok", 1), 400)
	post(strings.Replace(run, "chosen", `chosen","other","unknown`, 1), 400)
	wait := func() []quality.Run {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			svc.mu.Lock()
			n := len(svc.jobs)
			svc.mu.Unlock()
			if n == 0 {
				list, err := db.QualityHistory(ctx, "chosen")
				if err != nil {
					t.Fatal(err)
				}
				return list
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("timeout")
		return nil
	}
	svc.inspect(time.Now())
	if svc.config().AutoPause || len(wait()) != 0 {
		t.Fatal("must opt in")
	}
	post(run, 202)
	history := wait()
	if len(history) != 1 || history[0].Error != "http_503" || history[0].Score != nil || turns.Load() != 2 {
		t.Fatalf("invalid failure: %+v", history)
	}
	fail.Store(false)
	post(run, 202)
	history = wait()
	if len(history) != 2 || history[0].Score == nil || *history[0].Score != 0 || turns.Load() != 10 {
		t.Fatalf("wrong run: %+v", history)
	}
	post(`{"action":"settings","settings":{"model":"gpt-5.4","effort":"high","auto":true,"auto_pause":true,"daily":1,"hours":12,"recovery_hours":6}}`, 200)
	if !svc.config().Auto || !svc.config().AutoPause {
		t.Fatal("settings")
	}
	if !svc.enqueue("chosen", svc.config().profile("full"), "auto") {
		t.Fatal("enqueue")
	}
	if svc.enqueue("chosen", svc.config().profile("deep"), "manual") {
		t.Fatal("duplicate")
	}
	history = wait()
	if len(history) != 3 || history[0].Mode != "full" || history[0].Source != "auto" {
		t.Fatal("full")
	}
	svc.inspect(time.Now())
	if len(wait()) != 3 {
		t.Fatal("budget exceeded")
	}
	quota.Store(true)
	n := turns.Load()
	post(run, 202)
	history = wait()
	if turns.Load() != n+1 || history[0].Score != nil || history[0].Error != "account_changed" {
		t.Fatal("exhausted quota", history[0])
	}
	if err := db.UpdateHiveQuotaSnapshot(ctx, "chosen", 0, 0, "", ""); err != nil {
		t.Fatal(err)
	}
	regroup.Store(true)
	before := turns.Load()
	post(run, 202)
	history = wait()
	if turns.Load() != before+1 || history[0].Score != nil || history[0].Error != "account_changed" || history[0].Group != "" {
		t.Fatal("cross-group scoring", history[0])
	}
	if other, err := db.QualityHistory(ctx, "other"); err != nil || len(other) > 0 {
		t.Fatal("cross-account")
	}
}
func TestSubscriptionIdentity(t *testing.T) {
	a := &codexbridge.Credentials{AccountID: "one", Email: "a@example.com"}
	b := &codexbridge.Credentials{AccountID: "two", Email: a.Email}
	if sameSubscription(a, b) || sameSubscription(a, &codexbridge.Credentials{}) || !sameSubscription(a, a) {
		t.Fatal("identity")
	}
}

func TestQualityPeriodicChecks(t *testing.T) {
	ctx := t.Context()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "auto.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	cfg := qualitySettings{Auto: true, Daily: 8, Hours: 24, RecoveryHours: 6, Model: "gpt-5.4", Effort: "high"}
	// Hold both slots to inspect the schedule without starting real I/O.
	q := &qualityService{ctx: ctx, store: db, settings: cfg, running: 2, jobs: map[string]*qualityJob{}}
	now := time.Now().UTC()
	for _, id := range []string{"base", "low", "hold", "pass", "unseen", "paused", "exhausted"} {
		a := store.HiveAccount{ID: id, Status: hive.StatusReady, Provider: provider.ProviderCodex}
		if id == "paused" {
			a.Status = hive.StatusPaused
		}
		ident, _ := identity.Generate(1, "UTC", "en_US.UTF-8")
		if err := db.CreateHiveAccount(ctx, a, ident, "admin"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.UpdateHiveQuotaSnapshot(ctx, "exhausted", 0, 100, "", ""); err != nil {
		t.Fatal(err)
	}
	save := func(id, mode string, score float64) int64 {
		r := quality.Run{Profile: cfg.profile(mode), Account: id, Score: &score, Finished: now}
		if err := db.SaveQualityRun(ctx, &r); err != nil {
			t.Fatal(err)
		}
		return r.ID
	}
	for _, mode := range []string{"quick", "full"} {
		if err := db.Calibrate(ctx, "base", save("base", mode, 90)); err != nil {
			t.Fatal(err)
		}
	}
	save("low", "quick", 60)
	save("hold", "full", 30)
	save("hold", "full", 30)
	save("pass", "quick", 90)
	q.inspect(now.Add(time.Hour))
	if len(q.jobs) != 1 || q.jobs["unseen"] == nil || q.jobs["unseen"].Mode != "quick" {
		t.Fatalf("initial: %+v", q.jobs)
	}
	q.settings.Model = "gpt-5.5"
	q.inspect(now.Add(7 * time.Hour))
	if len(q.jobs) != 3 {
		t.Fatalf("due: %v", q.jobs)
	}
	for _, id := range []string{"low", "hold"} {
		if j := q.jobs[id]; j == nil || j.Mode != "full" || j.Model != "gpt-5.4" {
			t.Fatalf("lost original profile: %+v", j)
		}
	}
	q.cancelLocked("unseen")
	if len(q.pending) != 2 {
		t.Fatal("cancel queued")
	}
}

func TestSubscriptionRollbackAndRecovery(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	db, err := store.Open(ctx, filepath.Join(dir, "swap.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ident, _ := identity.Generate(1, "UTC", "en_US.UTF-8")
	a := store.HiveAccount{ID: "a", Provider: provider.ProviderCodex, Status: hive.StatusReady}
	if err := db.CreateHiveAccount(ctx, a, ident, "admin"); err != nil {
		t.Fatal(err)
	}
	cred := func(id string) error {
		return codexbridge.SaveCredentials(dir, &codexbridge.Credentials{AccountID: id, AccessToken: "mock"})
	}
	if err := cred("old"); err != nil {
		t.Fatal(err)
	}
	score := 90.
	r := quality.Run{Account: a.ID, Profile: quality.Profile{Bank: quality.Bank, Model: "gpt-5.4", Mode: "full", Effort: "high"}, Finished: time.Now(), Score: &score}
	if err := db.SaveQualityRun(ctx, &r); err != nil {
		t.Fatal(err)
	}
	if err := db.Calibrate(ctx, a.ID, r.ID); err != nil {
		t.Fatal(err)
	}
	if err := replaceSubscription(ctx, db, a.ID, dir, func() error { return os.ErrPermission }); err == nil {
		t.Fatal("expected file failure")
	}
	auth := codexbridge.AuthFilePath(dir)
	check := func(id string, n int) {
		t.Helper()
		c, err := codexbridge.LoadCredentials(dir)
		if err != nil || c.AccountID != id {
			t.Fatal("changed credentials")
		}
		if _, err := os.Stat(auth + ".apiary-quality-swap"); !os.IsNotExist(err) {
			t.Fatal("backup retained")
		}
		hist, err := db.QualityHistory(ctx, a.ID)
		if err != nil || len(hist) != n {
			t.Fatal("wrong history after credential change", err)
		}
		bases, err := db.QualityBaselines(ctx)
		if err != nil || len(bases) != n {
			t.Fatal("wrong baselines", err)
		}
	}
	check("old", 1)
	// End the database transaction after the file rename but before Commit.
	failed, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := replaceSubscription(failed, db, a.ID, dir, func() error {
		if err := cred("new"); err != nil {
			return err
		}
		cancel()
		return nil
	}); err == nil {
		t.Fatal("unexpected commit")
	}
	check("old", 1)
	for _, switched := range []bool{false, true} {
		if err := os.Link(auth, auth+".apiary-quality-swap"); err != nil {
			t.Fatal(err)
		}
		if switched {
			if err := cred("new"); err != nil {
				t.Fatal(err)
			}
		}
		if err := recoverSubscription(ctx, db, a.ID, dir); err != nil {
			t.Fatal(err)
		}
		if switched {
			check("new", 0)
		} else {
			check("old", 1)
		}
	}
}

func TestQualityModelsAndLatestDefault(t *testing.T) {
	live := []provider.ModelOption{
		{ID: "gpt-reserve", Name: "GPT-Reserve"},
		{ID: "gpt-6-luna", Name: "GPT-6-Luna"},
		{ID: "gpt-5.6-terra", Name: "GPT-5.6-Terra"},
		{ID: "gpt-5.6-luna", Name: "GPT-5.6-Luna"},
		{ID: "codex-auto-review", Name: "Codex Auto Review"},
	}
	if got := pickLatestCodexModel(live); got != "gpt-6-luna" {
		t.Fatalf("pickLatestCodexModel(live)=%q, want gpt-6-luna", got)
	}
	if got := pickLatestCodexModel(provider.BuiltinModels(provider.ProviderCodex)); got != "gpt-5.4" {
		t.Fatalf("pickLatestCodexModel(builtin)=%q, want gpt-5.4", got)
	}
	if got := pickLatestCodexModel([]provider.ModelOption{
		{ID: "gpt-6.1-mini", Name: "GPT-6.1 Mini"},
		{ID: "gpt-6.1-sol", Name: "GPT-6.1 Sol"},
		{ID: "gpt-6-luna", Name: "GPT-6 Luna"},
	}); got != "gpt-6.1-sol" {
		t.Fatalf("pickLatestCodexModel(6.1)=%q, want gpt-6.1-sol", got)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "quality-models.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	svc := &qualityService{
		ctx:   ctx,
		store: db,
		load:  gateway.NewPodLoadTracker(),
		models: func(context.Context) qualityModelList {
			return mergeQualityCatalog([]store.HiveAccount{{ID: "live", Status: hive.StatusReady}},
				map[string]store.CodexCatalog{"live": {Models: live, Refreshed: time.Now()}})
		},
	}
	mux := http.NewServeMux()
	if err := svc.register(mux); err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); svc.wg.Wait() }()

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/codex/quality", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var snap struct {
		DefaultModel string                 `json:"default_model"`
		Settings     qualitySettings        `json:"settings"`
		Models       []provider.ModelOption `json:"models"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatal(err)
	}
	if snap.DefaultModel != "gpt-6-luna" || snap.Settings.Model != "gpt-6-luna" {
		t.Fatalf("unexpected default/settings model: %+v", snap)
	}
	if len(snap.Models) != len(live) || snap.Models[0].ID != "gpt-6-luna" {
		t.Fatalf("expected latest model first in sorted list, got %+v", snap.Models)
	}
}
