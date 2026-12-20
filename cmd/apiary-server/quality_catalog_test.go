package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/gateway"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/quality"
	"github.com/apiary-dev/apiary/internal/store"
)

func testProbeCatalog(t *testing.T, ids ...string) *modelCatalog {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "apiary-catalog-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	st, err := store.Open(t.Context(), filepath.Join(dir, "db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	for _, id := range ids {
		ident, err := identity.Generate(1, "UTC", "en_US.UTF-8")
		if err != nil {
			t.Fatal(err)
		}
		a := store.HiveAccount{ID: id, Provider: provider.ProviderCodex, Status: hive.StatusReady}
		if err := st.CreateHiveAccount(t.Context(), a, ident, "admin"); err != nil {
			t.Fatal(err)
		}
	}
	return &modelCatalog{store: st, dir: dir, running: func(string) bool { return true }, rejected: func(ctx context.Context, a store.HiveAccount, h http.Header) {
		workerRejection(a, dir, h).expire(ctx, st, newAccountCooldownTracker(), "test", "{}")
	}}
}

func TestProbeCatalogMergeRotateAndReplace(t *testing.T) {
	ctx := t.Context()
	c := testProbeCatalog(t, "free", "pro", "off")
	st := c.store
	if err := st.TransitionHiveStatus(ctx, "off", hive.StatusPaused, "test", "{}"); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	var fail atomic.Bool
	for _, id := range []string{"free", "pro", "off"} {
		path := claudebridge.WorkerSocketPath(c.dir, id)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		srv := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" {
				return
			}
			calls.Add(1)
			if fail.Load() {
				w.WriteHeader(503)
				return
			}
			if id == "free" {
				fmt.Fprint(w, `{"models":[{"id":"gpt-5","efforts":["low"]}]}`)
				return
			}
			fmt.Fprint(w, `{"models":[{"id":"gpt-5","efforts":["high"]},{"id":"gpt-6"}]}`)
		})}
		go srv.Serve(ln)
		t.Cleanup(func() { srv.Close() })
	}
	c.refresh(ctx)
	c.refresh(ctx)
	models := c.models(ctx).Models
	if calls.Load() != 2 || len(models) != 2 || models[0].ID != "gpt-6" || !slices.Contains(models[1].Efforts, "high") || !slices.Contains(models[1].Efforts, "low") {
		t.Fatal(calls.Load(), models)
	}
	a, _ := st.GetHiveAccount(ctx, "free")
	cached, err := st.CodexCatalogs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if supportsProbe(*a, quality.Profile{Model: "gpt-5", Effort: "high"}, cached["free"]) || supportsProbe(*a, quality.Profile{Model: "gpt-6"}, cached["free"]) || !supportsProbe(*a, quality.Profile{Model: "gpt-5", Effort: "low"}, cached["free"]) {
		t.Fatal("lost per-account entitlements")
	}
	// Two stale lists, exactly one attempt. A failed read retains the old list.
	for _, id := range []string{"pro", "free"} {
		if err := st.ReplaceCodexSubscription(ctx, id, func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		at := time.Now().Add(-25 * time.Hour)
		if err := st.BeginCodexCatalog(ctx, id, at); err != nil {
			t.Fatal(err)
		}
		if err := st.SaveCodexCatalog(ctx, id, at, cached[id].Models); err != nil {
			t.Fatal(err)
		}
	}
	fail.Store(true)
	c.refresh(ctx)
	if calls.Load() != 3 || len(c.models(ctx).Models) != 2 {
		t.Fatal(calls.Load(), c.models(ctx))
	}
	old := time.Now()
	if err := st.BeginCodexCatalog(ctx, "pro", old); err != nil {
		t.Fatal(err)
	}
	if err := st.ReplaceCodexSubscription(ctx, "pro", func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveCodexCatalog(ctx, "pro", old, cached["pro"].Models); err != nil {
		t.Fatal(err)
	}
	if got := c.models(ctx).Models; len(got) != 1 || got[0].ID != "gpt-5" {
		t.Fatal(got)
	}
}

func TestCatalogWorkerVerdict(t *testing.T) {
	ctx := t.Context()
	c := testProbeCatalog(t, "codex")
	var refused atomic.Bool
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(401)
		if refused.Load() {
			io.WriteString(w, `{"error":{"code":"token_expired"}}`)
		} else {
			io.WriteString(w, `{"error":{"code":"unauthorized"}}`)
		}
	}))
	defer up.Close()
	if err := codexbridge.SaveCredentials(c.dir, &codexbridge.Credentials{AccessToken: "local"}); err != nil {
		t.Fatal(err)
	}
	worker := codexbridge.NewWorkerHandler(codexbridge.Config{VolumeDir: c.dir, HTTPClient: up.Client(), CodexBaseURL: up.URL})
	defer worker.Close()
	mux := http.NewServeMux()
	worker.Register(mux)
	path := filepath.Join(c.dir, "test.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	srv := http.Server{Handler: mux}
	go srv.Serve(ln)
	defer srv.Close()
	for _, want := range []hive.Status{hive.StatusReady, hive.StatusAuthExpired} {
		a, _ := c.store.GetHiveAccount(ctx, "codex")
		_, status, err := c.read(ctx, *a, path, false, time.Second)
		got, _ := c.store.GetHiveAccount(ctx, "codex")
		if status != 401 || err != nil || got.Status != want {
			t.Fatal(status, err, got.Status, want)
		}
		refused.Store(true)
	}
}

func TestQualityProgressIndependentOfDiscovery(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	c := testProbeCatalog(t, "a")
	var modelReads atomic.Int32
	q := &qualityService{store: c.store, ctx: ctx, load: gateway.NewPodLoadTracker(), models: func(context.Context) qualityModelList { modelReads.Add(1); return qualityModelList{} }}
	mux := http.NewServeMux()
	if err := q.register(mux); err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); q.wg.Wait() }()
	post := func(s string, want int) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", "/api/v1/codex/quality", strings.NewReader(`{"action":"settings","settings":`+s+"}")))
		if w.Code != want {
			t.Fatal(w.Code, w.Body)
		}
	}
	post(`{"model":"gpt-5","effort":"medium","auto":true,"hours":16,"daily":5}`, 200)
	q.jobs["a"] = &qualityJob{Account: "a", Source: "auto", Done: 1, Total: 4}
	post(`{"auto_pause":true}`, 200)
	post(`{"hours":0}`, 400)
	post(`{"daily":1001}`, 400)
	post(`{"unknown":42}`, 400)
	if cfg := q.config(); cfg.Model != "gpt-5" || cfg.Effort != "medium" || !cfg.AutoPause || cfg.Hours != 16 || cfg.Daily != 5 || q.jobs["a"] == nil {
		t.Fatal(cfg)
	}
	server := httptest.NewServer(mux)
	defer server.Close()
	cl := server.Client()
	cl.Timeout = 4 * time.Second
	r, err := cl.Get(server.URL + "/api/v1/codex/quality/events")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	scan := bufio.NewScanner(r.Body)
	check := func(done int) {
		t.Helper()
		for scan.Scan() {
			if data, ok := strings.CutPrefix(scan.Text(), "data: "); ok {
				var snap qualitySnapshot
				if err := json.Unmarshal([]byte(data), &snap); err != nil || snap.Jobs["a"].Done != done {
					t.Fatal(data, err)
				}
				return
			}
		}
		t.Fatal("missing SSE snapshot", scan.Err())
	}
	check(1)
	q.mu.Lock()
	q.jobs["a"].Done = 3
	q.mu.Unlock()
	q.notify()
	check(3)
	post(`{"auto":false}`, 200)
	check(0)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/codex/quality?progress=1", nil))
	if w.Code != 200 || modelReads.Load() != 0 {
		t.Fatal(w.Code, modelReads.Load())
	}
}

func TestCatalogRotatesFailedWorkersAndIgnoresStaleEfforts(t *testing.T) {
	ctx := t.Context()
	c := testProbeCatalog(t, "slow", "new")
	a, _ := c.store.GetHiveAccount(ctx, "slow")
	b, _ := c.store.GetHiveAccount(ctx, "new")
	_, _, err := c.read(ctx, *a, filepath.Join(c.dir, "missing.sock"), false, time.Millisecond)
	got, readErr := c.store.CodexCatalogFor(ctx, a.ID)
	if err == nil || readErr != nil || time.Since(got.Attempted) >= time.Minute {
		t.Fatal("missing attempt after failed health check", got, err, readErr)
	}
	got.Attempted = time.Now().Add(-2 * time.Minute)
	pending := c.due([]store.HiveAccount{*a, *b}, map[string]store.CodexCatalog{a.ID: got})
	if len(pending) != 2 || pending[0].ID != b.ID {
		t.Fatalf("untried worker blocked by retry: %v", pending)
	}
	save := func(id string, at time.Time, effort string) {
		t.Helper()
		if err := c.store.BeginCodexCatalog(ctx, id, at); err != nil {
			t.Fatal(err)
		}
		if err := c.store.SaveCodexCatalog(ctx, id, at, []provider.ModelOption{{ID: "gpt-5", Efforts: []string{effort}}}); err != nil {
			t.Fatal(err)
		}
	}
	save(b.ID, time.Now().Add(-25*time.Hour), "low")
	if got := c.models(ctx).Models; len(got) != 1 || len(got[0].Efforts) != 0 {
		t.Fatal(got)
	}
	save(a.ID, time.Now(), "high")
	if got := c.models(ctx).Models; len(got) != 1 || !slices.Equal(got[0].Efforts, []string{"high"}) {
		t.Fatal(got)
	}
}

func TestQualityFirstToggleKeepsDiscovery(t *testing.T) {
	c := testProbeCatalog(t, "a")
	for _, model := range []string{"gpt-6", "gpt-7"} {
		ctx, cancel := context.WithCancel(t.Context())
		q := &qualityService{store: c.store, ctx: ctx, models: func(context.Context) qualityModelList {
			return qualityModelList{Models: []provider.ModelOption{{ID: model}}, DefaultModel: model}
		}}
		mux := http.NewServeMux()
		if err := q.register(mux); err != nil {
			cancel()
			t.Fatal(err)
		}
		if !q.config().AutoPause {
			if err := q.updateSettings(ctx, []byte(`{"auto_pause":true}`)); err != nil {
				cancel()
				t.Fatal(err)
			}
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/codex/quality", nil))
		var snap qualitySnapshot
		cancel()
		q.wg.Wait()
		if err := json.Unmarshal(w.Body.Bytes(), &snap); err != nil || w.Code != 200 || !snap.Settings.AutoPause || snap.CustomSettings || snap.Settings.Model != model || q.config().Model != "" {
			t.Fatal(w.Body.String(), err)
		}
	}
}

func TestStaleModelIsVisibleButNotScheduled(t *testing.T) {
	ctx := t.Context()
	c := testProbeCatalog(t, "stale", "live")
	now := time.Now()
	for _, item := range []struct {
		id, model string
		at        time.Time
	}{
		{"stale", "gpt-7", now.Add(-25 * time.Hour)},
		{"live", "gpt-6", now},
	} {
		if err := c.store.BeginCodexCatalog(ctx, item.id, item.at); err != nil {
			t.Fatal(err)
		}
		if err := c.store.SaveCodexCatalog(ctx, item.id, item.at, []provider.ModelOption{{ID: item.model}}); err != nil {
			t.Fatal(err)
		}
	}
	q := &qualityService{store: c.store, ctx: ctx, models: c.models, settings: qualitySettings{Auto: true, Hours: 24, RecoveryHours: 6, Daily: 8, Effort: "high"}, running: 2, jobs: map[string]*qualityJob{}}
	for _, handler := range []http.HandlerFunc{q.handle, q.handleModels} {
		w := httptest.NewRecorder()
		handler(w, httptest.NewRequest("GET", "/api/v1/codex/quality", nil))
		var got qualityModelList
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.DefaultModel != "gpt-6" || len(got.Models) != 2 || got.Models[0].ID != "gpt-7" {
			t.Fatal(err, w.Body)
		}
	}
	q.inspect(now)
	if j := q.jobs["live"]; j == nil || j.Model != "gpt-6" {
		t.Fatal(q.jobs)
	}
}
