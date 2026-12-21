package main

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/quality"
	"github.com/apiary-dev/apiary/internal/store"
)

const catalogAge = 24 * time.Hour

type workerModels struct {
	Models    []provider.ModelOption `json:"models"`
	Source    string                 `json:"source"`
	Error     string                 `json:"error"`
	ErrorCode string                 `json:"error_code"`
}

// Both manual discovery and scheduled catalog updates must process the
// private credential verdict before interpreting the model list.
type modelCatalog struct {
	store      *store.Store
	dir        string
	running    func(string) bool
	socketPath func(string) string
	rejected   func(context.Context, store.HiveAccount, http.Header)
	refreshing sync.Mutex
}

func (c *modelCatalog) read(ctx context.Context, a store.HiveAccount, path string, force bool, waitLimit time.Duration) (workerModels, int, error) {
	var result workerModels
	at := time.Now()
	cache := a.Provider == provider.ProviderCodex
	if cache {
		if err := c.store.BeginCodexCatalog(ctx, a.ID, at); err != nil {
			log.Printf("begin model refresh %s: %v", a.ID, err)
			cache = false
		}
	}
	client, err := waitForWorkerUnixClientWithWait(ctx, path, 30*time.Second, waitLimit)
	if err != nil {
		return result, 0, err
	}
	url := "http://worker/_internal/models"
	if force {
		url += "?refresh=1"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return result, 0, err
	}
	res, err := client.Do(req)
	if err != nil {
		return result, 0, err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusUnauthorized {
		c.rejected(ctx, a, res.Header)
	}
	err = json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&result)
	if cache && err == nil && res.StatusCode == http.StatusOK && len(result.Models) > 0 {
		if e := c.store.SaveCodexCatalog(ctx, a.ID, at, result.Models); e != nil {
			log.Printf("save model list %s: %v", a.ID, e)
		}
	}
	return result, res.StatusCode, err
}

// Cold accounts are independent. Once a list exists, rotate only the oldest
// due account per pass. Failed reads back off without discarding the list.
func (c *modelCatalog) refresh(ctx context.Context) {
	if !c.refreshing.TryLock() {
		return
	}
	defer c.refreshing.Unlock()
	accounts, err := c.store.ListHiveAccounts(ctx, provider.ProviderCodex)
	if err != nil {
		return
	}
	cached, err := c.store.CodexCatalogs(ctx)
	if err != nil {
		return
	}
	pending := c.due(accounts, cached)
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	slots := make(chan struct{}, 4)
	for _, a := range pending {
		if ctx.Err() != nil {
			break
		}
		select {
		case slots <- struct{}{}:
			wg.Go(func() {
				defer func() { <-slots }()
				path := claudebridge.WorkerSocketPath(c.dir, a.ID)
				if c.socketPath != nil {
					path = c.socketPath(a.ID)
				}
				_, _, _ = c.read(ctx, a, path, false, 500*time.Millisecond)
			})
		case <-ctx.Done():
			wg.Wait()
			return
		}
	}
	wg.Wait()
}

// Put untried accounts first even if earlier Workers exhausted the last
// refresh deadline before this batch could start.
func (c *modelCatalog) due(accounts []store.HiveAccount, cached map[string]store.CodexCatalog) []store.HiveAccount {
	var pending []store.HiveAccount
	var oldest *store.HiveAccount
	for _, a := range accounts {
		item := cached[a.ID]
		if a.Status != hive.StatusReady || time.Since(item.Attempted) < time.Minute || freshCatalog(item) || !c.running(a.ID) {
			continue
		}
		if len(item.Models) == 0 {
			pending = append(pending, a)
		} else if oldest == nil || item.Attempted.Before(cached[oldest.ID].Attempted) {
			oldest = &a
		}
	}
	if oldest != nil {
		pending = append(pending, *oldest)
	}
	slices.SortStableFunc(pending, func(a, b store.HiveAccount) int {
		return cached[a.ID].Attempted.Compare(cached[b.ID].Attempted)
	})
	return pending
}

func freshCatalog(list store.CodexCatalog) bool {
	return len(list.Models) > 0 && time.Since(list.Refreshed) < catalogAge
}

// A stale list may lack a newly released model. It can still populate
// the picker but cannot disqualify an account on its own.
func supportsProbe(a store.HiveAccount, p quality.Profile, cache store.CodexCatalog) bool {
	if !a.CanProbe(p.Model) {
		return false
	}
	if !freshCatalog(cache) {
		return true
	}
	return slices.ContainsFunc(cache.Models, func(m provider.ModelOption) bool {
		return m.ID == p.Model && (len(m.Efforts) == 0 || slices.Contains(m.Efforts, p.Effort))
	})
}

type qualityModelList struct {
	Models       []provider.ModelOption `json:"models"`
	DefaultModel string                 `json:"default_model"`
}

func (c *modelCatalog) models(ctx context.Context) qualityModelList {
	accounts, err := c.store.ListHiveAccounts(ctx, provider.ProviderCodex)
	if err != nil {
		return qualityModelList{}
	}
	cached, err := c.store.CodexCatalogs(ctx)
	if err != nil {
		return qualityModelList{}
	}
	return mergeQualityCatalog(accounts, cached)
}

// Stale entries can help an operator find a previous profile. They must
// never change either the current capabilities or the scheduled default.
func mergeQualityCatalog(accounts []store.HiveAccount, cached map[string]store.CodexCatalog) qualityModelList {
	var models, fallback, stale []provider.ModelOption
	freshIDs := map[string]bool{}
	for _, a := range accounts {
		if a.Status != hive.StatusReady {
			continue
		}
		list := cached[a.ID]
		fresh := freshCatalog(list)
		for _, m := range list.Models {
			if provider.AccountServesModel(a.AllowedModels, nil, m.ID) {
				if fresh {
					models = append(models, m)
					freshIDs[m.ID] = true
				} else {
					m.Efforts = nil
					stale = append(stale, m)
				}
			}
		}
		if fresh {
			continue
		}
		for _, id := range a.AllowedModels {
			id = strings.TrimSpace(id)
			if quality.ValidModel(id) {
				fallback = append(fallback, provider.ModelOption{ID: id, Name: id})
			}
		}
	}
	for _, m := range fallback {
		if !freshIDs[m.ID] {
			models = append(models, m)
		}
	}
	defaultModel := pickLatestCodexModel(models)
	for _, m := range stale {
		if !freshIDs[m.ID] {
			models = append(models, m)
		}
	}
	return qualityModelList{Models: normalizeQualityModels(models), DefaultModel: defaultModel}
}
