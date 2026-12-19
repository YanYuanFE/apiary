package store

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
)

func TestAgySeparateQuotaWindows(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	id, err := identity.Generate(1, "America/Los_Angeles", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	err = s.CreateHiveAccount(ctx, HiveAccount{ID: "agy", Provider: provider.ProviderAgy, Label: "mock", Status: hive.StatusReady}, id, "admin")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	short, long := now.Add(time.Hour).Format(time.RFC3339), now.Add(140*time.Hour).Format(time.RFC3339)
	rep := &provider.UsageReport{UsageScope: "full", Quota5hUsedPct: 80, Quota7dUsedPct: 10, Reset5hAt: short, Reset7dAt: long, Windows: []provider.UsageWindow{{Pool: "Gemini", Key: "5h", Utilization: 80, ResetsAt: short}, {Pool: "Gemini", Key: "7d", Utilization: 10, ResetsAt: long}}}
	if err := s.MergeHiveQuotaReport(ctx, "agy", provider.ProviderAgy, rep); err != nil {
		t.Fatal(err)
	}
	a, err := s.GetHiveAccount(ctx, "agy")
	if err != nil {
		t.Fatal(err)
	}
	if a.Quota5hUsedPct != 80 || a.Quota7dUsedPct != 10 || a.Reset5hAt != short || a.Reset7dAt != long {
		t.Fatal(a)
	}
	rep.Windows = append(rep.Windows, provider.UsageWindow{Pool: "Claude & GPT", Key: "5h", Utilization: 100, ResetsAt: short})
	limits := map[string]string{}
	mergeAgyWindows(limits, rep, now)
	if limits["quota:Claude & GPT"] != short || limits["quota:Gemini"] != "" {
		t.Fatal(limits)
	}
	mergeAgyWindows(limits, &provider.UsageReport{UsageScope: "partial", Windows: []provider.UsageWindow{{Pool: "Gemini", Key: "7d", Utilization: 40, ResetsAt: long}}}, now)
	var pools map[string]provider.PoolQuota
	if json.Unmarshal([]byte(limits[provider.PoolQuotaMetadata]), &pools) != nil || pools["Gemini"].Used5h != 80 || pools["Gemini"].Used7d != 40 || pools["Claude & GPT"].Used5h != 100 {
		t.Fatal(limits)
	}
}

func TestArgonExhaustionFollowsAccountBuckets(t *testing.T) {
	for _, dedicated := range []bool{false, true} {
		limits := map[string]string{provider.PoolQuotaMetadata: `{"Gemini":{}}`}
		pool := "Gemini"
		if dedicated {
			pool = "Gemini 4 Argon"
			limits[provider.PoolQuotaMetadata] = `{"Gemini":{},"Gemini 4 Argon":{}}`
		}
		mergeAgyWindows(limits, &provider.UsageReport{UsageScope: "partial", Windows: []provider.UsageWindow{{Pool: "Gemini 4 Argon", Utilization: 100}}}, time.Now())
		if limits["quota:"+pool] == "" || dedicated && limits["quota:Gemini"] != "" {
			t.Fatal(limits)
		}
	}
}
