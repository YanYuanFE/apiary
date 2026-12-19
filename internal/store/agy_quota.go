package store

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

// Store per-pool windows alongside the existing quota:<pool> hard stops.
// The account summary reports the least-used pool for each period separately.
func mergeAgyWindows(limits map[string]string, rep *provider.UsageReport, now time.Time) provider.PoolQuota {
	pools := make(map[string]provider.PoolQuota)
	if rep.UsageScope == "partial" {
		if json.Unmarshal([]byte(limits[provider.PoolQuotaMetadata]), &pools) != nil || pools == nil {
			pools = make(map[string]provider.PoolQuota)
		}
	}
	type period struct{ pool, key string }
	seen := make(map[period]bool)
	touched := make(map[string]bool)
	for _, w := range rep.Windows {
		name := strings.TrimSpace(w.Pool)
		if name == "" {
			name = strings.TrimSpace(w.Name)
		}
		if name == "" {
			name = w.Key
		}
		if name == "" {
			continue
		}
		reset, _ := time.Parse(time.RFC3339, w.ResetsAt)
		if reset.IsZero() && w.Utilization >= 100 {
			reset = now.Add(30 * time.Minute)
		}
		if rep.UsageScope == "partial" {
			name = provider.ResolvePool(name, pools)
		}
		q := pools[name]
		var used *float64
		var at *time.Time
		switch w.Key {
		case "5h":
			used, at = &q.Used5h, &q.Reset5h
		case "7d":
			used, at = &q.Used7d, &q.Reset7d
		default:
			// An exhaustion notice may omit its cadence. It cannot update either window.
			if w.Utilization >= 100 {
				limits["quota:"+name] = reset.Format(time.RFC3339)
			}
			continue
		}
		k := period{name, w.Key}
		if !seen[k] || w.Utilization > *used || w.Utilization == *used && reset.After(*at) {
			*used, *at = w.Utilization, reset
		}
		pools[name] = q
		seen[k], touched[name] = true, true
	}
	var summary provider.PoolQuota
	var has5, has7 bool
	for name := range touched {
		q := pools[name]
		var until time.Time
		if q.Used5h >= 100 {
			until = q.Reset5h
		}
		if q.Used7d >= 100 && q.Reset7d.After(until) {
			until = q.Reset7d
		}
		if until.After(now) {
			limits["quota:"+name] = until.Format(time.RFC3339)
		} else if rep.UsageScope != "partial" {
			delete(limits, "quota:"+name)
		}
		if seen[period{name, "5h"}] && (!has5 || q.Used5h < summary.Used5h || q.Used5h == summary.Used5h && q.Reset5h.Before(summary.Reset5h)) {
			summary.Used5h, summary.Reset5h, has5 = q.Used5h, q.Reset5h, true
		}
		if seen[period{name, "7d"}] && (!has7 || q.Used7d < summary.Used7d || q.Used7d == summary.Used7d && q.Reset7d.Before(summary.Reset7d)) {
			summary.Used7d, summary.Reset7d, has7 = q.Used7d, q.Reset7d, true
		}
	}
	if len(touched) > 0 {
		if b, err := json.Marshal(pools); err == nil {
			limits[provider.PoolQuotaMetadata] = string(b)
		}
	}
	return summary
}
