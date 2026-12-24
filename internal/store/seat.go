package store

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

// RoutingSeat projects persisted entitlements and quota limits. Live capacity
// and network health are applied by the gateway independently.
func (a HiveAccount) RoutingSeat() scheduler.Seat {
	var r5h, r7d, cdUntil, restrictedUntil time.Time
	if a.Reset5hAt != "" {
		r5h, _ = time.Parse(time.RFC3339, a.Reset5hAt)
	}
	if a.Reset7dAt != "" {
		r7d, _ = time.Parse(time.RFC3339, a.Reset7dAt)
	}
	if a.CooldownUntil != "" {
		cdUntil, _ = time.Parse(time.RFC3339, a.CooldownUntil)
	}
	var famMap, exhaustedPools, unservedModels map[string]time.Time
	var poolQuotas map[string]provider.PoolQuota
	extraUsageEnabled := false
	if a.FamilyLimitsJSON != "" && a.FamilyLimitsJSON != "{}" {
		var rawFam map[string]string
		if json.Unmarshal([]byte(a.FamilyLimitsJSON), &rawFam) == nil && len(rawFam) > 0 {
			for fam, ts := range rawFam {
				if fam == provider.PoolQuotaMetadata {
					_ = json.Unmarshal([]byte(ts), &poolQuotas)
					continue
				}
				if fam == "meta:extra_usage" {
					extraUsageEnabled = ts == "1"
					continue
				}
				if strings.HasPrefix(fam, "meta:") {
					continue
				}
				t, err := time.Parse(time.RFC3339, ts)
				if err != nil {
					continue
				}
				if strings.HasPrefix(fam, "hold:") {
					if t.After(restrictedUntil) {
						restrictedUntil = t
					}
				} else if poolName, isQuota := strings.CutPrefix(fam, "quota:"); isQuota {
					if exhaustedPools == nil {
						exhaustedPools = make(map[string]time.Time)
					}
					exhaustedPools[poolName] = t
				} else if modelName, isUnserved := strings.CutPrefix(fam, "unserved:"); isUnserved {
					if unservedModels == nil {
						unservedModels = make(map[string]time.Time)
					}
					unservedModels[modelName] = t
				} else {
					if famMap == nil {
						famMap = make(map[string]time.Time)
					}
					famMap[fam] = t
				}
			}
		}
	}

	return scheduler.Seat{AccountID: a.ID, Provider: a.Provider, GroupID: a.GroupID, Status: a.Status,
		NoEgress:  provider.RequiresEgressProxy(a.Provider) && strings.TrimSpace(a.EgressNodeID) == "",
		MaxActive: a.MaxActiveConcurrency, MaxParked: a.MaxParkedSlots,
		Quota5hUsedPct:    a.Quota5hUsedPct,
		Quota7dUsedPct:    a.Quota7dUsedPct,
		Reset5hAt:         r5h,
		Reset7dAt:         r7d,
		CooldownUntil:     cdUntil,
		RestrictedUntil:   restrictedUntil,
		FamilyCooldowns:   famMap,
		ExhaustedPools:    exhaustedPools,
		UnservedModels:    unservedModels,
		PoolQuotas:        poolQuotas,
		AllowedModels:     a.AllowedModels,
		ExtraUsageEnabled: extraUsageEnabled,
	}
}

// CanProbe checks whether a Codex account is ready and entitled to probe model.
func (a HiveAccount) CanProbe(model string) bool {
	return a.Provider == provider.ProviderCodex && a.RoutingSeat().Eligible(scheduler.RequestContext{
		Provider: a.Provider, Model: model, RequiredGroupID: a.GroupID})
}
