package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/gateway"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/store"
)

// Slow accounts share a bounded number of slots. If the batch budget
// expires, the next round starts at the first unfinished account.
type usagePoller struct {
	mu   sync.Mutex
	next int
}

func (p *usagePoller) poll(ctx context.Context, accounts []store.HiveAccount, read func(store.HiveAccount) bool) bool {
	if !p.mu.TryLock() {
		return false
	}
	defer p.mu.Unlock()
	const parallel = 4
	var wg sync.WaitGroup
	var updated atomic.Bool
	slots := make(chan struct{}, parallel)
	done := make([]bool, len(accounts))
	start := p.next
	for i := range accounts {
		a := accounts[(start+i)%len(accounts)]
		renewAgy := a.Provider == provider.ProviderAgy && a.Status == hive.StatusAuthExpired
		if !renewAgy && a.Status != hive.StatusReady || provider.UsesContainer(a.Provider) {
			done[i] = true
			continue
		}
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			if read(a) {
				updated.Store(true)
			}
			done[i] = ctx.Err() == nil
		})
	}
	wg.Wait()
	p.next = 0
	for i, finished := range done {
		if !finished {
			p.next = (start + i) % len(accounts)
			break
		}
	}
	return updated.Load()
}

// Give each provider enough budget for its actual usage read (Codex two 8s
// header waits + retry, Agy CLI subprocess, Grok proxied billing + refresh),
// while keeping the local Unix /healthz dial wait short.
func usagePollTimeout(prov provider.ProviderName) time.Duration {
	switch prov {
	case provider.ProviderCodex:
		return 20 * time.Second
	case provider.ProviderAgy:
		return 45 * time.Second
	default:
		return 15 * time.Second
	}
}

func refreshWorkerUsage(rctx context.Context, dataDir string, st *store.Store, cooldownTracker *accountCooldownTracker, a store.HiveAccount) bool {
	return refreshWorkerUsageWithSocket(rctx, dataDir, claudebridge.WorkerSocketPath(dataDir, a.ID), st, cooldownTracker, a)
}

func refreshWorkerUsageWithSocket(rctx context.Context, dataDir, sockPath string, st *store.Store, cooldownTracker *accountCooldownTracker, a store.HiveAccount) bool {
	timeout := usagePollTimeout(a.Provider)
	wClient, cerr := waitForWorkerUnixClientWithWait(rctx, sockPath, timeout, 2*time.Second)
	if cerr != nil {
		return false
	}
	uCtx, uCancel := context.WithTimeout(rctx, timeout)
	uReq, _ := http.NewRequestWithContext(uCtx, http.MethodGet, "http://worker/_internal/usage", nil)
	uResp, uErr := wClient.Do(uReq)
	if uErr != nil {
		uCancel()
		return false
	}
	uBody, _ := io.ReadAll(io.LimitReader(uResp.Body, 1<<20))
	uResp.Body.Close()
	uCancel()
	if uResp.StatusCode == http.StatusUnauthorized {
		dir := filepath.Join(dataDir, "volumes", a.ID)
		return workerRejection(a, dir, uResp.Header).expire(rctx, st, cooldownTracker, "usage_poller", `{"reason":"usage_401"}`)
	}
	if uResp.StatusCode == http.StatusForbidden || uResp.StatusCode == http.StatusPaymentRequired {
		var errEnv struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
			Detail struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"detail"`
		}
		_ = json.Unmarshal(uBody, &errEnv)
		errCode := strings.TrimSpace(errEnv.Error.Code)
		if errCode == "" {
			errCode = strings.TrimSpace(errEnv.Detail.Code)
		}
		errMsg := strings.TrimSpace(errEnv.Error.Message)
		if errMsg == "" {
			errMsg = strings.TrimSpace(errEnv.Detail.Message)
		}
		cls := gateway.ClassifyForbidden(errCode, errMsg, string(uBody))
		if cls == gateway.ForbiddenVerify || cls == gateway.ForbiddenRestricted || cls == gateway.ForbiddenNotEligible {
			alertCode := errCode
			if alertCode == "" {
				switch cls {
				case gateway.ForbiddenVerify:
					alertCode = "agy_verification_required"
				case gateway.ForbiddenNotEligible:
					alertCode = "agy_not_eligible"
				default:
					alertCode = "account_restricted"
				}
			}
			alertMsg := errMsg
			if alertMsg == "" {
				alertMsg = strings.Join(strings.Fields(string(uBody)), " ")
				if len(alertMsg) > 512 {
					alertMsg = alertMsg[:512]
				}
			}
			_ = st.SetAccountAlert(rctx, a.ID, alertCode, alertMsg)
			switch cls {
			case gateway.ForbiddenVerify:
				_ = st.RecordFamilyCooldown(rctx, a.ID, "hold:verify", verifyRequiredCooldown)
			case gateway.ForbiddenNotEligible:
				_ = st.RecordFamilyCooldown(rctx, a.ID, "hold:not_eligible", notEligibleAccountCooldown)
				cooldownTracker.ClearAccount(a.ID)
				detail, _ := json.Marshal(map[string]string{"reason": alertCode})
				_ = st.TransitionHiveStatus(rctx, a.ID, hive.StatusPaused, "usage_poller", string(detail))
			default:
				_ = st.RecordFamilyCooldown(rctx, a.ID, "hold:restricted", restrictedAccountCooldown)
				if gateway.ShouldAutoPauseForbidden(alertCode, alertMsg, string(uBody)) {
					cooldownTracker.ClearAccount(a.ID)
					detail, _ := json.Marshal(map[string]string{"reason": alertCode})
					_ = st.TransitionHiveStatus(rctx, a.ID, hive.StatusPaused, "usage_poller", string(detail))
				}
			}
			return true
		}
		return false
	}
	if uResp.StatusCode < 200 || uResp.StatusCode >= 300 {
		return false
	}
	// Do not wipe inference-observed restriction alerts (e.g. Google ToS suspension on Antigravity)
	// when a passive /_internal/usage quota read still returns 200 OK; those clear on real 2xx
	// inference, manual Clear Cooldown, or re-auth. Re-read current DB state in case an
	// inference turn recorded a hold while this usage poll was in flight.
	curFam := a.FamilyLimitsJSON
	if fresh, gerr := st.GetHiveAccount(rctx, a.ID); gerr == nil && fresh != nil {
		curFam = fresh.FamilyLimitsJSON
	}
	if !hasActiveRestrictionHold(curFam, time.Now()) {
		_ = st.SetAccountAlert(rctx, a.ID, "", "")
	}
	var rep provider.UsageReport
	if json.Unmarshal(uBody, &rep) == nil && (rep.UsageScope == "full" || (rep.UsageScope != "inference_only" && len(rep.Windows) > 0)) {
		if merr := st.MergeHiveQuotaReport(rctx, a.ID, a.Provider, &rep); merr == nil {
			restoreAgyUsage(rctx, st, a, &rep)
			return true
		}
	}
	return false
}

func hasActiveRestrictionHold(familyLimitsJSON string, now time.Time) bool {
	if familyLimitsJSON == "" || familyLimitsJSON == "{}" {
		return false
	}
	var limits map[string]string
	if json.Unmarshal([]byte(familyLimitsJSON), &limits) != nil {
		return false
	}
	for k, v := range limits {
		if strings.HasPrefix(k, "hold:") {
			if until, err := time.Parse(time.RFC3339, v); err == nil && until.After(now) {
				return true
			}
		}
	}
	return false
}

func accountModelPool(a store.HiveAccount, model string) string {
	pool := provider.ModelPool(a.Provider, model)
	if a.Provider != provider.ProviderAgy || pool != "Gemini 4 Argon" {
		return pool
	}
	var limits map[string]string
	var quotas map[string]provider.PoolQuota
	if json.Unmarshal([]byte(a.FamilyLimitsJSON), &limits) == nil {
		_ = json.Unmarshal([]byte(limits[provider.PoolQuotaMetadata]), &quotas)
	}
	return provider.ResolvePool(pool, quotas)
}

// Caller owns the account lock and has verified egress and a live usage
// reply from this account's worker. Never revive paused or restricted hives.
func restoreAgyUsage(ctx context.Context, st *store.Store, a store.HiveAccount, rep *provider.UsageReport) bool {
	if a.Provider != provider.ProviderAgy || a.Status != hive.StatusAuthExpired || rep.UsageScope != "full" || len(rep.Windows) == 0 {
		return false
	}
	return st.RestoreAgySignIn(ctx, a.ID) == nil
}

type signInRejection struct {
	account, dir, mark string
	provider           provider.ProviderName
	kept               bool
}

func workerRejection(a store.HiveAccount, dir string, h http.Header) signInRejection {
	return signInRejection{account: a.ID, dir: dir, provider: a.Provider, mark: h.Get(codexbridge.SignInHeader), kept: h.Get("X-Apiary-Sign-In") == "kept"}
}

// The worker's verdict is private. Check it against the credential on disk
// at commit time, including when a slow quota poll outlives a new sign-in.
func (v signInRejection) expire(ctx context.Context, st *store.Store, cooldowns *accountCooldownTracker, actor, reason string) bool {
	if v.provider == provider.ProviderGrok && v.kept {
		return false
	}
	apply := func() error { return st.TransitionHiveStatus(ctx, v.account, hive.StatusAuthExpired, actor, reason) }
	if v.provider == provider.ProviderCodex {
		if !codexbridge.WithRejectedSignIn(v.dir, v.mark, apply) {
			return false
		}
	} else if apply() != nil {
		return false
	}
	cooldowns.ClearAccount(v.account)
	return true
}
