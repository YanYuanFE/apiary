package scheduler

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
)

// Strategy selects how eligible Hive seats are ranked.
type Strategy string

const (
	StrategySmart     Strategy = "smart"
	StrategyDrain     Strategy = "drain"
	StrategyPace      Strategy = "pace"
	StrategyLeastUsed Strategy = "least_used"
	StrategyFastest   Strategy = "fastest"
)

// Seat represents a Hive Pod's live scheduling snapshot.
type Seat struct {
	AccountID         string
	Provider          provider.ProviderName
	GroupID           string // optional sub-pool / contributor group isolation key
	Status            hive.Status
	NoEgress          bool // true when account has no bound egress proxy node
	ActiveConcurrency int
	MaxActive         int
	ParkedSlots       int
	MaxParked         int
	Quota5hUsedPct    float64
	Quota7dUsedPct    float64
	Reset5hAt         time.Time
	Reset7dAt         time.Time
	FamilyCooldowns   map[string]time.Time // model family -> speculative cooldown until
	PoolQuotas        map[string]provider.PoolQuota
	ExhaustedPools    map[string]time.Time // model pool -> hard quota exhaustion reset until (never speculatively probed)
	UnservedModels    map[string]time.Time // normalized model ID -> per-model unserved rest until (never speculatively probed)
	AllowedModels     []string             // empty = serves all entitled models; non-empty = explicit allowlist
	ExtraModels       []string             // gated/extra models offered by this account's .claude.json / catalog
	DeniedModels      []string             // models explicitly marked entitled=false in .claude.json
	KnownGatedModels  []string             // pool-wide gated models discovered across accounts
	OverloadUntil     time.Time            // vendor wait, not eligible for speculative probes
	RestrictedUntil   time.Time            // account-wide restriction/verification hold (never speculatively probed)
	RestingUntil      time.Time
	CooldownUntil     time.Time
	TTFTMs            float64
	TokensPerSecond   float64
	Weight            int
	ExtraUsageEnabled bool
	LastUsedAt        time.Time
}

// RequestContext describes a single incoming API turn for routing.
type RequestContext struct {
	Drain             *DrainState
	Probes            *SpeedProbes
	Provider          provider.ProviderName
	RequireCatalog    bool // bare model resolved to a different provider
	RequiredAccountID string
	CheckpointReaders map[string]bool // nil unless replaying a pooled native compaction
	RequiredGroupID   string          // when non-empty, strictly restricts eligibility (including wakeups) to matching Seat.GroupID
	Model             string
	StickyPodID       string
	IsToolWakeup      bool // true when carrying tool_result for a parked MCP call
	Now               time.Time
}

// IsFamilyBlocked reports whether the seat is currently cooled down for the target model family.
func (s Seat) IsFamilyBlocked(family string, now time.Time) bool {
	if s.CooldownUntil.After(now) {
		return true
	}
	if family != "" && s.FamilyCooldowns != nil {
		if until, ok := s.FamilyCooldowns[family]; ok && until.After(now) {
			return true
		}
		if resolved := s.resolvePool(family); resolved != family {
			if until, ok := s.FamilyCooldowns[resolved]; ok && until.After(now) {
				return true
			}
		}
	}
	return false
}

// Eligible reports whether this seat can serve req at now.
func (s Seat) Eligible(req RequestContext) bool {
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	if s.Provider != req.Provider || s.NoEgress || req.CheckpointReaders != nil && !req.CheckpointReaders[s.AccountID] || req.RequiredAccountID != "" && s.AccountID != req.RequiredAccountID {
		return false
	}
	// Strict group isolation in both directions: bound keys only use their group's hives and
	// unbound keys ("") only use ungrouped hives (never contributor-shared ones).
	if s.GroupID != req.RequiredGroupID {
		return false
	}
	// Hard offline states can never serve traffic.
	switch s.Status {
	case hive.StatusEgressErr, hive.StatusAuthExpired, hive.StatusBanned,
		hive.StatusPaused, hive.StatusProvisioning, hive.StatusNeedAuth, hive.StatusSleeping:
		return false
	}
	if s.MaxActive > 0 && s.ActiveConcurrency >= s.MaxActive {
		return false
	}

	effectiveModel := strings.TrimSpace(req.Model)
	if effectiveModel == "" && req.Provider == provider.ProviderClaudeCode {
		effectiveModel = "claude-sonnet-4-5"
	}
	// Never route to an account whose subscription explicitly lacks entitlement for the target model.
	for _, denied := range s.DeniedModels {
		if provider.MatchModelRule(denied, effectiveModel) {
			return false
		}
	}
	if effectiveModel != "" && len(s.UnservedModels) > 0 {
		if until, ok := s.UnservedModels[provider.NormalizeModelID(effectiveModel)]; ok && until.After(now) {
			return false
		}
	}

	// Tool-call wakeup: allow finishing a verified live parked turn on the original pod even
	// if it entered soft cooldown or draining, unless hard-offline or explicitly unentitled.
	if req.IsToolWakeup && req.StickyPodID != "" && s.AccountID == req.StickyPodID {
		return true
	}

	if s.Status != hive.StatusReady {
		return false
	}
	if req.Provider == provider.ProviderClaudeCode {
		if !provider.AccountServesClaudeModel(s.AllowedModels, s.ExtraModels, s.DeniedModels, s.KnownGatedModels, effectiveModel) {
			return false
		}
	} else {
		if !provider.AccountServesModel(s.AllowedModels, s.DeniedModels, effectiveModel) {
			return false
		}
		// No allowlist means all models of this provider, never every other provider's models.
		if req.RequireCatalog && len(s.AllowedModels) == 0 && !slices.ContainsFunc(provider.BuiltinModels(s.Provider), func(m provider.ModelOption) bool {
			return provider.MatchModelRule(m.ID, effectiveModel)
		}) {
			return false
		}
	}
	if s.RestrictedUntil.After(now) || s.RestingUntil.After(now) || s.OverloadUntil.After(now) {
		return false
	}
	pool := provider.ModelPool(req.Provider, effectiveModel)
	if s.IsFamilyBlocked(pool, now) {
		return false
	}
	if s.quotaExhausted(pool, now) {
		return false
	}
	return true
}

func (s Seat) resolvePool(pool string) string {
	return provider.ResolvePool(pool, s.PoolQuotas)
}

// ForPool returns a copy with model-specific utilization for ranking.
func (s Seat) ForPool(pool string) Seat {
	if len(s.PoolQuotas) > 0 && pool != "" {
		pool = s.resolvePool(pool)
		q := s.PoolQuotas[pool]
		s.Quota5hUsedPct, s.Quota7dUsedPct = q.Used5h, q.Used7d
		s.Reset5hAt, s.Reset7dAt = q.Reset5h, q.Reset7d
	}
	return s
}

func (s Seat) quotaExhausted(pool string, now time.Time) bool {
	if pool != "" {
		if s.ExhaustedPools[pool].After(now) {
			return true
		}
		if resolved := s.resolvePool(pool); resolved != pool && s.ExhaustedPools[resolved].After(now) {
			return true
		}
	}
	s = s.ForPool(pool)
	return !s.ExtraUsageEnabled && (quotaWindowExhausted(s.Quota5hUsedPct, s.Reset5hAt, now) || quotaWindowExhausted(s.Quota7dUsedPct, s.Reset7dAt, now))
}

// quotaWindowExhausted treats a >=100% window as blocking only while its reset time is unknown (zero)
// or still in the future; once the reset time passes the stale percentage no longer blocks.
func quotaWindowExhausted(usedPct float64, resetAt, now time.Time) bool {
	if usedPct < 100 {
		return false
	}
	return resetAt.IsZero() || resetAt.After(now)
}

// Waitable reports whether this seat is healthy for req's model family and only temporarily
// unavailable because ActiveConcurrency >= MaxActive (modeled after Magpie's lanes wait queue).
func (s Seat) Waitable(req RequestContext) bool {
	cp := s
	cp.ActiveConcurrency = 0
	return cp.Eligible(req) && s.MaxActive > 0 && s.ActiveConcurrency >= s.MaxActive
}

// HasWaitableSeat reports whether at least one seat can serve req as soon as an in-flight turn finishes.
func HasWaitableSeat(seats []Seat, req RequestContext) bool {
	if req.Now.IsZero() {
		req.Now = time.Now()
	}
	for _, s := range seats {
		if s.Waitable(req) {
			return true
		}
	}
	return false
}

// CooldownProbeEligible reports whether this seat is unavailable for req ONLY because of
// speculative cooldown/resting (not hard offline, auth error, quota exhaustion, model mismatch,
// or active concurrency saturation). When true, it returns the seat's effective cooldown expiry
// so the gateway can probe the soonest-expiring candidate periodically (Magpie-style handOnEvery).
func (s Seat) CooldownProbeEligible(req RequestContext) (time.Time, bool) {
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	if s.Eligible(req) {
		return time.Time{}, false
	}
	cp := s
	if cp.Status == hive.StatusCooldown || cp.Status == hive.StatusResting {
		cp.Status = hive.StatusReady
	}
	cp.CooldownUntil = time.Time{}
	cp.RestingUntil = time.Time{}
	cp.OverloadUntil = time.Time{}
	cp.FamilyCooldowns = nil
	if !cp.Eligible(req) {
		return time.Time{}, false
	}
	until := s.OverloadUntil
	if s.CooldownUntil.After(now) && s.CooldownUntil.After(until) {
		until = s.CooldownUntil
	}
	if s.RestingUntil.After(now) && s.RestingUntil.After(until) {
		until = s.RestingUntil
	}
	pool := provider.ModelPool(req.Provider, strings.TrimSpace(req.Model))
	if pool != "" && s.FamilyCooldowns != nil {
		for _, p := range []string{pool, s.resolvePool(pool)} {
			if fu := s.FamilyCooldowns[p]; fu.After(now) && fu.After(until) {
				until = fu
			}
		}
	}
	if until.IsZero() {
		until = now
	}
	return until, true
}

// HasShortCooldownSeat reports whether at least one seat in seats is unavailable ONLY because
// of a brief cooldown/resting window (<= maxCooldown, e.g. 5s vendor overload rest) and will
// become eligible shortly. Long quota/credit exhaustions (ExhaustedPools) and non-READY accounts
// return false so callers fail fast instead of waiting.
func HasShortCooldownSeat(seats []Seat, req RequestContext, maxCooldown time.Duration) (time.Duration, bool) {
	if maxCooldown <= 0 {
		return 0, false
	}
	now := req.Now
	if now.IsZero() {
		now = time.Now()
		req.Now = now
	}
	var soonest time.Duration
	found := false
	for _, s := range seats {
		// Also consider a seat that is both in short cooldown and currently busy:
		// once its short cooldown expires, it is waitable in the normal queue.
		probeSeat := s
		probeSeat.ActiveConcurrency = 0
		until, ok := probeSeat.CooldownProbeEligible(req)
		if !ok {
			continue
		}
		rem := until.Sub(now)
		if rem < 0 {
			rem = 0
		}
		if rem <= maxCooldown {
			if !found || rem < soonest {
				soonest = rem
				found = true
			}
		}
	}
	return soonest, found
}

// CanServe checks hard routing constraints without short-lived capacity,
// cooldown or quota limits. A busy writer still owns its compaction.
func (s Seat) CanServe(req RequestContext) bool {
	if s.Status == hive.StatusCooldown || s.Status == hive.StatusResting {
		s.Status = hive.StatusReady
	}
	s.ActiveConcurrency = 0
	s.CooldownUntil = time.Time{}
	s.RestingUntil = time.Time{}
	s.OverloadUntil = time.Time{}
	s.FamilyCooldowns = nil
	s.ExhaustedPools = nil
	s.PoolQuotas = nil
	s.Quota5hUsedPct = 0
	s.Quota7dUsedPct = 0
	return s.Eligible(req)
}

// DiagnoseUnavailable explains why no seat was eligible for req, helping operators distinguish
// concurrency saturation, cooldowns, quota exhaustion, model mismatch, and missing READY seats.
func DiagnoseUnavailable(seats []Seat, req RequestContext) string {
	now := req.Now
	if now.IsZero() {
		now = time.Now()
		req.Now = now
	}
	var (
		groupMatched  int
		readyMatched  int
		modelMatched  int
		busyCount     int
		cooldownCount int
		quotaCount    int
		soonestCD     time.Duration
	)
	pool := provider.ModelPool(req.Provider, strings.TrimSpace(req.Model))
	for _, s := range seats {
		if s.GroupID != req.RequiredGroupID || req.RequiredAccountID != "" && s.AccountID != req.RequiredAccountID {
			continue
		}
		if req.Provider != "" && s.Provider != req.Provider {
			continue
		}
		groupMatched++
		if s.Status != hive.StatusReady && s.Status != hive.StatusCooldown && s.Status != hive.StatusResting {
			continue
		}
		readyMatched++
		if !s.CanServe(req) {
			continue
		}
		modelMatched++
		if s.quotaExhausted(pool, now) {
			quotaCount++
			continue
		}
		probeSeat := s
		probeSeat.ActiveConcurrency = 0
		if until, ok := probeSeat.CooldownProbeEligible(req); ok {
			cooldownCount++
			rem := until.Sub(now)
			if rem > 0 && (soonestCD == 0 || rem < soonestCD) {
				soonestCD = rem
			}
			continue
		}
		if s.Waitable(req) {
			busyCount++
		}
	}
	switch {
	case groupMatched == 0:
		return "no_account_in_group"
	case readyMatched == 0:
		return "no_ready_account"
	case modelMatched == 0:
		return "model_unsupported"
	case busyCount > 0:
		return "concurrency_saturated"
	case cooldownCount > 0:
		if soonestCD > 0 {
			return fmt.Sprintf("cooling_down (%ds)", int(soonestCD.Seconds())+1)
		}
		return "cooling_down"
	case quotaCount > 0:
		return "quota_exhausted"
	default:
		return "unavailable"
	}
}

// FindSeat looks up a specific seat by AccountID.
func FindSeat(seats []Seat, accountID string) (Seat, bool) {
	for _, s := range seats {
		if s.AccountID == accountID {
			return s, true
		}
	}
	return Seat{}, false
}

// Pace returns remaining weekly quota per hour until weekly reset.
func (s Seat) Pace(now time.Time) float64 {
	if !s.Reset7dAt.IsZero() && !s.Reset7dAt.After(now) {
		// A reading from the previous window no longer describes this week.
		return 100.0 / 168
	}
	left := max(0.0, 100.0-s.Quota7dUsedPct)
	if s.Reset7dAt.IsZero() {
		return left / 168.0
	}
	hours := s.Reset7dAt.Sub(now).Hours()
	if hours < 0.25 {
		hours = 0.25
	}
	return left / hours
}

// Pick selects the ordered list of eligible seats for req using strategy.
// Strictly preserves model family boundaries (never silently downgrades families).
func Pick(seats []Seat, req RequestContext, strategy Strategy) []Seat {
	now := req.Now
	if now.IsZero() {
		now = time.Now()
	}
	req.Now = now

	if strategy == StrategyDrain {
		seats = req.Drain.order(seats, req)
	}
	var eligible []Seat
	var sticky *Seat
	pool := provider.ModelPool(req.Provider, req.Model)
	for _, s := range seats {
		s = s.ForPool(pool)
		if !s.Eligible(req) {
			continue
		}
		if req.StickyPodID != "" && s.AccountID == req.StickyPodID {
			cp := s
			sticky = &cp
			continue
		}
		eligible = append(eligible, s)
	}

	if strategy == StrategyFastest {
		if sticky == nil {
			req.StickyPodID = ""
		}
		eligible = rankBySpeed(eligible, req)
	} else {
		slices.SortStableFunc(eligible, func(a, b Seat) int {
			switch strategy {
			case StrategyDrain:
				return 0
			case StrategyPace:
				if c := cmp.Compare(b.Pace(now), a.Pace(now)); c != 0 {
					return c
				}
				return cmp.Compare(a.ActiveConcurrency, b.ActiveConcurrency)
			case StrategyLeastUsed:
				if c := cmp.Compare(a.Quota7dUsedPct, b.Quota7dUsedPct); c != 0 {
					return c
				}
				return cmp.Compare(a.Quota5hUsedPct, b.Quota5hUsedPct)
			default:
				return CompareSmart(a, b, now)
			}
		})
	}

	if sticky != nil {
		eligible = append([]Seat{*sticky}, eligible...)
	}
	return eligible
}
