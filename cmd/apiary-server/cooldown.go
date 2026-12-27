package main

import (
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	overloadRestMost          = 10 * time.Minute
	overloadCooldownDuration  = 30 * time.Second
	rateLimitBase             = time.Minute
	rateLimitRestMost         = 30 * time.Minute
	quotaExhaustedCooldown       = 15 * time.Minute
	creditExhaustedCooldown      = 30 * time.Minute
	codexCreditExhaustedCooldown = 5 * time.Hour // Magpie chatgptCreditRest
	verifyRequiredCooldown       = 30 * time.Minute
	restrictedAccountCooldown    = 2 * time.Hour
	notEligibleAccountCooldown   = 24 * time.Hour
	errorCooldownBase         = 30 * time.Second
	errorCooldownMax          = 5 * time.Minute
	backoffForgetAfter        = 30 * time.Minute
)

const (
	cooldownKindRate     = "rate"
	cooldownKindError    = "error"
	cooldownKindCredit   = "credit"
	cooldownKindOverload = "overload"
)

type cooldownEntry struct {
	kind     string
	failures int
	until    time.Time
	updated  time.Time
}

// accountCooldownTracker implements Magpie-style error-classified per-(account, pool) backoff:
//   - rate-limit (429): Magpie rateRest exponential 1m -> 2m -> 4m -> 8m -> 16m -> 30m cap
//     (honoring Retry-After up to 30m), without advancing while already resting.
//   - 503 unavailable: short rest (30s, or carried Retry-After capped at 10m). Vendor overloads
//     (529 / explicit overload) belong to the gateway per model.
//   - upstream/bridge failures (403, 500, 502, 504): exponential 30s -> 60s -> 120s -> 240s -> 300s cap,
//     and failures occurring while already inside a cooldown window do NOT increment the ladder
//     (matching Magpie's `again := backingOff(...)` guard).
//   - success (2xx): resets failure streak immediately.
type accountCooldownTracker struct {
	mu      sync.Mutex
	entries map[string]*cooldownEntry
}

func newAccountCooldownTracker() *accountCooldownTracker {
	return &accountCooldownTracker{
		entries: make(map[string]*cooldownEntry),
	}
}

func cooldownKey(accountID, pool string) string {
	if pool == "" {
		pool = "default"
	}
	return accountID + "|" + pool
}

func (t *accountCooldownTracker) RecordSuccess(accountID, pool string) {
	if t == nil || accountID == "" {
		return
	}
	t.mu.Lock()
	delete(t.entries, cooldownKey(accountID, pool))
	t.mu.Unlock()
}

func (t *accountCooldownTracker) ClearAccount(accountID string) {
	if t == nil || accountID == "" {
		return
	}
	prefix := accountID + "|"
	t.mu.Lock()
	for k := range t.entries {
		if strings.HasPrefix(k, prefix) {
			delete(t.entries, k)
		}
	}
	t.mu.Unlock()
}

// UndoFailure reverts one failure increment and clears the active cooldown window on (accountID, pool),
// matching Magpie's unforbid() when a sibling account's alike plain 403 proves the request was refused.
func (t *accountCooldownTracker) UndoFailure(accountID, pool string) {
	if t == nil || accountID == "" {
		return
	}
	key := cooldownKey(accountID, pool)
	t.mu.Lock()
	if e := t.entries[key]; e != nil {
		if e.failures > 1 {
			e.failures--
			e.until = time.Time{}
		} else {
			delete(t.entries, key)
		}
	}
	t.mu.Unlock()
}

// RecordFailure computes the cooldown duration for statusCode on (accountID, pool).
// Returns (duration, true) when a family cooldown should be recorded, or (0, false) otherwise.
func (t *accountCooldownTracker) RecordFailure(accountID, pool string, statusCode int, now time.Time) (time.Duration, bool) {
	return t.RecordFailureWithWait(accountID, pool, statusCode, 0, now)
}

// RecordFailureWithWait computes the cooldown duration while honoring an upstream-carried
// rate-limit retryAfter hint up to a safe cap.
func (t *accountCooldownTracker) RecordFailureWithWait(accountID, pool string, statusCode int, retryAfter time.Duration, now time.Time) (time.Duration, bool) {
	if t == nil || accountID == "" {
		return 0, false
	}
	if now.IsZero() {
		now = time.Now()
	}
	key := cooldownKey(accountID, pool)

	t.mu.Lock()
	defer t.mu.Unlock()
	if t.entries == nil {
		t.entries = make(map[string]*cooldownEntry)
	}
	e := t.entries[key]
	if e != nil && !now.Before(e.until) {
		forgetFrom := e.until
		if forgetFrom.IsZero() {
			forgetFrom = e.updated
		}
		if now.Sub(forgetFrom) > backoffForgetAfter {
			e = nil
			delete(t.entries, key)
		}
	}

	switch statusCode {
	case http.StatusPaymentRequired:
		// Out-of-credit / exhausted usage balance: rest 30m by default (Magpie creditRest),
		// or honor a longer provider-specific rest hint (e.g. Magpie chatgptCreditRest = 5h)
		// capped at 24h so healthy sibling accounts take traffic immediately.
		dur := creditExhaustedCooldown
		if retryAfter > dur {
			dur = min(retryAfter, notEligibleAccountCooldown)
		}
		until := now.Add(dur)
		if e == nil {
			t.entries[key] = &cooldownEntry{kind: cooldownKindCredit, until: until, updated: now}
			return dur, true
		}
		e.kind = cooldownKindCredit
		e.failures = 0
		e.updated = now
		if until.After(e.until) {
			e.until = until
		}
		return e.until.Sub(now), true

	case http.StatusTooManyRequests:
		// Magpie rateRest: 1m -> 2m -> 4m -> 8m -> 16m -> 30m cap, never incrementing while
		// already inside an active rest window, and honoring upstream Retry-After up to 30m.
		n := 1
		if e != nil && e.kind == cooldownKindRate {
			if now.Before(e.until) {
				n = max(e.failures, 1)
			} else if now.Sub(e.until) < backoffForgetAfter {
				n = max(e.failures, 1) + 1
			}
		}
		dur := min(rateLimitBase<<min(n-1, 10), rateLimitRestMost)
		if retryAfter > dur {
			dur = min(retryAfter, rateLimitRestMost)
		}
		until := now.Add(dur)
		if e == nil {
			t.entries[key] = &cooldownEntry{kind: cooldownKindRate, failures: n, until: until, updated: now}
			return dur, true
		}
		e.kind = cooldownKindRate
		e.failures = n
		e.updated = now
		if until.After(e.until) {
			e.until = until
		}
		return e.until.Sub(now), true

	case http.StatusServiceUnavailable:
		// 503 unavailable: fixed short rest (or carried Retry-After capped at 10m).
		dur := overloadCooldownDuration
		if retryAfter > dur {
			dur = min(retryAfter, overloadRestMost)
		}
		until := now.Add(dur)
		if e == nil {
			t.entries[key] = &cooldownEntry{kind: cooldownKindOverload, until: until, updated: now}
			return dur, true
		}
		e.kind = cooldownKindOverload
		e.failures = 0
		e.updated = now
		if until.After(e.until) {
			e.until = until
		}
		return e.until.Sub(now), true

	case http.StatusForbidden, http.StatusInternalServerError, http.StatusBadGateway, http.StatusGatewayTimeout:
		// Plain 403 or upstream 5xx / bridge failure: exponential backoff capped at 5m, without
		// double-counting retries or probes that fail while the account is already resting.
		if e == nil {
			e = &cooldownEntry{kind: cooldownKindError}
			t.entries[key] = e
		}
		if e.kind != cooldownKindError {
			e.kind = cooldownKindError
			e.failures = 1
		} else if !now.Before(e.until) || e.failures == 0 {
			e.failures++
		}
		dur := errorCooldownBase << min(e.failures-1, 4)
		if dur > errorCooldownMax {
			dur = errorCooldownMax
		}
		until := now.Add(dur)
		if until.After(e.until) {
			e.until = until
		}
		e.updated = now
		return e.until.Sub(now), true

	default:
		return 0, false
	}
}
