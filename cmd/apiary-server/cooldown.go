package main

import (
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	vendorOverloadCooldown    = 5 * time.Second
	overloadCooldownDuration  = 30 * time.Second
	creditExhaustedCooldown   = 30 * time.Minute
	verifyRequiredCooldown    = 30 * time.Minute
	restrictedAccountCooldown = 2 * time.Hour
	errorCooldownBase         = 30 * time.Second
	errorCooldownMax          = 5 * time.Minute
	backoffForgetAfter        = 30 * time.Minute
)

type cooldownEntry struct {
	failures int
	until    time.Time
	updated  time.Time
}

// accountCooldownTracker implements Magpie-style error-classified per-(account, pool) backoff:
//   - overload/rate-limit (429, 503, 529): fixed 30s rest, never climbs an exponential ladder.
//   - upstream/bridge failures (500, 502, 504): exponential 30s -> 60s -> 120s -> 240s -> 300s cap,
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
	if e != nil && !now.Before(e.until) && now.Sub(e.updated) > backoffForgetAfter {
		e = nil
		delete(t.entries, key)
	}

	switch statusCode {
	case http.StatusPaymentRequired:
		// Out-of-credit / exhausted usage balance (e.g. Grok 402): rest 30m (Magpie creditRest)
		// so healthy sibling accounts take traffic immediately.
		until := now.Add(creditExhaustedCooldown)
		if e == nil {
			t.entries[key] = &cooldownEntry{until: until, updated: now}
			return creditExhaustedCooldown, true
		}
		e.updated = now
		if until.After(e.until) {
			e.until = until
		}
		return e.until.Sub(now), true

	case 529:
		// Upstream server overload (e.g. Codex server_is_overloaded): very short 5s rest
		// (Magpie routing.go overloadRest) so failover prefers another healthy account
		// immediately without taking good Plus/Pro accounts offline for 30s+.
		until := now.Add(vendorOverloadCooldown)
		if e == nil {
			t.entries[key] = &cooldownEntry{until: until, updated: now}
			return vendorOverloadCooldown, true
		}
		e.updated = now
		if until.After(e.until) {
			e.until = until
		}
		return e.until.Sub(now), true

	case http.StatusTooManyRequests, http.StatusServiceUnavailable:
		// Rate-limit / 503: fixed short rest, never climbs backoff ladder.
		until := now.Add(overloadCooldownDuration)
		if e == nil {
			t.entries[key] = &cooldownEntry{until: until, updated: now}
			return overloadCooldownDuration, true
		}
		e.updated = now
		if until.After(e.until) {
			e.until = until
		}
		return e.until.Sub(now), true

	case http.StatusForbidden, http.StatusInternalServerError, http.StatusBadGateway, http.StatusGatewayTimeout:
		// Plain 403 or upstream 5xx / bridge failure: exponential backoff capped at 5m, without
		// double-counting retries or probes that fail while the account is already resting.
		if e == nil {
			e = &cooldownEntry{}
			t.entries[key] = e
		}
		if !now.Before(e.until) || e.failures == 0 {
			e.failures++
		}
		dur := errorCooldownBase << min(e.failures-1, 4)
		if dur > errorCooldownMax {
			dur = errorCooldownMax
		}
		e.until = now.Add(dur)
		e.updated = now
		return dur, true

	default:
		return 0, false
	}
}
