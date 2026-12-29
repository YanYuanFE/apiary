package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apiary-dev/apiary/internal/agybridge"
	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
	"github.com/google/uuid"
)

// Forwarder dispatches an authorized, guard-checked turn to the selected Hive Pod.
type Forwarder func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (statusCode int, retryable bool)

type parkedCallRoute struct {
	batch        *toolBatch
	match        string
	position     int
	round        string // first call ID of this assistant turn
	gatewayKeyID string
	accountID    string
	sessionID    string
	model        string
	expiresAt    time.Time
}

type parkedTrackerEntry struct {
	accountID string
	gen       uint64
	expiresAt time.Time
}

type wakeupReservation struct {
	parts   []*wakeupPart
	calls   map[string]bool
	refs    int
	release func()
}

type podCounter struct {
	wakeups map[string]*wakeupReservation
	gen     uint64
	active  int
	fenced  bool
}

type keyRateState struct {
	inFlight    int
	windowStart time.Time
	windowCount int
}

const (
	DefaultQueueLimit = 64
	DefaultQueueWait  = 30 * time.Second
	maxParkedRoutes   = 4096
	maxAffinityRoutes = 16384
)

// PodLoadTracker atomically enforces per-account MaxActive concurrency, tracks queued waiters
// and time-bounded parked tool calls, and broadcasts immediately on Freed() when a slot opens.
type PodLoadTracker struct {
	drain    scheduler.DrainState
	speed    speedTracker
	mu       sync.Mutex
	counters map[string]*podCounter
	parked   map[string]parkedTrackerEntry // callID -> (accountID, gen, expiresAt)
	// queued counts waiters per queue group (gateway key BoundGroupID, "" = unbound) so one group's
	// backlog never blocks or 429s another group whose hives are idle.
	queued map[string]int
	freed  chan struct{}
}

func NewPodLoadTracker() *PodLoadTracker {
	return &PodLoadTracker{
		counters: make(map[string]*podCounter),
		parked:   make(map[string]parkedTrackerEntry),
		queued:   make(map[string]int),
		freed:    make(chan struct{}),
	}
}

func (t *PodLoadTracker) ensureCounterLocked(accountID string) *podCounter {
	if t.counters == nil {
		t.counters = make(map[string]*podCounter)
	}
	c := t.counters[accountID]
	if c == nil {
		c = &podCounter{}
		t.counters[accountID] = c
	}
	return c
}

// Disjoint results for one live Claude turn share the worker's one active
// slot. The worker must reject an additional participant that cannot join.
func (t *PodLoadTracker) tryWakeup(seat scheduler.Seat, session string, ids []string, part *wakeupPart) (release func(), joined bool) {
	if session == "" || seat.Provider != provider.ProviderClaudeCode {
		rel, _ := t.TryAcquireInGroup(seat.GroupID, seat.AccountID, seat.MaxActive, true)
		return rel, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	c := t.ensureCounterLocked(seat.AccountID)
	if c.fenced {
		return nil, false
	}
	b := c.wakeups[session]
	if b == nil {
		rel, ok := t.tryAcquireInGroupLocked(seat.GroupID, seat.AccountID, seat.MaxActive, true)
		if !ok {
			return nil, false
		}
		if c.wakeups == nil {
			c.wakeups = make(map[string]*wakeupReservation)
		}
		b = &wakeupReservation{calls: make(map[string]bool), release: rel}
		c.wakeups[session] = b
	} else {
		// A new tool round can be published while the previous HTTP
		// responses are still flushing. It needs a new reservation.
		if part != nil && len(b.parts) > 0 && (part.origin != b.parts[0].origin || part.key != b.parts[0].key) {
			return nil, false
		}
		for _, id := range ids {
			if b.calls[id] || t.parked[id].accountID != seat.AccountID {
				return nil, false
			}
		}
		joined = true
	}
	if part != nil {
		part.batch = b
		b.parts = append(b.parts, part)
	}
	b.refs++
	for _, id := range ids {
		b.calls[id] = true
	}
	return sync.OnceFunc(func() {
		t.mu.Lock()
		b.refs--
		last := b.refs == 0
		if last && c.wakeups[session] == b {
			delete(c.wakeups, session)
		}
		t.mu.Unlock()
		if last {
			b.release()
		}
	}), joined
}

// TryAcquire is TryAcquireInGroup for the unbound ("") queue group.
func (t *PodLoadTracker) TryAcquire(accountID string, maxActive int, fromQueue bool) (func(), bool) {
	return t.TryAcquireInGroup("", accountID, maxActive, fromQueue)
}

// TryAcquireInGroup atomically checks fence state and MaxActive (and yields to queued waiters of the same
// queue group when !fromQueue), increments active concurrency under the account's current generation,
// and returns an idempotent release closure.
func (t *PodLoadTracker) TryAcquireInGroup(group, accountID string, maxActive int, fromQueue bool) (func(), bool) {
	if t == nil {
		return func() {}, true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.tryAcquireInGroupLocked(group, accountID, maxActive, fromQueue)
}

func (t *PodLoadTracker) tryAcquireInGroupLocked(group, accountID string, maxActive int, fromQueue bool) (func(), bool) {
	if accountID == "" {
		return func() {}, true
	}
	if !fromQueue && t.queued[group] > 0 {
		return nil, false
	}
	c := t.ensureCounterLocked(accountID)
	if c.fenced || maxActive > 0 && c.active >= maxActive {
		return nil, false
	}
	c.active++
	claimedGen := c.gen

	var once sync.Once
	return func() {
		once.Do(func() {
			t.decActiveGen(accountID, claimedGen)
		})
	}, true
}

func (t *PodLoadTracker) IncActive(accountID string) {
	if t == nil || accountID == "" {
		return
	}
	t.mu.Lock()
	c := t.ensureCounterLocked(accountID)
	c.active++
	t.mu.Unlock()
}

func (t *PodLoadTracker) DecActive(accountID string) {
	if t == nil || accountID == "" {
		return
	}
	t.mu.Lock()
	if c := t.counters[accountID]; c != nil && c.active > 0 {
		c.active--
	}
	if t.freed != nil {
		close(t.freed)
		t.freed = make(chan struct{})
	}
	t.mu.Unlock()
}

func (t *PodLoadTracker) decActiveGen(accountID string, gen uint64) {
	if t == nil || accountID == "" {
		return
	}
	t.mu.Lock()
	if c := t.counters[accountID]; c != nil && c.gen == gen && c.active > 0 {
		c.active--
	}
	if t.freed != nil {
		close(t.freed)
		t.freed = make(chan struct{})
	}
	t.mu.Unlock()
}

// TryFenceAccount atomically checks (active, parked) counts and blocks new TryAcquire / putParked calls
// on accountID so DELETE / reset-identity cannot race with Gateway.handleTurn.
func (t *PodLoadTracker) TryFenceAccount(accountID string, force bool) (unfence func(), active, parked int, ok bool) {
	if t == nil || accountID == "" {
		return func() {}, 0, 0, true
	}
	now := time.Now()
	t.mu.Lock()
	t.pruneParkedLocked(now)
	c := t.ensureCounterLocked(accountID)
	for _, e := range t.parked {
		if e.accountID == accountID && e.gen == c.gen {
			parked++
		}
	}
	active = c.active
	if (active > 0 || parked > 0) && !force {
		t.mu.Unlock()
		return nil, active, parked, false
	}
	c.fenced = true
	fencedGen := c.gen
	t.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			t.mu.Lock()
			if cur := t.counters[accountID]; cur != nil && cur.gen == fencedGen && cur.fenced {
				cur.fenced = false
				if t.freed != nil {
					close(t.freed)
					t.freed = make(chan struct{})
				}
			}
			t.mu.Unlock()
		})
	}, active, parked, true
}

func (t *PodLoadTracker) IsFenced(accountID string) bool {
	if t == nil || accountID == "" {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if c := t.counters[accountID]; c != nil {
		return c.fenced
	}
	return false
}

// Signal wakes all queued requests waiting for an eligible seat (e.g. when cooldowns lift or concurrency increases).
func (t *PodLoadTracker) Signal() {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.freed != nil {
		close(t.freed)
		t.freed = make(chan struct{})
	}
	t.mu.Unlock()
}

// Freed returns a channel closed the next time any active slot is released or Signal() is called.
func (t *PodLoadTracker) Freed() <-chan struct{} {
	if t == nil {
		return make(chan struct{})
	}
	t.mu.Lock()
	if t.freed == nil {
		t.freed = make(chan struct{})
	}
	ch := t.freed
	t.mu.Unlock()
	return ch
}

// TryEnterQueue admits a waiter into the given queue group; limit applies per group.
func (t *PodLoadTracker) TryEnterQueue(group string, limit int) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.queued == nil {
		t.queued = make(map[string]int)
	}
	if limit > 0 && t.queued[group] >= limit {
		return false
	}
	t.queued[group]++
	return true
}

func (t *PodLoadTracker) LeaveQueue(group string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if n := t.queued[group]; n > 1 {
		t.queued[group] = n - 1
	} else {
		delete(t.queued, group)
	}
	t.mu.Unlock()
}

// QueuedCount returns the total number of queued waiters across all groups.
func (t *PodLoadTracker) QueuedCount() int {
	if t == nil {
		return 0
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	total := 0
	for _, n := range t.queued {
		total += n
	}
	return total
}

func (t *PodLoadTracker) putParked(callID, accountID string, expiresAt time.Time) {
	if t == nil || callID == "" || accountID == "" {
		return
	}
	t.mu.Lock()
	c := t.ensureCounterLocked(accountID)
	if c.fenced {
		t.mu.Unlock()
		return
	}
	if t.parked == nil {
		t.parked = make(map[string]parkedTrackerEntry)
	}
	t.parked[callID] = parkedTrackerEntry{accountID: accountID, gen: c.gen, expiresAt: expiresAt}
	t.mu.Unlock()
}

func (t *PodLoadTracker) deleteParked(callID string) {
	if t == nil || callID == "" {
		return
	}
	t.mu.Lock()
	delete(t.parked, callID)
	t.mu.Unlock()
}

func (t *PodLoadTracker) pruneParkedLocked(now time.Time) {
	for id, e := range t.parked {
		if now.After(e.expiresAt) {
			delete(t.parked, id)
		}
	}
}

func (t *PodLoadTracker) Counts(accountID string) (active, parked int) {
	if t == nil {
		return 0, 0
	}
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pruneParkedLocked(now)
	c := t.counters[accountID]
	if c == nil {
		return 0, 0
	}
	for _, e := range t.parked {
		if e.accountID == accountID && e.gen == c.gen {
			parked++
		}
	}
	return c.active, parked
}

func (t *PodLoadTracker) Totals() (totalActive, totalParked int) {
	if t == nil {
		return 0, 0
	}
	now := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pruneParkedLocked(now)
	for _, c := range t.counters {
		if c != nil && !c.fenced {
			totalActive += c.active
		}
	}
	for _, e := range t.parked {
		if c := t.counters[e.accountID]; c == nil || (c.gen == e.gen && !c.fenced) {
			totalParked++
		}
	}
	return totalActive, totalParked
}

// PurgeAccount advances the account's generation counter, clears fenced/active/parked state for that
// generation (so late unwinding turns cannot corrupt a recreated account with the same ID), and wakes waiters.
func (t *PodLoadTracker) PurgeAccount(accountID string) {
	if t == nil || accountID == "" {
		return
	}
	t.mu.Lock()
	c := t.ensureCounterLocked(accountID)
	c.gen++
	t.speed.forget(accountID)
	c.active = 0
	c.wakeups = nil
	c.fenced = false
	for id, e := range t.parked {
		if e.accountID == accountID {
			delete(t.parked, id)
		}
	}
	if t.freed != nil {
		close(t.freed)
		t.freed = make(chan struct{})
	}
	t.mu.Unlock()
}

// Gateway serves /v1/messages, /v1/chat/completions, /v1/responses, and /v1/models.
type Gateway struct {
	refusals               checkpointRefusals
	history                responseHistory
	reasoningCarry         reasoningCarry
	Store                  *store.Store
	Guard                  *guard.Guard
	Strategy               scheduler.Strategy
	SeatsFunc              func(ctx context.Context) ([]scheduler.Seat, error)
	ModelsFunc             func(ctx context.Context) ([]provider.ModelOption, error)
	ModelsForGroupFunc     func(ctx context.Context, groupID string) ([]provider.ModelOption, error)
	Forward                Forwarder
	OnCodexSignInRejected  func(ctx context.Context, accountID, mark string)
	OnPurgeAccount         func(accountID string)
	LoadTracker            *PodLoadTracker
	Traffic                *TrafficMeter
	QueueLimit             int           // default 64 (< 0 disables bounded wait queue)
	QueueWait               time.Duration // default 30s
	CooldownProbeInterval   time.Duration // default 30s (< 0 disables speculative cooldown probing)
	ProxyBackoffBase        time.Duration // default 15s (in-memory backoff per account on 502 proxy transport errors; capped at 2m)
	MaxServerErrorFailovers int           // default 4 (< 0 disables cap) max 5xx/transport attempts per request
	OverloadPatience        time.Duration // default 10s (bounded to avoid multiplying with upstream SubRouter retries; < 0 disables patience retries)
	OverloadRetryBase      time.Duration // default 1s (Magpie retryPause)
	OverloadMaxRounds      int           // default 1 (1 fast pool pass + at most 1 short patience round)
	OnUpstreamStatus       func(ctx context.Context, accountID, model string, statusCode int)
	OnUpstreamStatusDetail func(ctx context.Context, accountID, model string, statusCode int, errCode string, retryAfter time.Duration)
	OnUpstreamForbidden    func(ctx context.Context, accountID, model string, class ForbiddenClass)
	OnAccountAlert         func(ctx context.Context, accountID, alertCode, alertMessage string)
	OnUnforbid             func(ctx context.Context, accountID, model string)
	OnQuotaUpdate          func(ctx context.Context, accountID string, report *provider.UsageReport)

	trackerOnce    sync.Once
	defaultTracker *PodLoadTracker

	parkedMu        sync.Mutex
	lastSweepAt     time.Time
	parkedCalls     map[string]parkedCallRoute // tool_use_id -> active parked pod + session route (6m TTL)
	callAffinity    map[string]parkedCallRoute // tool_use_id -> soft account affinity for expired/replayed turns (30m TTL)
	sessionAffinity map[string]parkedCallRoute // sha256(keyID+hint) -> soft account affinity for prompt cache hits (30m TTL)

	rateMu    sync.Mutex
	keyLimits map[string]*keyRateState

	largeBodyBytes    atomic.Int64
	overloadMu        sync.Mutex
	overloads         map[overloadKey]overloadRun
	proxyBackoffs     map[string]overloadRun // accountID -> short in-memory backoff on 502 proxy transport errors
	probeMu           sync.Mutex
	lastCooldownProbe map[string]time.Time // accountID|pool -> last speculative cooldown probe timestamp
}

func (gw *Gateway) tracker() *PodLoadTracker {
	if gw.LoadTracker != nil {
		return gw.LoadTracker
	}
	gw.trackerOnce.Do(func() {
		gw.defaultTracker = NewPodLoadTracker()
	})
	return gw.defaultTracker
}

func evictOldestRoute(m map[string]parkedCallRoute) (evictedID string) {
	var oldestID string
	var oldestExp time.Time
	for id, r := range m {
		if oldestID == "" || r.expiresAt.Before(oldestExp) {
			oldestID = id
			oldestExp = r.expiresAt
		}
	}
	if oldestID != "" {
		delete(m, oldestID)
	}
	return oldestID
}

// RegisterParkedCall records server-owned (gatewayKeyID, accountID, sessionID) ownership for tool_result wakeups.
func (gw *Gateway) RegisterParkedCall(gatewayKeyID, callID, accountID, sessionID string, ttl time.Duration) {
	gw.RegisterParkedCallWithModel(gatewayKeyID, callID, accountID, sessionID, "", ttl)
}

// RegisterParkedCallWithModel records server-owned (gatewayKeyID, accountID, sessionID, model) ownership
// for tool_result wakeups (matching Worker's 5m park TTL) plus bounded 30-minute soft account affinity.
func (gw *Gateway) RegisterParkedCallWithModel(gatewayKeyID, callID, accountID, sessionID, model string, ttl time.Duration) {
	gw.registerParkedCall(gatewayKeyID, callID, accountID, sessionID, model, "", ttl)
}

func (gw *Gateway) registerParkedCall(gatewayKeyID, callID, accountID, sessionID, model, round string, ttl time.Duration, proof ...toolProof) {
	if callID == "" || accountID == "" {
		return
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	tr := gw.tracker()
	if tr.IsFenced(accountID) {
		return
	}
	now := time.Now()
	exp := now.Add(ttl)

	gw.parkedMu.Lock()
	if gw.parkedCalls == nil {
		gw.parkedCalls = make(map[string]parkedCallRoute)
	}
	if gw.callAffinity == nil {
		gw.callAffinity = make(map[string]parkedCallRoute)
	}
	if now.Sub(gw.lastSweepAt) >= 15*time.Second {
		gw.lastSweepAt = now
		for id, r := range gw.parkedCalls {
			if now.After(r.expiresAt) {
				delete(gw.parkedCalls, id)
				tr.deleteParked(id)
			}
		}
		for id, r := range gw.callAffinity {
			if now.After(r.expiresAt) {
				delete(gw.callAffinity, id)
			}
		}
		for id, r := range gw.sessionAffinity {
			if now.After(r.expiresAt) {
				delete(gw.sessionAffinity, id)
			}
		}
	}
	if _, exists := gw.parkedCalls[callID]; !exists && len(gw.parkedCalls) >= maxParkedRoutes {
		if oldID := evictOldestRoute(gw.parkedCalls); oldID != "" {
			tr.deleteParked(oldID)
		}
	}
	if _, exists := gw.callAffinity[callID]; !exists && len(gw.callAffinity) >= maxAffinityRoutes {
		evictOldestRoute(gw.callAffinity)
	}
	var signature toolProof
	if len(proof) > 0 {
		signature = proof[0]
	}
	route := parkedCallRoute{
		match: signature.digest, position: signature.position,
		round:        round,
		gatewayKeyID: gatewayKeyID,
		accountID:    accountID,
		sessionID:    sessionID,
		model:        model,
		expiresAt:    exp,
	}
	route.batch = gw.registerBatchLocked(callID, route)
	gw.parkedCalls[callID] = route
	gw.callAffinity[callID] = parkedCallRoute{
		batch:        route.batch,
		gatewayKeyID: gatewayKeyID,
		accountID:    accountID,
		sessionID:    sessionID,
		model:        model,
		expiresAt:    now.Add(30 * time.Minute),
	}
	tr.putParked(callID, accountID, exp)
	gw.parkedMu.Unlock()
}

func (gw *Gateway) peekToolCallRoutes(gatewayKeyID, reqModel string, callIDs []string) (stickyPod, stickySession string, isLiveWakeup bool) {
	if len(callIDs) == 0 {
		return "", "", false
	}
	now := time.Now()
	tr := gw.tracker()
	reqBase := provider.BaseModelID(reqModel)

	gw.parkedMu.Lock()
	defer gw.parkedMu.Unlock()

	for _, callID := range callIDs {
		if callID == "" {
			continue
		}
		if gw.parkedCalls != nil {
			if r, exists := gw.parkedCalls[callID]; exists {
				if now.After(r.expiresAt) {
					delete(gw.parkedCalls, callID)
					tr.deleteParked(callID)
				} else if r.gatewayKeyID == "" || gatewayKeyID == "" || r.gatewayKeyID == gatewayKeyID {
					// A live PTY cannot switch models mid-session: if caller switched model on tool_result,
					// downgrade to cold replay so scheduler enforces the new model's account eligibility!
					modelCompatible := r.model == "" || reqBase == "" || provider.BaseModelID(r.model) == reqBase
					if modelCompatible && !isLiveWakeup {
						stickyPod = r.accountID
						stickySession = r.sessionID
						isLiveWakeup = true
					}
					continue
				} else {
					continue
				}
			}
		}
		if !isLiveWakeup && stickyPod == "" && gw.callAffinity != nil {
			if r, exists := gw.callAffinity[callID]; exists {
				if now.After(r.expiresAt) {
					delete(gw.callAffinity, callID)
				} else if r.gatewayKeyID == "" || gatewayKeyID == "" || r.gatewayKeyID == gatewayKeyID {
					stickyPod = r.accountID
				}
			}
		}
	}
	return stickyPod, stickySession, isLiveWakeup
}

func (gw *Gateway) consumeToolCallRoutes(gatewayKeyID string, callIDs []string) {
	gw.consumeToolBatch(gatewayKeyID, callIDs, nil)
}

func (gw *Gateway) consumeToolBatch(gatewayKeyID string, callIDs []string, expected *toolBatch) {
	if len(callIDs) == 0 {
		return
	}
	tr := gw.tracker()
	gw.parkedMu.Lock()
	for _, callID := range callIDs {
		if gw.parkedCalls == nil {
			break
		}
		if r, exists := gw.parkedCalls[callID]; exists && (expected == nil || expected == r.batch) {
			if r.gatewayKeyID == "" || gatewayKeyID == "" || r.gatewayKeyID == gatewayKeyID {
				delete(gw.parkedCalls, callID)
				tr.deleteParked(callID)
			}
		}
	}
	gw.parkedMu.Unlock()
}

// PurgeAccount clears parked tool routes, soft affinity, load tracker state, and pooled HTTP transports for a deleted/rotated account.
func (gw *Gateway) PurgeAccount(accountID string) {
	if gw == nil || accountID == "" {
		return
	}
	gw.parkedMu.Lock()
	for id, r := range gw.parkedCalls {
		if r.accountID == accountID {
			delete(gw.parkedCalls, id)
		}
	}
	for id, r := range gw.callAffinity {
		if r.accountID == accountID {
			// Drop all routing information. Keep only the bounded record of
			// which calls must be supplied together for a cold replay.
			gw.callAffinity[id] = parkedCallRoute{gatewayKeyID: r.gatewayKeyID, batch: r.batch, expiresAt: r.expiresAt}
		}
	}
	for id, r := range gw.sessionAffinity {
		if r.accountID == accountID {
			delete(gw.sessionAffinity, id)
		}
	}
	gw.parkedMu.Unlock()
	gw.ClearProxyBackoff(accountID)
	gw.tracker().PurgeAccount(accountID)
	if gw.OnPurgeAccount != nil {
		gw.OnPurgeAccount(accountID)
	}
}

func hashSessionAffinityKey(gatewayKeyID, hint string) string {
	hint = strings.TrimSpace(hint)
	if hint == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(gatewayKeyID + "\x00" + hint))
	return hex.EncodeToString(sum[:])
}

func extractClientSessionHint(r *http.Request, body []byte) string {
	for _, hdr := range []string{"Session-Id", "X-Session-Id", "Conversation-Id", "Thread-Id"} {
		if v := strings.TrimSpace(r.Header.Get(hdr)); v != "" && len(v) <= 256 {
			return v
		}
	}
	var parsed struct {
		Metadata struct {
			UserID string `json:"user_id"`
		} `json:"metadata"`
		ClientMetadata map[string]any `json:"client_metadata"`
		PromptCacheKey string         `json:"prompt_cache_key"`
		User           string         `json:"user"`
	}
	if json.Unmarshal(body, &parsed) != nil {
		return ""
	}
	if rawUID := strings.TrimSpace(parsed.Metadata.UserID); rawUID != "" && len(rawUID) <= 1024 {
		if strings.HasPrefix(rawUID, "{") {
			var uidObj struct {
				SessionID string `json:"session_id"`
				DeviceID  string `json:"device_id"`
			}
			if json.Unmarshal([]byte(rawUID), &uidObj) == nil {
				if s := strings.TrimSpace(uidObj.SessionID); s != "" {
					return "cc_sess:" + s
				}
				if d := strings.TrimSpace(uidObj.DeviceID); d != "" {
					return "cc_dev:" + d
				}
			}
		}
		if idx := strings.Index(rawUID, "_session_"); idx >= 0 {
			if s := strings.TrimSpace(rawUID[idx+len("_session_"):]); s != "" {
				return "cc_sess:" + s
			}
		}
		return "meta_uid:" + rawUID
	}
	if pck := strings.TrimSpace(parsed.PromptCacheKey); pck != "" && len(pck) <= 256 {
		return "pck:" + pck
	}
	for _, k := range []string{"session_id", "thread_id"} {
		if v, _ := parsed.ClientMetadata[k].(string); strings.TrimSpace(v) != "" && len(v) <= 256 {
			return strings.TrimSpace(v)
		}
	}
	if u := strings.TrimSpace(parsed.User); u != "" && len(u) <= 256 {
		return "user:" + u
	}
	return ""
}

func extractTurnMetaField(raw any, field string) string {
	switch v := raw.(type) {
	case string:
		v = strings.TrimSpace(v)
		if v == "" || v[0] != '{' {
			return ""
		}
		var meta map[string]any
		if json.Unmarshal([]byte(v), &meta) == nil {
			if s, _ := meta[field].(string); strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	case map[string]any:
		if s, _ := v[field].(string); strings.TrimSpace(s) != "" {
			return strings.TrimSpace(s)
		}
	}
	return ""
}

// extractCodexThreadHint extracts a Codex request's own thread_id from
// X-Codex-Turn-Metadata (or client_metadata) so successful parent turns record
// thread_id affinity even when prompt_cache_key differs or is absent.
func extractCodexThreadHint(r *http.Request, body []byte) string {
	if tid := extractTurnMetaField(r.Header.Get("X-Codex-Turn-Metadata"), "thread_id"); tid != "" && len(tid) <= 256 {
		return tid
	}
	if len(body) == 0 || !bytes.Contains(body, []byte("thread_id")) {
		return ""
	}
	var parsed struct {
		ClientMetadata map[string]any `json:"client_metadata"`
	}
	if json.Unmarshal(body, &parsed) != nil || parsed.ClientMetadata == nil {
		return ""
	}
	if tid, _ := parsed.ClientMetadata["thread_id"].(string); strings.TrimSpace(tid) != "" && len(tid) <= 256 {
		return strings.TrimSpace(tid)
	}
	if tid := extractTurnMetaField(parsed.ClientMetadata["x-codex-turn-metadata"], "thread_id"); tid != "" && len(tid) <= 256 {
		return tid
	}
	return ""
}

// extractCodexParentThreadHint extracts a MultiAgentV2 subagent's parent thread
// ID (matching Magpie's leadFirst) so newly spawned subagents route to the same
// Codex account that sealed their amsg_* task/message payload.
func extractCodexParentThreadHint(r *http.Request, body []byte) string {
	if v := strings.TrimSpace(r.Header.Get("X-Codex-Parent-Thread-Id")); v != "" && len(v) <= 256 {
		return v
	}
	if p := extractTurnMetaField(r.Header.Get("X-Codex-Turn-Metadata"), "parent_thread_id"); p != "" && len(p) <= 256 {
		return p
	}
	if len(body) == 0 || !bytes.Contains(body, []byte("parent_thread_id")) {
		return ""
	}
	var parsed struct {
		ClientMetadata map[string]any `json:"client_metadata"`
	}
	if json.Unmarshal(body, &parsed) != nil || parsed.ClientMetadata == nil {
		return ""
	}
	if p, _ := parsed.ClientMetadata["parent_thread_id"].(string); strings.TrimSpace(p) != "" && len(p) <= 256 {
		return strings.TrimSpace(p)
	}
	if p := extractTurnMetaField(parsed.ClientMetadata["x-codex-turn-metadata"], "parent_thread_id"); p != "" && len(p) <= 256 {
		return p
	}
	return ""
}

func (gw *Gateway) peekSessionAffinity(gatewayKeyID, affKey string) string {
	if affKey == "" {
		return ""
	}
	now := time.Now()
	gw.parkedMu.Lock()
	defer gw.parkedMu.Unlock()
	if gw.sessionAffinity == nil {
		return ""
	}
	r, exists := gw.sessionAffinity[affKey]
	if !exists {
		return ""
	}
	if now.After(r.expiresAt) {
		delete(gw.sessionAffinity, affKey)
		return ""
	}
	if r.gatewayKeyID != "" && gatewayKeyID != "" && r.gatewayKeyID != gatewayKeyID {
		return ""
	}
	return r.accountID
}

const affinityTTL = 30 * time.Minute

// Only discard the failed attempt's soft binding. Another request may have
// answered this session in the meantime, even on the same account.
func (gw *Gateway) forgetUnanswered(key, account string, started time.Time) {
	if key == "" {
		return
	}
	gw.parkedMu.Lock()
	defer gw.parkedMu.Unlock()
	if old, ok := gw.sessionAffinity[key]; ok && old.accountID == account && !old.expiresAt.After(started.Add(affinityTTL)) {
		delete(gw.sessionAffinity, key)
	}
}

func (gw *Gateway) recordSessionAffinity(gatewayKeyID, affKey, accountID, model string) {
	if affKey == "" || accountID == "" {
		return
	}
	if gw.tracker().IsFenced(accountID) {
		return
	}
	now := time.Now()
	gw.parkedMu.Lock()
	if gw.sessionAffinity == nil {
		gw.sessionAffinity = make(map[string]parkedCallRoute)
	}
	if _, exists := gw.sessionAffinity[affKey]; !exists && len(gw.sessionAffinity) >= maxAffinityRoutes {
		evictOldestRoute(gw.sessionAffinity)
	}
	gw.sessionAffinity[affKey] = parkedCallRoute{
		gatewayKeyID: gatewayKeyID,
		accountID:    accountID,
		model:        model,
		expiresAt:    now.Add(affinityTTL),
	}
	gw.parkedMu.Unlock()
}

func (gw *Gateway) acquireKeyConcurrency(key *store.GatewayKey) (ok bool, retryAfterSec int) {
	if key == nil {
		return true, 0
	}
	now := time.Now()
	gw.rateMu.Lock()
	defer gw.rateMu.Unlock()
	if gw.keyLimits == nil {
		gw.keyLimits = make(map[string]*keyRateState)
	}
	st := gw.keyLimits[key.ID]
	if st == nil {
		st = &keyRateState{windowStart: now}
		gw.keyLimits[key.ID] = st
	}
	if elapsed := now.Sub(st.windowStart); elapsed >= time.Minute {
		st.windowStart = now
		st.windowCount = 0
	}
	if key.ConcurrencyLimit > 0 && st.inFlight >= key.ConcurrencyLimit {
		return false, 2
	}
	if key.RPMLimit > 0 && st.windowCount >= key.RPMLimit {
		rem := int(math.Ceil((time.Minute - now.Sub(st.windowStart)).Seconds()))
		if rem < 1 {
			rem = 1
		}
		return false, rem
	}
	st.inFlight++
	return true, 0
}

func (gw *Gateway) commitKeyRPM(key *store.GatewayKey) (ok bool, retryAfterSec int) {
	if key == nil || key.RPMLimit <= 0 {
		return true, 0
	}
	now := time.Now()
	gw.rateMu.Lock()
	defer gw.rateMu.Unlock()
	st := gw.keyLimits[key.ID]
	if st == nil {
		st = &keyRateState{windowStart: now}
		gw.keyLimits[key.ID] = st
	}
	if now.Sub(st.windowStart) >= time.Minute {
		st.windowStart = now
		st.windowCount = 0
	}
	if st.windowCount >= key.RPMLimit {
		rem := int(math.Ceil((time.Minute - now.Sub(st.windowStart)).Seconds()))
		if rem < 1 {
			rem = 1
		}
		return false, rem
	}
	st.windowCount++
	return true, 0
}

func (gw *Gateway) releaseKeyConcurrency(keyID string) {
	if keyID == "" {
		return
	}
	gw.rateMu.Lock()
	if st := gw.keyLimits[keyID]; st != nil && st.inFlight > 0 {
		st.inFlight--
	}
	gw.rateMu.Unlock()
}

func (gw *Gateway) Register(mux *http.ServeMux) {
	mux.HandleFunc("/v1/messages", gw.handleTurn)
	mux.HandleFunc("/v1/chat/completions", gw.handleTurn)
	mux.HandleFunc("/v1/responses", gw.handleResponsesEntry)
	mux.HandleFunc("/v1/responses/compact", gw.handleTurn)
	mux.HandleFunc("/responses/compact", gw.handleTurn)
	mux.HandleFunc("/v1/models", gw.handleModels)
	mux.HandleFunc("/v1beta/models", gw.handleGeminiModels)
	mux.HandleFunc("/v1beta/models/", gw.handleGeminiModelCall)
}

func extractAPIKey(r *http.Request) string {
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		if k := strings.TrimSpace(auth[7:]); k != "" {
			return k
		}
	}
	if k := strings.TrimSpace(r.Header.Get("x-api-key")); k != "" {
		return k
	}
	if k := strings.TrimSpace(r.Header.Get("x-goog-api-key")); k != "" {
		return k
	}
	return strings.TrimSpace(r.URL.Query().Get("key"))
}

func (gw *Gateway) handleModels(w http.ResponseWriter, r *http.Request) {
	keyRec, err := gw.Store.LookupGatewayKey(r.Context(), extractAPIKey(r))
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "authentication_error", "invalid_api_key", "invalid or missing apiary gateway key")
		return
	}
	var models []provider.ModelOption
	if gw.ModelsForGroupFunc != nil {
		ms, merr := gw.ModelsForGroupFunc(r.Context(), keyRec.BoundGroupID)
		if merr != nil {
			writeErr(w, http.StatusInternalServerError, "api_error", "models_error", merr.Error())
			return
		}
		models = ms
	} else if keyRec.BoundGroupID != "" {
		// Fail closed: a group-bound key must never see the global catalog.
		models = []provider.ModelOption{}
	} else if gw.ModelsFunc != nil {
		ms, merr := gw.ModelsFunc(r.Context())
		if merr != nil {
			writeErr(w, http.StatusInternalServerError, "api_error", "models_error", merr.Error())
			return
		}
		models = ms
	} else {
		models = provider.BuiltinModels(provider.ProviderClaudeCode)
	}
	data := make([]map[string]any, 0, len(models))
	seen := make(map[string]bool, len(models))
	for _, m := range models {
		if m.ID == "" || seen[m.ID] {
			continue
		}
		prov := m.Provider
		if prov == "" {
			prov = inferProvider(m.ID)
		}
		if len(keyRec.AllowedProviders) > 0 && !slices.Contains(keyRec.AllowedProviders, string(prov)) {
			continue
		}
		seen[m.ID] = true
		owner := "anthropic"
		switch prov {
		case provider.ProviderCodex:
			owner = "openai"
		case provider.ProviderGrok:
			owner = "xai"
		case provider.ProviderAgy:
			owner = "antigravity"
		case provider.ProviderGemini:
			owner = "google"
		}
		entry := map[string]any{"id": m.ID, "object": "model", "owned_by": owner}
		if prov == provider.ProviderAgy {
			entry["context_length"] = provider.AgyContextLength(m.ID)
		}
		data = append(data, entry)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"object": "list",
		"data":   data,
	})
}

func (gw *Gateway) handleTurn(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	keyRec, err := gw.Store.LookupGatewayKey(r.Context(), extractAPIKey(r))
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "authentication_error", "invalid_api_key", "invalid or missing apiary gateway key")
		return
	}

	hold := &bodyReservation{gw: gw}
	if local, ok := r.Body.(*bytesReadCloser); ok {
		hold = local.hold
	} else {
		defer hold.release()
	}
	inspectable, failure := hold.readHTTP(w, r)
	if failure != nil {
		kind := "invalid_request_error"
		if failure.status == http.StatusServiceUnavailable {
			kind = "server_error"
		}
		writeErr(w, failure.status, kind, failure.code, failure.msg)
		return
	}

	var history *historyTurn
	originalBody := inspectable
	// Compaction can name a previous turn just like a generation. Expand it
	// before inspection and routing, while the gateway still owns the history.
	switch r.URL.Path {
	case "/v1/responses", "/v1/responses/compact", "/responses/compact":
		scope := historyScope{key: keyRec.ID, group: keyRec.BoundGroupID}
		if ws, ok := w.(*wsSSEBridgeWriter); ok {
			scope.socket = ws.socketID
		}
		inspectable, history, err = gw.history.prepareReserved(scope, inspectable, false, hold)
		if err != nil {
			status, code := historyError(err)
			writeErr(w, status, historyErrorType(err), code, err.Error())
			return
		}
	}
	var meta struct {
		Stream bool
		Model  string `json:"model"`
	}
	_ = json.Unmarshal(inspectable, &meta)
	if strings.HasSuffix(r.URL.Path, "/responses/compact") {
		meta.Stream = false
	}
	reqID := r.Header.Get("X-Request-Id")
	if reqID == "" {
		reqID = r.Header.Get("X-Oneapi-Request-Id")
	}

	if reqID == "" {
		reqID = uuid.NewString()
	}
	// 1. Pre-flight L1 + L2 guard (Fail-Closed). Blocked requests return 400 immediately and NEVER retry/switch accounts.
	if gw.Guard != nil {
		dec := gw.Guard.Inspect(r.Context(), inspectable)
		if dec.Blocked || dec.ShadowHit || dec.SoftAlert {
			action := "SOFT_ALERT"
			if dec.Blocked {
				action = "BLOCK"
			}
			_ = gw.Store.RecordGuardEvent(r.Context(), store.GuardEvent{
				RequestID:    reqID,
				GatewayKeyID: keyRec.ID,
				Model:        meta.Model,
				Layer:        dec.Layer,
				Action:       action,
				Shadow:       dec.ShadowHit,
				Rule:         dec.Rule,
				LatencyMs:    dec.LatencyMs,
			})
		}
		if dec.Blocked {
			writeErr(w, http.StatusBadRequest, "invalid_request_error", "content_policy_violation",
				"Request rejected by upstream safety policy.")
			return
		}
	}

	prov, strippedModel, explicitProv := provider.InferProviderExplicit(meta.Model)
	if strippedModel != "" {
		meta.Model = strippedModel
	}
	if strings.TrimSpace(meta.Model) == "" && prov == provider.ProviderClaudeCode {
		meta.Model = "claude-sonnet-4-5"
	}
	if explicitProv && len(keyRec.AllowedProviders) > 0 && !slices.Contains(keyRec.AllowedProviders, string(prov)) {
		writeErr(w, http.StatusForbidden, "permission_error", "provider_not_allowed",
			"Gateway key is not authorized for provider "+string(prov)+".")
		return
	}

	// Strip all untrusted internal routing headers from external clients before server-authoritative assignment.
	r.Header.Del("X-Apiary-Sticky-Pod")
	r.Header.Del("X-Apiary-Checkpoint")
	r.Header.Del("X-Apiary-Session-Id")
	r.Header.Del("X-Apiary-Run-Mode")
	r.Header.Del("X-Apiary-Gateway-Key-Id")
	r.Header.Set("X-Apiary-Gateway-Key-Id", keyRec.ID)

	if provider.ProtocolForPath(r.URL.Path) == provider.ProtocolChat {
		inspectable = repairChatBody(inspectable, false)
	}
	clientCallIDs := extractIncomingToolUseIDs(inspectable)
	incomingCallIDs := clientCallIDs
	stickyPod, stickySession, isToolWakeup := gw.peekToolCallRoutes(keyRec.ID, meta.Model, incomingCallIDs)
	affKey := hashSessionAffinityKey(keyRec.ID, extractClientSessionHint(r, inspectable))
	var codexThreadAffKey string
	if !explicitProv || prov == provider.ProviderCodex {
		if tid := extractCodexThreadHint(r, inspectable); tid != "" {
			codexThreadAffKey = hashSessionAffinityKey(keyRec.ID, tid)
		}
	}
	if !isToolWakeup && len(clientCallIDs) > 0 && (!explicitProv || prov == provider.ProviderClaudeCode || prov == provider.ProviderAgy) {
		if ids := gw.remapToolIDs(keyRec.ID, affKey, meta.Model, r.URL.Path, inspectable, clientCallIDs); len(ids) > 0 {
			if pod, sid, live := gw.peekToolCallRoutes(keyRec.ID, meta.Model, ids); live {
				incomingCallIDs, stickyPod, stickySession, isToolWakeup = ids, pod, sid, true
			}
		}
	}
	// Alma can append assistant and user notes after a tool result. Only a
	// live Agy route can distinguish these from a completed historical turn.
	if len(clientCallIDs) == 0 && (!explicitProv || prov == provider.ProviderAgy) && gw.hasToolMatchPrefix(keyRec.ID, meta.Model, "agy-") {
		notes := extractToolUseIDs(inspectable, true)
		if len(notes) > 0 {
			ids := notes
			pod, sid, live := gw.peekToolCallRoutes(keyRec.ID, meta.Model, ids)
			if !live {
				ids = gw.remapToolIDs(keyRec.ID, affKey, meta.Model, r.URL.Path, inspectable, notes)
				pod, sid, live = gw.peekToolCallRoutes(keyRec.ID, meta.Model, ids)
			}
			if live && strings.HasPrefix(sid, "agysess_") {
				clientCallIDs, incomingCallIDs, stickyPod, stickySession, isToolWakeup = notes, ids, pod, sid, true
			}
		}
	}
	if !isToolWakeup && stickyPod == "" && affKey != "" {
		stickyPod = gw.peekSessionAffinity(keyRec.ID, affKey)
	}
	if !isToolWakeup && stickyPod == "" && codexThreadAffKey != "" && codexThreadAffKey != affKey {
		stickyPod = gw.peekSessionAffinity(keyRec.ID, codexThreadAffKey)
	}
	if !isToolWakeup && stickyPod == "" && (!explicitProv || prov == provider.ProviderCodex) {
		if parentThread := extractCodexParentThreadHint(r, inspectable); parentThread != "" {
			for _, candidateHint := range []string{parentThread, "pck:" + parentThread} {
				if pod := gw.peekSessionAffinity(keyRec.ID, hashSessionAffinityKey(keyRec.ID, candidateHint)); pod != "" {
					stickyPod = pod
					break
				}
			}
		}
	}

	seats, err := gw.seatsForModel(r.Context(), meta.Model)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "api_error", "scheduler_error", err.Error())
		return
	}

	now := time.Now()
	preferred := prov
	reqCtx := scheduler.RequestContext{
		Provider: prov, RequiredGroupID: keyRec.BoundGroupID, Model: meta.Model,
		StickyPodID: stickyPod, IsToolWakeup: isToolWakeup, Now: now,
	}
	var checkpoint store.CheckpointWriter
	watchCheckpoint := strings.HasSuffix(r.URL.Path, "/responses/compact")
	if watchCheckpoint || r.URL.Path == "/v1/responses" {
		digests, trigger := checkpointInput(inspectable)
		watchCheckpoint = watchCheckpoint || trigger
		checkpoint, err = gw.Store.LatestCheckpoint(r.Context(), digests)
		if err != nil {
			writeErr(w, 503, "api_error", "checkpoint_lookup_failed", "Could not verify the compaction's original account.")
			return
		}
	}
	if checkpoint.AccountID != "" && !gw.routeCheckpoint(checkpoint, seats, &reqCtx, keyRec, explicitProv) {
		var trimmed []byte
		if !watchCheckpoint && compactionAside(r.Header, inspectable, meta.Model) {
			trimmed, _ = withoutCompaction(inspectable)
		}
		if len(trimmed) == 0 {
			writeErr(w, 400, "invalid_request_error", "compaction_account_unavailable", "This conversation was compacted natively. The original account is unavailable for the requested model. Resend the full conversation.")
			return
		}
		inspectable, checkpoint = trimmed, store.CheckpointWriter{}
		if history != nil {
			// The auxiliary response branches from exactly what it saw.
			_, history, err = gw.history.prepareReserved(history.scope, inspectable, false, hold)
			if err != nil {
				status, code := historyError(err)
				writeErr(w, status, "invalid_request_error", code, err.Error())
				return
			}
		}
	}
	if !explicitProv {
		if checkpoint.AccountID != "" {
			prov = checkpoint.Provider
		} else {
			prov = resolveBareProvider(prov, meta.Model, keyRec.BoundGroupID, keyRec.AllowedProviders, stickyPod, isToolWakeup, seats, now)
		}
		if len(keyRec.AllowedProviders) > 0 && !slices.Contains(keyRec.AllowedProviders, string(prov)) {
			writeErr(w, http.StatusForbidden, "permission_error", "provider_not_allowed",
				"Gateway key is not authorized for provider "+string(prov)+".")
			return
		}
	}

	// Other workers have smaller request readers. Never truncate a large
	// media turn or dispatch it to a provider that cannot accept it.
	if prov != provider.ProviderAgy && len(inspectable) > guard.MaxInspectBytes {
		writeErr(w, 413, "invalid_request_error", "request_too_large", "request exceeds the provider limit of 16 MiB")
		return
	}
	// A rotated, expired or model-incompatible route cannot authorize
	// a result-only cold turn. Check the declarations before any new seat
	// can be claimed, even when the live route has disappeared.
	var wake *wakeupPart
	if len(incomingCallIDs) > 0 && (isToolWakeup || prov == provider.ProviderClaudeCode || prov == provider.ProviderAgy || gw.knownToolBatch(keyRec.ID, incomingCallIDs)) {
		wake = gw.matchWakeupPart(keyRec.ID, stickyPod, stickySession, incomingCallIDs, clientCallIDs, inspectable)
		if wake.invalid || !isToolWakeup && !wake.replayable || prov == provider.ProviderAgy && wake.partial {
			writeErr(w, 400, "invalid_request_error", "incomplete_tool_results", "Resend the tool call history and all results together.")
			return
		}
	}
	if ok, retryAfter := gw.acquireKeyConcurrency(keyRec); !ok {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		writeErr(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_key_rate_limited",
			"Gateway key RPM or concurrency limit exceeded.")
		return
	}
	defer gw.releaseKeyConcurrency(keyRec.ID)

	reqCtx.Provider, reqCtx.RequireCatalog = prov, prov != preferred
	tr := gw.tracker()
	reqCtx.Drain = &tr.drain
	qLimit := gw.QueueLimit
	if qLimit == 0 {
		qLimit = DefaultQueueLimit
	}
	qWait := gw.QueueWait
	if qWait <= 0 {
		qWait = DefaultQueueWait
	}

	var (
		claimedSeat    scheduler.Seat
		claimedRelease func()
		haveClaim      bool
		joinedWakeup   bool
	)

	// 2a. Live Tool-Wakeup Pinning: if stickyPod is online and either free or temporarily at MaxActive,
	// claim or wait specifically for stickyPod BEFORE ever failing over to another pod (prevents cross-pod session leak & orphan parks).
	if isToolWakeup && stickyPod != "" {
		if r.URL.Path == "/v1/responses" {
			wake.readInput(originalBody)
		}
		if stickySeat, found := scheduler.FindSeat(seats, stickyPod); found {
			// Use the same live reservation after waiting. A sibling can join
			// even when the collector already occupies the last slot.
			claimWakeup := func(seat scheduler.Seat, req scheduler.RequestContext) func() {
				seat.ActiveConcurrency = 0 // tryWakeup checks the live counter under lock.
				if !seat.Eligible(req) {
					return nil
				}
				rel, joined := tr.tryWakeup(seat, stickySession, incomingCallIDs, wake)
				joinedWakeup = joined
				return rel
			}
			if rel := claimWakeup(stickySeat, reqCtx); rel != nil {
				claimedSeat, claimedRelease, haveClaim = stickySeat, rel, true
			}
			if !haveClaim && gw.QueueLimit >= 0 && (stickySeat.Waitable(reqCtx) || stickySeat.Eligible(reqCtx)) {
				if !tr.TryEnterQueue(reqCtx.RequiredGroupID, qLimit) {
					w.Header().Set("Retry-After", "2")
					writeErr(w, http.StatusTooManyRequests, "rate_limit_error", "queue_full",
						"Gateway wait queue is full; please retry shortly.")
					return
				}
				stickyWait := min(qWait, 10*time.Second)
				sSeat, sRel, sOK, werr := gw.waitForSeatAndAcquire(r.Context(), reqCtx, claimWakeup, stickyWait)
				tr.LeaveQueue(reqCtx.RequiredGroupID)
				if r.Context().Err() != nil {
					if sRel != nil {
						sRel()
					}
					return
				}
				if werr != nil {
					writeErr(w, http.StatusInternalServerError, "api_error", "scheduler_error", werr.Error())
					return
				}
				if sOK {
					claimedSeat, claimedRelease, haveClaim = sSeat, sRel, true
				} else {
					// The original seat may have gone offline during the wait.
					seats, err = gw.seatsForModel(r.Context(), meta.Model)
					if err != nil {
						writeErr(w, 500, "api_error", "scheduler_error", err.Error())
						return
					}
					reqCtx.Now = time.Now()
				}
			}
		}
		if !haveClaim {
			// Capacity, a fence, or a wait timeout does not invalidate a
			// parked process. Never send a partial batch to a fresh one.
			original, online := scheduler.FindSeat(seats, stickyPod)
			if tr.IsFenced(stickyPod) || online && (original.Waitable(reqCtx) || original.Eligible(reqCtx)) {
				w.Header().Set("Retry-After", "2")
				writeErr(w, 429, "rate_limit_error", "hive_busy", "The original worker is busy. Retry the tool results shortly.")
				return
			}
			if !wake.replayable {
				writeErr(w, 400, "invalid_request_error", "incomplete_tool_results", "The original worker is unavailable. Resend full history and all tool results together.")
				return
			}
			isToolWakeup = false
			stickySession = ""
			reqCtx.IsToolWakeup = false
		}
	}

	// 2b. Normal Atomic Pick + Bounded Wait Queue (with anti-barging and zero thundering-herd over-allocation).
	// Also wait for seats in brief cooldown (<= 10s) matching Magpie's
	// patience behavior so single-account groups don't burst 429s during transient overload rests.
	const shortCooldownWaitCap = 10 * time.Second
	if !haveClaim {
		_, hasShortCD := scheduler.HasShortCooldownSeat(seats, reqCtx, shortCooldownWaitCap)
		if seat, rel, ok := pickAndAcquire(seats, reqCtx, gw.Strategy, tr, false, nil); ok {
			claimedSeat, claimedRelease, haveClaim = seat, rel, true
		} else if gw.QueueLimit >= 0 && (scheduler.HasWaitableSeat(seats, reqCtx) || hasShortCD || len(scheduler.Pick(seats, reqCtx, gw.Strategy)) > 0) {
			if !tr.TryEnterQueue(reqCtx.RequiredGroupID, qLimit) {
				w.Header().Set("Retry-After", "2")
				writeErr(w, http.StatusTooManyRequests, "rate_limit_error", "queue_full",
					"Gateway wait queue is full; please retry shortly.")
				return
			}
			wSeat, wRel, wOK, werr := gw.waitForSeatAndAcquire(r.Context(), reqCtx, nil, qWait)
			tr.LeaveQueue(reqCtx.RequiredGroupID)
			if r.Context().Err() != nil {
				if wRel != nil {
					wRel()
				}
				return
			}
			if werr != nil {
				writeErr(w, http.StatusInternalServerError, "api_error", "scheduler_error", werr.Error())
				return
			}
			if wOK {
				claimedSeat, claimedRelease, haveClaim = wSeat, wRel, true
			}
		}
	}

	// 2c. Magpie-style speculative cooldown probe: re-read fresh seats so a key that waited in the
	// queue never probes an account whose group/auth/quota changed while waiting.
	if !haveClaim {
		if freshSeats, serr := gw.seatsForModel(r.Context(), meta.Model); serr == nil {
			seats = freshSeats
		}
		reqCtx.Now = time.Now()
		if pSeat, pRel, pOK := gw.pickCooldownProbeAndAcquire(seats, reqCtx, tr); pOK {
			claimedSeat, claimedRelease, haveClaim = pSeat, pRel, true
		}
	}

	if !haveClaim {
		if wait := overloadWait(seats, reqCtx); wait > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(wait.Seconds()))))
			writeErr(w, 529, "overloaded_error", "server_is_overloaded", "All available accounts are waiting for the upstream overload to clear.")
			return
		}
		if checkpoint.AccountID != "" && checkpointBusy(w, checkpoint.AccountID, seats, reqCtx) {
			return
		}
		reason := scheduler.DiagnoseUnavailable(seats, reqCtx)
		w.Header().Set("Retry-After", "2")
		writeErr(w, http.StatusTooManyRequests, "rate_limit_error", "no_available_hive",
			"No eligible Hive Pod available for the requested model family ("+reason+").")
		return
	}

	// Commit GatewayKey RPM only once an eligible seat has actually been acquired!
	if ok, retryAfter := gw.commitKeyRPM(keyRec); !ok {
		claimedRelease()
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		writeErr(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_key_rate_limited",
			"Gateway key RPM limit exceeded.")
		return
	}

	// 3. Forward decoded JSON with controlled failover (strictly no retry on 400 safety/policy violations).
	if gw.Traffic != nil {
		gw.Traffic.RecordRequest(time.Now())
	}
	var held *heldStream
	_, ws := w.(*wsSSEBridgeWriter)
	_, gemini := w.(*geminiResponseAdapter)
	if meta.Stream && !ws && !gemini {
		held = &heldStream{ResponseWriter: w, protocol: provider.ProtocolForPath(r.URL.Path), model: meta.Model}
		w = held
		defer held.finish()
	}
	tried := make(map[string]bool, 4)
	busy529Seats := make(map[string]time.Time, 4)
	var plainForbiddenSeats []string
	var patienceDeadline time.Time
	lastCode := 0
	var retryHeaders, lastHeaders map[string]string
	overloadRounds := 0
	serverErrAttempts := 0

	for {
		seat := claimedSeat
		release := claimedRelease
		tried[seat.AccountID] = true

		var turnIn, turnOut, turnCC, turnCR int64
		var turnErrCode, turnErrMsg, turnErrRaw string
		var parkedViaCallback, keepParked bool
		var nextRound string
		parkTTL := 5 * time.Minute
		if seat.Provider == provider.ProviderAgy {
			parkTTL = agybridge.ParkTimeout()
		}
		position := 0
		retryHeaders = nil
		turnCtx := withParkedCallback(r.Context(), func(callID, sessionID string, match ...string) {
			parkedViaCallback = true
			if nextRound == "" {
				nextRound = callID
			}
			gw.registerParkedCall(keyRec.ID, callID, seat.AccountID, sessionID, meta.Model, nextRound, parkTTL, toolProof{firstNonEmpty(match...), position})
			position++
		})
		if held != nil {
			turnCtx = context.WithValue(turnCtx, heldStreamKey{}, held)
		}
		if checkpoint.AccountID != "" {
			turnCtx = context.WithValue(turnCtx, checkpointKey{}, true)
			if seat.AccountID != checkpoint.AccountID {
				turnCtx = context.WithValue(turnCtx, checkpointReaderKey{}, true)
			}
		}
		var rejectedSignIn string
		if seat.Provider == provider.ProviderCodex {
			turnCtx = context.WithValue(turnCtx, codexRejectionKey{}, &rejectedSignIn)
		}
		turnCtx = gw.withReasoningCarry(turnCtx, seat, keyRec.ID, keyRec.BoundGroupID, affKey)
		turnCtx = context.WithValue(turnCtx, retryHeadersKey{}, &retryHeaders)
		turnCtx = withUsageCallback(turnCtx, func(inTok, outTok, ccTok, crTok int64) {
			turnIn, turnOut, turnCC, turnCR = inTok, outTok, ccTok, crTok
		})
		turnCtx = withErrorCallback(turnCtx, func(eCode, eMsg, rawBody string) {
			turnErrCode, turnErrMsg, turnErrRaw = eCode, eMsg, rawBody
		})
		if gw.OnQuotaUpdate != nil {
			accID := seat.AccountID
			turnCtx = withQuotaCallback(turnCtx, func(rep *provider.UsageReport) {
				if rep != nil {
					gw.OnQuotaUpdate(r.Context(), accID, rep)
				}
			})
		}
		if isToolWakeup && seat.AccountID == stickyPod && stickySession != "" {
			turnCtx = withInternalSessionID(turnCtx, stickySession)
			turnCtx = context.WithValue(turnCtx, wakeupPartKey{}, wake)
			if joinedWakeup {
				turnCtx = context.WithValue(turnCtx, joinWakeupKey{}, true)
			}
			turnCtx = context.WithValue(turnCtx, keepParkedKey{}, &keepParked)
			// Also set on r.Header temporarily ONLY when Forward is a custom test mock reading r.Header, cleared immediately after!
			r.Header.Set("X-Apiary-Session-Id", stickySession)
		} else {
			r.Header.Del("X-Apiary-Session-Id")
		}

		turnStart := time.Now()
		dst := w
		var capture *historyWriter
		var grok *reasoningAttempt
		if seat.Provider == provider.ProviderGrok && r.URL.Path == "/v1/responses" {
			grok, _ = turnCtx.Value(reasoningContextKey{}).(*reasoningAttempt)
		}
		if history != nil || watchCheckpoint || grok != nil {
			capture = &historyWriter{ResponseWriter: w, turn: history, grok: grok, watchCheckpoint: watchCheckpoint}
			if history == nil {
				// store:false still needs the digest. An empty scope prevents
				// retaining any conversation in the continuation cache.
				capture.turn = &historyTurn{}
			}
			dst = capture
		}
		tw := &telemetryResponseWriter{ResponseWriter: dst, startedAt: turnStart, protocol: provider.ProtocolForPath(r.URL.Path)}
		tw.tail.Model = meta.Model
		if ws, ok := w.(*wsSSEBridgeWriter); ok {
			ws.tail.Model = meta.Model
		}
		var out http.ResponseWriter = tw
		if r.URL.Path == "/v1/responses" {
			out = &publicResponsesWriter{
				telemetryResponseWriter: tw,
				allowExtra:              codexClient(r.Header),
				native:                  seat.Provider.NativeProtocol() == provider.ProtocolResponses,
			}
		}
		code, retryable := gw.Forward(turnCtx, seat, r, inspectable, out)
		if filter, ok := out.(*publicResponsesWriter); ok && !retryable {
			filter.finish()
		}
		// Honor the actual HTTP status written to the client (e.g. 502 from response translation),
		// but preserve 499 (client disconnect / cancel) even if SSE headers (200) were already flushed.
		if code != 499 && tw.statusCode > 0 {
			code = tw.statusCode
		}
		errCode, errMsg := tw.extractError(code)
		terminal := tw.terminal
		if !retryable && code >= 200 && code < 300 {
			ws, isWS := w.(*wsSSEBridgeWriter)
			if isWS {
				ws.flushTail()
				terminal = ws.terminal
				if e := ws.wholeFailed; e != nil {
					tw.sseStatus, errCode, errMsg = e.Status, e.Code, e.Message
				}
			}
			switch {
			case r.Context().Err() != nil || isWS && ws.writeErr != nil:
				code = 499
			case tw.sseStatus >= 400:
				// Headers were already sent. Keep the true stream failure
				// status for the request log and account policy.
				code = tw.sseStatus
			case terminal == "" && (isWS || tw.isSSE):
				code = http.StatusBadGateway
				errCode, errMsg = "upstream_stream_incomplete", "upstream stream ended before sending a terminal event"
				// A worker itself may disappear mid-reply. WS finish writes
				// the failure once, after the turn has been accounted for.
				if !isWS {
					_, _ = io.WriteString(w, "\n\n")
					if tw.protocol == provider.ProtocolResponses {
						_, _ = io.WriteString(w, "event: response.failed\ndata: "+string(tw.tail.Cut())+"\n\n")
					} else {
						c := newIRCollector(tw.protocol, meta.Model, true, w)
						c.failure = &provider.StreamError{Type: "api_error", Code: errCode, Message: errMsg, Status: code}
						c.writeFailure(errMsg)
					}
				}
			}
		}
		latencyMs := time.Since(turnStart).Milliseconds()
		if provider.IsPolicyRefusal(turnErrCode, "", turnErrMsg) {
			errCode, errMsg = turnErrCode, turnErrMsg
		}
		if turnErrCode != "" && (errCode == "" || errCode == http.StatusText(code)) {
			errCode = turnErrCode
		}
		if turnErrMsg != "" && errMsg == "" {
			errMsg = turnErrMsg
		}
		// Match Magpie's Canceled semantics: client-initiated disconnects (499) keep status_code=499
		// in request_logs but do not count as upstream failures in error-rate rollups.
		isErr := (code >= 400 && code != 499) || errCode != ""
		cancelled := terminal == "response.cancelled" || code == 499 || r.Context().Err() != nil
		answered := !cancelled && !retryable && !isErr && code >= 200 && code < 400
		if capture != nil && answered {
			if wake == nil || !wake.shared || capture.turn != nil && wake.mergeHistory(tr, capture.turn) {
				digest := capture.save(&gw.history)
				gw.recordCheckpoint(r.Context(), digest, seat)
			}
		}
		ttftMs := tw.ttftMs
		if !answered {
			ttftMs = 0
		} else if ttftMs > 0 {
			tokens, window := tw.decodeSample(turnOut, latencyMs)
			tr.speed.record(seat.AccountID, reqCtx.Model, ttftMs, tokens, window, time.Now())
		}
		// OpenAI input includes both cache reads and writes. Claude and
		// Agy already report newly processed input separately.
		if seat.Provider == provider.ProviderCodex || seat.Provider == provider.ProviderGrok {
			turnIn = max(0, turnIn-turnCC-turnCR)
		}
		r.Header.Del("X-Apiary-Session-Id")
		release()
		// Only consume parked call records once the Worker actually accepted the turn (!retryable && code != 499)
		// so queue_full, key rate limits, dial errors, or pre-accept cancels preserve the parked route for immediate retry!
		if !retryable && code != 499 && code != 400 && !keepParked && wake != nil && wake.origin != nil {
			// A shared response confirms that the worker accepted every
			// sibling, even if one client disconnected before reading it.
			consumed := incomingCallIDs
			if wake.shared {
				consumed = wake.order
			}
			gw.consumeToolBatch(keyRec.ID, consumed, wake.origin)
		}
		if answered {
			if affKey != "" {
				gw.recordSessionAffinity(keyRec.ID, affKey, seat.AccountID, meta.Model)
			}
			if seat.Provider == provider.ProviderCodex && codexThreadAffKey != "" && codexThreadAffKey != affKey {
				gw.recordSessionAffinity(keyRec.ID, codexThreadAffKey, seat.AccountID, meta.Model)
			}
		} else if !isToolWakeup && !strings.HasSuffix(r.URL.Path, "/responses/compact") && code != 499 && r.Context().Err() == nil &&
			(terminal == "response.cancelled" || errCode == "upstream_cancelled" || (!retryable && tw.isSSE && isErr && tw.statusCode < 400)) {
			gw.forgetUnanswered(affKey, seat.AccountID, turnStart)
			if seat.Provider == provider.ProviderCodex && codexThreadAffKey != "" && codexThreadAffKey != affKey {
				gw.forgetUnanswered(codexThreadAffKey, seat.AccountID, turnStart)
			}
		}

		if gw.Traffic != nil && (turnIn > 0 || turnOut > 0 || turnCC > 0 || turnCR > 0) {
			gw.Traffic.RecordTokens(time.Now(), turnIn, turnOut, turnCC, turnCR)
		}

		// Custom mock Forwarder header fallback (stripped before returning to external caller).
		if !parkedViaCallback {
			if rawIDs := strings.TrimSpace(w.Header().Get("X-Apiary-Tool-Call-Id")); rawIDs != "" {
				sid := strings.TrimSpace(w.Header().Get("X-Apiary-Session-Id"))
				for _, cid := range strings.Split(rawIDs, ",") {
					if cid = strings.TrimSpace(cid); cid != "" {
						if nextRound == "" {
							nextRound = cid
						}
						gw.registerParkedCall(keyRec.ID, cid, seat.AccountID, sid, meta.Model, nextRound, parkTTL)
					}
				}
			}
		}
		w.Header().Del("X-Apiary-Tool-Call-Id")
		w.Header().Del("X-Apiary-Session-Id")
		w.Header().Del("X-Apiary-Usage")

		statusForPolicy := code
		if isErr && code < 400 {
			statusForPolicy = tw.sseStatus
			if statusForPolicy == 0 {
				statusForPolicy = classifyStreamFailureStatus(errCode, errMsg)
			}
		}
		if gw.Strategy == scheduler.StrategyDrain && (statusForPolicy == http.StatusPaymentRequired ||
			statusForPolicy == http.StatusTooManyRequests && provider.QuotaFailureStatus(errCode) != 0) {
			tr.drain.Exhausted(reqCtx, seat.AccountID)
		}
		var fClass ForbiddenClass
		plainForbiddenAlike := false
		if statusForPolicy == http.StatusForbidden {
			fClass = ClassifyForbidden(errCode, errMsg, turnErrRaw)
			if fClass == ForbiddenPlain && len(plainForbiddenSeats) >= 1 {
				// Match Magpie routing.go (plainForbidden + forbiddenAlike + unforbid):
				// two distinct accounts refusing the same request with plain 403 means the
				// request itself was refused (e.g. WAF/policy), not the accounts. Stop failover
				// and undo the earlier account's cooldown instead of walking the whole pool.
				plainForbiddenAlike = true
			}
		} else if statusForPolicy == http.StatusPaymentRequired || statusForPolicy == http.StatusBadRequest {
			// Match Magpie routing.go (restrictedRefused / claudeAccountOff): vendor account
			// disablement/restrictions can arrive with HTTP 402 (OpenAI deactivated_workspace)
			// or HTTP 400 (Anthropic org disabled), not only HTTP 403.
			if cls := ClassifyForbidden(errCode, errMsg, turnErrRaw); cls != ForbiddenPlain {
				fClass = cls
			}
		}

		carriedWait := provider.ParseRetryAfter(retryHeaders, time.Now())
		patience := gw.OverloadPatience
		if patience == 0 {
			patience = 10 * time.Second
		}
		isBusyRetryable := isPatienceBusyStatus(code, errCode, errMsg) || isPatienceBusyStatus(statusForPolicy, errCode, errMsg)
		unreadable := retryable && checkpoint.AccountID != "" && seat.AccountID != checkpoint.AccountID && provider.RejectedHistory(provider.StreamError{Code: errCode, Message: errMsg})
		if unreadable {
			gw.refusals.note(checkpoint.AccountID, seat.AccountID, time.Now())
			delete(reqCtx.CheckpointReaders, seat.AccountID)
		}
		// Persist each rest before fetching the next snapshot, including the
		// last seat in a round. Never clear unrelated account/family cooldowns.
		if isBusyRetryable && r.Context().Err() == nil {
			until := gw.noteOverload(seat, meta.Model, time.Now(), carriedWait)
			if patience > 0 {
				busy529Seats[seat.AccountID] = until
			}
		} else {
			delete(busy529Seats, seat.AccountID)
			if answered {
				gw.servedModel(seat, meta.Model)
			}
		}
		acctCtx, acctCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 10*time.Second)
		// Never penalize or cool down healthy upstream accounts when the client cancelled the request (499),
		// when the prompt itself hit a policy/safeguards refusal, or when an intermediate proxy mangled the TLS stream.
		reportStatus := func(ctx context.Context, accID, mdl string, st int) {
			if gw.OnUpstreamStatusDetail != nil {
				gw.OnUpstreamStatusDetail(ctx, accID, mdl, st, errCode, carriedWait)
			} else if gw.OnUpstreamStatus != nil {
				gw.OnUpstreamStatus(ctx, accID, mdl, st)
			}
		}
		// The account callback applies pool-wide restrictions. Model overload
		// was recorded above and must never also rest unrelated models.
		policyRefused := provider.IsPolicyRefusal(errCode, "", errMsg)
		if policyRefused && gw.Store != nil {
			// Keep audit metadata only. Never copy a prompt or a provider's error
			// message (which can quote it) into guard_events.
			rule := "content_filter"
			if provider.IsPolicyError(errCode) && len(errCode) <= 64 {
				rule = errCode
			}
			if provider.IsAnthropicSafeguards(errMsg) {
				rule = "safeguards"
			}
			_ = gw.Store.RecordGuardEvent(acctCtx, store.GuardEvent{RequestID: reqID, AccountID: seat.AccountID, GatewayKeyID: keyRec.ID, Model: meta.Model, Layer: "L3", Action: "UPSTREAM_REFUSAL", Rule: rule, LatencyMs: latencyMs})
		}
		proxyTransportErr := isProxyTransportError(statusForPolicy, errCode, errMsg, turnErrRaw)
		if proxyTransportErr && r.Context().Err() == nil {
			// Apply a short in-memory transport backoff (15s..2m) so a dead egress proxy is not
			// hammered on every request while keeping DB status/quota/alerts untouched.
			gw.noteProxyBackoff(seat.AccountID, time.Now())
		}
		if !isBusyRetryable && !unreadable && !cancelled && !policyRefused && !proxyTransportErr {
			if statusForPolicy == http.StatusPaymentRequired || statusForPolicy == http.StatusForbidden ||
				statusForPolicy == http.StatusTooManyRequests || statusForPolicy >= 500 {
				// Stamp cooldown probe gate on newly cooled seats so pickCooldownProbeAndAcquire
				// never immediately re-probes a seat that just entered cooldown (Magpie handOnEvery).
				gw.noteCooldownProbe(seat.AccountID, provider.ModelPool(reqCtx.Provider, strings.TrimSpace(meta.Model)), time.Now())
			}
			if seat.Provider == provider.ProviderCodex && statusForPolicy == http.StatusUnauthorized {
				// A plain proxy 401 is not a statement about this credential.
				if rejectedSignIn != "" && gw.OnCodexSignInRejected != nil {
					gw.OnCodexSignInRejected(acctCtx, seat.AccountID, rejectedSignIn)
				}
			} else if plainForbiddenAlike {
				if gw.OnUnforbid != nil {
					for _, prevAccID := range plainForbiddenSeats {
						gw.OnUnforbid(acctCtx, prevAccID, meta.Model)
					}
				}
			} else if statusForPolicy == http.StatusForbidden || fClass != ForbiddenPlain {
				if statusForPolicy == http.StatusForbidden && fClass == ForbiddenPlain {
					plainForbiddenSeats = append(plainForbiddenSeats, seat.AccountID)
				}
				if gw.OnUpstreamForbidden != nil {
					gw.OnUpstreamForbidden(acctCtx, seat.AccountID, meta.Model, fClass)
				} else {
					reportStatus(acctCtx, seat.AccountID, meta.Model, statusForPolicy)
				}
				if gw.OnAccountAlert != nil && (fClass == ForbiddenVerify || fClass == ForbiddenRestricted || fClass == ForbiddenNotEligible) {
					alertCode := errCode
					if alertCode == "" {
						switch {
						case fClass == ForbiddenVerify:
							alertCode = "agy_verification_required"
						case fClass == ForbiddenNotEligible:
							alertCode = "agy_not_eligible"
						case IsAccountDisabled(errCode, errMsg, turnErrRaw):
							alertCode = "account_disabled"
						default:
							alertCode = "account_restricted"
						}
					} else if fClass == ForbiddenRestricted && !IsAccountDisabled(alertCode, errMsg, "") && IsAccountDisabled(errCode, errMsg, turnErrRaw) {
						alertCode = "account_disabled"
					}
					gw.OnAccountAlert(acctCtx, seat.AccountID, alertCode, errMsg)
				}
			} else if (gw.OnUpstreamStatusDetail != nil || gw.OnUpstreamStatus != nil) && ((statusForPolicy >= 200 && statusForPolicy < 300) || statusForPolicy >= 400) {
				reportStatus(acctCtx, seat.AccountID, meta.Model, statusForPolicy)
				if gw.OnAccountAlert != nil {
					if statusForPolicy >= 200 && statusForPolicy < 300 {
						gw.OnAccountAlert(acctCtx, seat.AccountID, "", "")
					} else if statusForPolicy == http.StatusTooManyRequests && provider.IsFreeUsageExhausted(errCode) {
						msg := strings.TrimSpace(errMsg)
						if msg == "" {
							msg = "Grok free-tier usage exhausted; account lacks an active paid subscription."
						}
						gw.OnAccountAlert(acctCtx, seat.AccountID, "grok_free_usage_exhausted", msg)
					}
				}
			}
		}
		acctCancel()
		// Decide whether we can failover to another seat BEFORE writing user-level usage rollups,
		// so a 429/529 rescued by failover counts as 1 successful user request (while preserving each
		// per-account attempt in request_logs).
		var (
			nextSeat scheduler.Seat
			nextRel  func()
			nextOK   bool
		)
		agyUnserved := retryable && seat.Provider == provider.ProviderAgy && errCode == "agy_model_unserved"
		isServerErr := statusForPolicy >= 500 && statusForPolicy != 529 && !isBusyRetryable
		if isServerErr {
			serverErrAttempts++
		}
		maxServerFails := gw.MaxServerErrorFailovers
		if maxServerFails == 0 {
			maxServerFails = defaultMaxServerErrorFailovers
		}
		serverFailBudgetExhausted := maxServerFails > 0 && isServerErr && serverErrAttempts >= maxServerFails
		canFailover := !policyRefused && !serverFailBudgetExhausted && (code != http.StatusBadRequest || unreadable || agyUnserved || fClass != ForbiddenPlain) && retryable && !plainForbiddenAlike && r.Context().Err() == nil
		patienceExpired := !patienceDeadline.IsZero() && !time.Now().Before(patienceDeadline)
		if canFailover && !patienceExpired && (wake == nil || wake.replayable) {
			if freshSeats, serr := gw.seatsForModel(r.Context(), meta.Model); serr == nil {
				reqCtx.Now = time.Now()
				reqCtx.IsToolWakeup = false
				nextSeat, nextRel, nextOK = pickAndAcquire(freshSeats, reqCtx, gw.Strategy, tr, true, tried)
				if !nextOK && isBusyRetryable && len(busy529Seats) > 0 {
					base := gw.OverloadRetryBase
					if base <= 0 {
						base = time.Second
					}
					rounds := gw.OverloadMaxRounds
					if rounds <= 0 {
						rounds = 1
					}
					if patienceDeadline.IsZero() {
						patienceDeadline = time.Now().Add(patience)
					}
					if overloadRounds < rounds {
						ready := nextOverloadRetry(freshSeats, reqCtx, busy529Seats, base<<min(overloadRounds, 4))
						if !ready.IsZero() && ready.Before(patienceDeadline) {
							timer := time.NewTimer(time.Until(ready))
							select {
							case <-r.Context().Done():
								timer.Stop()
							case <-timer.C:
								if refreshed, err := gw.seatsForModel(r.Context(), meta.Model); err == nil && r.Context().Err() == nil && time.Now().Before(patienceDeadline) {
									overloadRounds++
									reqCtx.Now = time.Now()
									// Only reopen due overloads. A different error (or a
									// longer vendor wait) never gets a fresh attempt here.
									for id, at := range busy529Seats {
										if !at.After(reqCtx.Now) {
											delete(tried, id)
										}
									}
									nextSeat, nextRel, nextOK = pickAndAcquire(refreshed, reqCtx, gw.Strategy, tr, true, tried)
								}
							}
						}
					}
				}
			}
		}

		// Use detached bounded context so client disconnects never drop usage rollups or 403/429 state transitions!
		acctCtx, acctCancel = context.WithTimeout(context.WithoutCancel(r.Context()), 10*time.Second)
		if gw.Store != nil {
			if !nextOK {
				_ = gw.Store.RecordUsageRollupWithTiming(acctCtx, seat.AccountID, keyRec.ID, string(prov), meta.Model, turnIn, turnOut, turnCC, turnCR, ttftMs, code, isErr)
			}
			_ = gw.Store.RecordRequestLog(acctCtx, store.RequestLogRecord{
				RequestID:           reqID,
				AccountID:           seat.AccountID,
				GatewayKeyID:        keyRec.ID,
				Provider:            string(prov),
				Model:               meta.Model,
				StatusCode:          code,
				InputTokens:         turnIn,
				OutputTokens:        turnOut,
				CacheCreationTokens: turnCC,
				CacheReadTokens:     turnCR,
				LatencyMs:           latencyMs,
				TTFTMs:              ttftMs,
				ErrorCode:           errCode,
				ErrorMessage:        errMsg,
			})
		}
		acctCancel()

		if (!unreadable && !agyUnserved) || lastCode == 0 {
			lastCode, lastHeaders = code, retryHeaders
		}
		if unreadable && !nextOK && lastCode == 400 {
			if checkpointBusy(w, checkpoint.AccountID, seats, reqCtx) {
				return
			}
			writeErr(w, 400, "invalid_request_error", "compaction_account_unavailable", "No eligible ChatGPT account could read the native compaction. Resend the complete history.")
			return
		}
		if agyUnserved && !nextOK && lastCode == http.StatusBadRequest {
			msg := errMsg
			if msg == "" {
				msg = "model " + meta.Model + " is not available to any eligible agy account"
			}
			writeErr(w, http.StatusBadRequest, "invalid_request_error", "agy_model_unserved", msg)
			return
		}
		if plainForbiddenAlike || (serverFailBudgetExhausted && retryable) {
			break
		}
		if !canFailover {
			return
		}
		if !nextOK {
			break
		}
		claimedSeat, claimedRelease = nextSeat, nextRel
	}

	// Never surface an internal Hive Pod's 401/403 (upstream OAuth expiry or account ban)
	// as an external 401/403, which would mislead callers into thinking their Gateway Key failed.
	if lastCode < 400 || lastCode == http.StatusUnauthorized || lastCode == http.StatusForbidden {
		lastCode = http.StatusServiceUnavailable
	}
	for k, v := range lastHeaders {
		w.Header().Set(k, v)
	}
	if lastCode == http.StatusTooManyRequests {
		if secs, err := strconv.Atoi(strings.TrimSpace(lastHeaders["retry-after"])); err == nil && secs > 0 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(lastCode)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error": map[string]any{
					"type":              "rate_limit_error",
					"code":              "all_hives_unavailable",
					"message":           "All eligible Hive Pods failed or were busy; please retry.",
					"resets_in_seconds": secs,
				},
			})
			return
		}
	}
	writeErr(w, lastCode, "api_error", "all_hives_unavailable",
		"All eligible Hive Pods failed or were busy; please retry.")
}

func pickAndAcquire(
	seats []scheduler.Seat,
	reqCtx scheduler.RequestContext,
	strategy scheduler.Strategy,
	tr *PodLoadTracker,
	fromQueue bool,
	exclude map[string]bool,
) (scheduler.Seat, func(), bool) {
	if reqCtx.Now.IsZero() {
		reqCtx.Now = time.Now()
	}
	if tr != nil && (strategy == scheduler.StrategySmart || strategy == "") {
		// Do entitlement, model-family and quota checks outside the lock.
		// Only the live slot comparison and reservation have to be atomic.
		pool := provider.ModelPool(reqCtx.Provider, reqCtx.Model)
		eligible := make([]int, 0, len(seats))
		for i, s := range seats {
			if exclude[s.AccountID] {
				continue
			}
			s.ActiveConcurrency = 0
			if s.Eligible(reqCtx) {
				eligible = append(eligible, i)
			}
		}
		tr.mu.Lock()
		defer tr.mu.Unlock()
		var best scheduler.Seat
		found := false
		for _, i := range eligible {
			s := seats[i].ForPool(pool)
			if c := tr.counters[s.AccountID]; c != nil {
				if c.fenced {
					continue
				}
				s.ActiveConcurrency = c.active
			}
			if s.MaxActive > 0 && s.ActiveConcurrency >= s.MaxActive {
				continue
			}
			if reqCtx.StickyPodID == s.AccountID {
				best, found = s, true
				break
			}
			if !found || scheduler.CompareSmart(s, best, reqCtx.Now) < 0 {
				best, found = s, true
			}
		}
		if found {
			if rel, ok := tr.tryAcquireInGroupLocked(reqCtx.RequiredGroupID, best.AccountID, best.MaxActive, fromQueue); ok {
				return best, rel, true
			}
		}
		return scheduler.Seat{}, nil, false
	}
	if tr != nil && strategy == scheduler.StrategyFastest {
		seats = slices.Clone(seats)
		seats = slices.DeleteFunc(seats, func(s scheduler.Seat) bool { return exclude[s.AccountID] })
		tr.speed.apply(seats, reqCtx.Model, reqCtx.Now)
		reqCtx.Probes = &tr.speed.probes
	}
	candidates := scheduler.Pick(seats, reqCtx, strategy)
	for _, s := range candidates {
		if exclude != nil && exclude[s.AccountID] {
			continue
		}
		if rel, ok := tr.TryAcquireInGroup(reqCtx.RequiredGroupID, s.AccountID, s.MaxActive, fromQueue); ok {
			return s, rel, true
		}
	}
	return scheduler.Seat{}, nil, false
}

// A proxy's guess about its origin is not a model overload.
var proxyOverloadGuess = regexp.MustCompile(`(?i)\bthe origin(?: web)?(?: server)? (?:is|was|may be|might be|could be|seems to be|appears to be) (?:\w+ )?overloaded\b`)

// isPatienceBusyStatus matches Magpie vendorOverloaded (529, or 5xx explicitly reporting overload)
// so dead worker sockets / bare 503 dial errors fail fast while upstream overload triggers patience retries.
func isPatienceBusyStatus(status int, errCode, errMsg string) bool {
	errMsg = provider.ErrorWords(errMsg)
	if strings.Contains(strings.ToLower(errMsg), "signed genai history") {
		return false
	}
	if provider.IsPolicyRefusal(errCode, "", errMsg) {
		return false
	}
	if status == 529 {
		return true
	}
	if status >= 500 && status < 600 {
		combined := strings.ToLower(errCode + " " + proxyOverloadGuess.ReplaceAllString(errMsg, ""))
		return strings.Contains(combined, "overloaded") || strings.Contains(combined, "too busy")
	}
	return false
}

// nextOverloadRetry combines the per-account vendor deadline with the
// actual rest on that seat. Ranking and slot acquisition still use fresh data.
func nextOverloadRetry(seats []scheduler.Seat, req scheduler.RequestContext, busy map[string]time.Time, base time.Duration) time.Time {
	var earliest time.Time
	for _, s := range seats {
		at, ok := busy[s.AccountID]
		if !ok {
			continue
		}
		if until, cooling := s.CooldownProbeEligible(req); cooling {
			if until.After(at) {
				at = until
				busy[s.AccountID] = at
			}
		} else if !s.Eligible(req) {
			continue
		}
		if earliest.IsZero() || at.Before(earliest) {
			earliest = at
		}
	}
	if !earliest.IsZero() && earliest.Before(req.Now.Add(base)) {
		return req.Now.Add(base)
	}
	return earliest
}

func (gw *Gateway) waitForSeatAndAcquire(
	ctx context.Context,
	reqCtx scheduler.RequestContext,
	claimWakeup func(scheduler.Seat, scheduler.RequestContext) func(),
	maxWait time.Duration,
) (scheduler.Seat, func(), bool, error) {
	tr := gw.tracker()
	timer := time.NewTimer(maxWait)
	defer timer.Stop()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		// Subscribe to Freed() BEFORE sampling SeatsFunc + TryAcquire so zero wakeups can be lost.
		freedCh := tr.Freed()
		seats, err := gw.seatsForModel(ctx, reqCtx.Model)
		if err != nil {
			return scheduler.Seat{}, nil, false, err
		}
		reqCtx.Now = time.Now()
		if claimWakeup != nil {
			target, found := scheduler.FindSeat(seats, reqCtx.StickyPodID)
			if !found {
				return scheduler.Seat{}, nil, false, nil
			}
			if rel := claimWakeup(target, reqCtx); rel != nil {
				return target, rel, true, nil
			}
			seats = []scheduler.Seat{target}
		} else if seat, rel, ok := pickAndAcquire(seats, reqCtx, gw.Strategy, tr, true, nil); ok {
			return seat, rel, true, nil
		}
		_, hasShortCD := scheduler.HasShortCooldownSeat(seats, reqCtx, 10*time.Second)
		if !scheduler.HasWaitableSeat(seats, reqCtx) && !hasShortCD && len(scheduler.Pick(seats, reqCtx, gw.Strategy)) == 0 {
			return scheduler.Seat{}, nil, false, nil
		}

		select {
		case <-ctx.Done():
			return scheduler.Seat{}, nil, false, ctx.Err()
		case <-timer.C:
			return scheduler.Seat{}, nil, false, nil
		case <-freedCh:
		case <-ticker.C:
		}
	}
}

var (
	tlsRecordErrorRE = regexp.MustCompile(`bad record MAC|received record with version|oversized record received`)
	// proxyTransportErrorRE matches Magpie routing.go (failProxy: proxyDown, closedUnsentWords):
	// sidecar/egress proxy connect or pre-send transport failures where nothing reached the vendor,
	// so failing over must not penalize or cool down a healthy upstream account.
	proxyTransportErrorRE = regexp.MustCompile(`(?i)\bconnect_error\b|proxyconnect|socks connect|connection refused|no route to host|network is unreachable|connection reset by peer|broken pipe|closed network connection|unexpected eof|tls handshake timeout`)
)

// isTLSRecordError matches Magpie routing.go (recordWords, #7567): a 502 carrying Go's
// TLS record decryption errors means an intermediate proxy mangled the stream before the
// upstream read the request. Fail over to the next candidate without resting the account.
func isTLSRecordError(status int, errMsg, raw string) bool {
	return status == http.StatusBadGateway && (tlsRecordErrorRE.MatchString(provider.ErrorWords(errMsg)) || tlsRecordErrorRE.MatchString(provider.ErrorWords(raw)))
}

// isProxyTransportError extends isTLSRecordError to cover Magpie's failProxy cases:
// sidecar connect_error / egress proxy dial errors before the upstream answered.
func isProxyTransportError(status int, errCode, errMsg, raw string) bool {
	if status != http.StatusBadGateway {
		return false
	}
	if isTLSRecordError(status, errMsg, raw) {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(errCode)) {
	case "upstream_stream_incomplete", "codex_incomplete_stream", "grok_stream_cut", "grok_upstream_read_error":
		return false
	}
	return proxyTransportErrorRE.MatchString(provider.ErrorWords(errMsg)) || proxyTransportErrorRE.MatchString(provider.ErrorWords(raw))
}

func extractIncomingToolUseIDs(body []byte) []string {
	return extractToolUseIDs(body, false)
}

func messageHasToolUse(content any) bool {
	arr, ok := content.([]any)
	if !ok {
		return false
	}
	for _, item := range arr {
		if em, ok := item.(map[string]any); ok {
			if typ, _ := em["type"].(string); strings.EqualFold(typ, "tool_use") {
				return true
			}
		}
	}
	return false
}

func extractToolUseIDs(body []byte, allowAssistantNotes bool) []string {
	var parsed struct {
		Messages []struct {
			Role       string            `json:"role"`
			Content    any               `json:"content"`
			ToolCallID string            `json:"tool_call_id"`
			ToolCalls  []json.RawMessage `json:"tool_calls"`
		} `json:"messages"`
		Input any `json:"input"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil
	}
	var ids []string

	// Extract ALL trailing `role: "tool"` messages after the last assistant message (no -4 truncation)
	// or Anthropic tool_result blocks from the trailing user messages.
	for i := len(parsed.Messages) - 1; i >= 0; i-- {
		m := parsed.Messages[i]
		role := strings.ToLower(strings.TrimSpace(m.Role))
		if role == "system" || role == "developer" || allowAssistantNotes && role == "assistant" && len(m.ToolCalls) == 0 && !messageHasToolUse(m.Content) && len(ids) == 0 {
			continue
		}
		if role == "tool" && strings.TrimSpace(m.ToolCallID) != "" {
			ids = append(ids, strings.TrimSpace(m.ToolCallID))
			continue
		}
		if role == "user" {
			if arr, ok := m.Content.([]any); ok {
				for _, item := range slices.Backward(arr) {
					if em, ok := item.(map[string]any); ok {
						if typ, _ := em["type"].(string); strings.EqualFold(typ, "tool_result") {
							if id, _ := em["tool_use_id"].(string); strings.TrimSpace(id) != "" {
								ids = append(ids, rawMessagesCallID(strings.TrimSpace(id)))
							}
						}
					}
				}
			}
			continue
		}
		break
	}
	slices.Reverse(ids)

	// Responses permits follow-up user content after the current tool outputs.
	if len(parsed.Messages) == 0 {
		if single, ok := parsed.Input.(map[string]any); ok {
			parsed.Input = []any{single}
		}
		if arr, ok := parsed.Input.([]any); ok {
			var respIDs []string
			for i := len(arr) - 1; i >= 0; i-- {
				em, ok := arr[i].(map[string]any)
				if !ok {
					break
				}
				if allowAssistantNotes && len(respIDs) == 0 && em["role"] == "assistant" && (em["type"] == nil || em["type"] == "message") {
					continue
				}
				if em["role"] == "system" || em["role"] == "developer" || em["role"] == "user" || em["type"] == "input_text" || em["type"] == "input_image" || em["type"] == "input_file" {
					continue
				}
				if typ, _ := em["type"].(string); typ == "function_call_output" || typ == "custom_tool_call_output" || typ == "tool_search_output" {
					if id, _ := em["call_id"].(string); strings.TrimSpace(id) != "" {
						respIDs = append(respIDs, strings.TrimSpace(id))
					}
					continue
				}
				break
			}
			slices.Reverse(respIDs)
			ids = append(ids, respIDs...)
		}
	}
	return ids
}

func inferProvider(model string) provider.ProviderName {
	prov, _ := provider.InferProvider(model)
	return prov
}

// resolveBareProvider resolves the target provider for a bare (non-prefixed) model name.
// It preserves the heuristic preferred provider whenever that provider is authorized and has
// at least one eligible or waitable seat for the model in the caller's group. Otherwise it
// falls back to another authorized provider in the caller's group that can serve the model
// (preferring an immediately eligible seat over a temporarily busy waitable seat).
func resolveBareProvider(
	preferred provider.ProviderName,
	model string,
	groupID string,
	allowedProviders []string,
	stickyPod string,
	isToolWakeup bool,
	seats []scheduler.Seat,
	now time.Time,
) provider.ProviderName {
	allowed := func(p provider.ProviderName) bool {
		return len(allowedProviders) == 0 || slices.Contains(allowedProviders, string(p))
	}
	probeFor := func(p provider.ProviderName) scheduler.RequestContext {
		return scheduler.RequestContext{
			RequireCatalog:  p != preferred,
			Provider:        p,
			RequiredGroupID: groupID,
			Model:           model,
			StickyPodID:     stickyPod,
			IsToolWakeup:    isToolWakeup,
			Now:             now,
		}
	}

	// 1. Preserve heuristic preference when authorized and backed by an eligible/waitable seat.
	if allowed(preferred) {
		prefProbe := probeFor(preferred)
		for _, s := range seats {
			if s.Provider == preferred && (s.Eligible(prefProbe) || s.Waitable(prefProbe)) {
				return preferred
			}
		}
	}

	// 2. Fall back to another authorized provider in the caller's group that serves the model.
	var eligibleFallback, waitableFallback, cooldownFallback provider.ProviderName
	for _, s := range seats {
		if s.Provider == "" || s.Provider == preferred || !allowed(s.Provider) {
			continue
		}
		probe := probeFor(s.Provider)
		if s.Eligible(probe) {
			if eligibleFallback == "" || string(s.Provider) < string(eligibleFallback) {
				eligibleFallback = s.Provider
			}
		} else if s.Waitable(probe) {
			if waitableFallback == "" || string(s.Provider) < string(waitableFallback) {
				waitableFallback = s.Provider
			}
		} else if _, ok := s.CooldownProbeEligible(probe); ok {
			if cooldownFallback == "" || string(s.Provider) < string(cooldownFallback) {
				cooldownFallback = s.Provider
			}
		}
	}
	if eligibleFallback != "" {
		return eligibleFallback
	}
	if waitableFallback != "" {
		return waitableFallback
	}
	if cooldownFallback != "" {
		return cooldownFallback
	}
	return preferred
}

const (
	defaultCooldownProbeInterval   = 30 * time.Second
	defaultMaxServerErrorFailovers = 4
)

func (gw *Gateway) noteCooldownProbe(accountID, pool string, now time.Time) {
	if accountID == "" {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	key := accountID + "|" + pool
	gw.probeMu.Lock()
	if gw.lastCooldownProbe == nil {
		gw.lastCooldownProbe = make(map[string]time.Time)
	}
	gw.lastCooldownProbe[key] = now
	gw.probeMu.Unlock()
}

func (gw *Gateway) pickCooldownProbeAndAcquire(
	seats []scheduler.Seat,
	reqCtx scheduler.RequestContext,
	tr *PodLoadTracker,
) (scheduler.Seat, func(), bool) {
	if gw.CooldownProbeInterval < 0 {
		return scheduler.Seat{}, nil, false
	}
	interval := gw.CooldownProbeInterval
	if interval == 0 {
		interval = defaultCooldownProbeInterval
	}
	now := reqCtx.Now
	if now.IsZero() {
		now = time.Now()
		reqCtx.Now = now
	}
	type probeCand struct {
		seat  scheduler.Seat
		until time.Time
	}
	var cands []probeCand
	for _, s := range seats {
		if s.OverloadUntil.After(reqCtx.Now) {
			continue
		}
		if until, ok := s.CooldownProbeEligible(reqCtx); ok {
			cands = append(cands, probeCand{seat: s, until: until})
		}
	}
	if len(cands) == 0 {
		return scheduler.Seat{}, nil, false
	}
	slices.SortFunc(cands, func(a, b probeCand) int {
		if !a.until.Equal(b.until) {
			if a.until.Before(b.until) {
				return -1
			}
			return 1
		}
		return strings.Compare(a.seat.AccountID, b.seat.AccountID)
	})
	pool := provider.ModelPool(reqCtx.Provider, strings.TrimSpace(reqCtx.Model))
	for _, c := range cands {
		key := c.seat.AccountID + "|" + pool
		gw.probeMu.Lock()
		if gw.lastCooldownProbe == nil {
			gw.lastCooldownProbe = make(map[string]time.Time)
		}
		for k, at := range gw.lastCooldownProbe {
			if now.Sub(at) >= 10*time.Minute {
				delete(gw.lastCooldownProbe, k)
			}
		}
		last, seen := gw.lastCooldownProbe[key]
		if seen && now.Sub(last) < interval {
			gw.probeMu.Unlock()
			continue
		}
		gw.lastCooldownProbe[key] = now
		gw.probeMu.Unlock()

		if rel, ok := tr.TryAcquireInGroup(reqCtx.RequiredGroupID, c.seat.AccountID, c.seat.MaxActive, true); ok {
			return c.seat, rel, true
		}
	}
	return scheduler.Seat{}, nil, false
}

func writeErr(w http.ResponseWriter, status int, typ, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"type":    typ,
			"code":    code,
			"message": msg,
		},
	})
}
