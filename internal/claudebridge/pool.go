package claudebridge

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// RunMode selects the official Claude Code execution path.
type RunMode string

const (
	// ModeInteractiveTUI drives official Claude Code via PTY (cli entrypoint, 1x quota).
	ModeInteractiveTUI RunMode = "claudetui"
	// ModePrintFallback falls back to `claude -p` for edge cases (images / stateless fallback).
	ModePrintFallback RunMode = "print_fallback"
)

var (
	ErrActiveQuotaFull = errors.New("hive active_concurrency limit reached")
	ErrParkedQuotaFull = errors.New("hive parked_slots limit reached")
	ErrParkedNotFound  = errors.New("parked tool call not found or expired")
)

// BuildClaudeArgs builds hardened CLI flags that disable all native container-side tools
// so tenants can never read ~/.claude or execute host/container bash commands.
func BuildClaudeArgs(mode RunMode, model, mcpConfigPath string) []string {
	args := []string{
		"--tools", "",
		"--strict-mcp-config",
		"--setting-sources", "",
	}
	if mode == ModeInteractiveTUI {
		// Match Magpie claudetui/tui.go: avoid --dangerously-skip-permissions in interactive TUI
		// (which triggers extra Bypass Permissions confirmation modals) and disable Chrome bridge.
		args = append(args, "--permission-mode", "default", "--allowedTools", "mcp__apiary_tools", "--no-chrome")
	} else {
		args = append(args, "--dangerously-skip-permissions")
	}
	if mcpConfigPath != "" {
		args = append(args, "--mcp-config", mcpConfigPath)
	}
	if model != "" {
		args = append(args, "--model", model)
	}
	if mode == ModePrintFallback {
		args = append(args, "-p", "--output-format", "stream-json", "--verbose")
	}
	return args
}

// ActiveLease represents one acquired active_concurrency slot.
// Its atomic state guarantees Release/Park decrements active_concurrency AT MOST ONCE,
// eliminating double-decrement or orphan-callback slot theft races.
type ActiveLease struct {
	pool     *SlotPool
	consumed atomic.Bool
}

// Release frees the active slot if it has not already been parked or released.
func (l *ActiveLease) Release() {
	if l == nil || !l.consumed.CompareAndSwap(false, true) {
		return
	}
	l.pool.mu.Lock()
	if l.pool.active > 0 {
		l.pool.active--
	}
	l.pool.mu.Unlock()
}

// ParkedCall represents a suspended MCP tools/call waiting for external tool_result.
type ParkedCall struct {
	CallID    string
	SessionID string
	CreatedAt time.Time
	ExpiresAt time.Time
	resultCh  chan []byte
	cancelFn  func()
}

// Wait blocks until the caller delivers tool_result via Wakeup or ctx expires.
func (pc *ParkedCall) Wait(ctx context.Context) ([]byte, error) {
	select {
	case payload := <-pc.resultCh:
		return payload, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// SlotPool enforces separate active_concurrency and parked_slots budgets inside one Hive Pod,
// plus parkLongest expiration and same-session supersede cleanup.
type SlotPool struct {
	mu          sync.Mutex
	maxActive   int
	maxParked   int
	parkLongest time.Duration
	active      int
	parked      map[string]*ParkedCall // callID -> call
	bySession   map[string][]string    // sessionID -> []callID
}

func NewSlotPool(maxActive, maxParked int, parkLongest time.Duration) *SlotPool {
	if maxActive == 0 {
		maxActive = 2
	}
	if maxParked <= 0 {
		maxParked = 16
	}
	if parkLongest <= 0 {
		parkLongest = DefaultParkTimeout
	}
	return &SlotPool{
		maxActive:   maxActive,
		maxParked:   maxParked,
		parkLongest: parkLongest,
		parked:      make(map[string]*ParkedCall),
		bySession:   make(map[string][]string),
	}
}

// AcquireActive acquires an active execution slot (legacy helper).
func (p *SlotPool) AcquireActive() error {
	_, err := p.AcquireLease()
	return err
}

// AcquireLease acquires a tracked ActiveLease whose Release/Park is idempotent.
func (p *SlotPool) AcquireLease() (*ActiveLease, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.maxActive > 0 && p.active >= p.maxActive {
		return nil, ErrActiveQuotaFull
	}
	p.active++
	return &ActiveLease{pool: p}, nil
}

func (p *SlotPool) ReleaseActive() {
	p.mu.Lock()
	if p.active > 0 {
		p.active--
	}
	p.mu.Unlock()
}

// Park transitions an active turn into a parked slot while waiting for tool_result (legacy non-lease helper).
func (p *SlotPool) Park(callID, sessionID string, cancelFn func()) (*ParkedCall, error) {
	return p.parkInternal(callID, sessionID, nil, true, cancelFn)
}

// ParkLease atomically consumes lease (if non-nil and unconsumed) and registers a ParkedCall
// without ever double-decrementing or stealing another turn's active slot when sibling parallel tools park.
func (p *SlotPool) ParkLease(callID, sessionID string, lease *ActiveLease, cancelFn func()) (*ParkedCall, error) {
	return p.parkInternal(callID, sessionID, lease, false, cancelFn)
}

func (p *SlotPool) parkInternal(callID, sessionID string, lease *ActiveLease, decrementWithoutLease bool, cancelFn func()) (*ParkedCall, error) {
	p.mu.Lock()
	expired := p.sweepLocked(time.Now())
	if len(p.parked) >= p.maxParked {
		p.mu.Unlock()
		runCancels(expired)
		return nil, ErrParkedQuotaFull
	}
	now := time.Now()
	pc := &ParkedCall{
		CallID:    callID,
		SessionID: sessionID,
		CreatedAt: now,
		ExpiresAt: now.Add(p.parkLongest),
		resultCh:  make(chan []byte, 1),
		cancelFn:  cancelFn,
	}
	p.parked[callID] = pc
	if sessionID != "" {
		p.bySession[sessionID] = append(p.bySession[sessionID], callID)
	}
	if lease != nil {
		if lease.consumed.CompareAndSwap(false, true) && p.active > 0 {
			p.active--
		}
	} else if decrementWithoutLease && p.active > 0 {
		p.active--
	}
	p.mu.Unlock()
	runCancels(expired)
	return pc, nil
}

// Unpark removes a parked call without re-acquiring active concurrency (used on immediate abort).
func (p *SlotPool) Unpark(callID string) {
	p.mu.Lock()
	pc, ok := p.parked[callID]
	if ok {
		delete(p.parked, callID)
		p.removeSessionCallLocked(pc.SessionID, callID)
	}
	p.mu.Unlock()
	if ok && pc.cancelFn != nil {
		pc.cancelFn()
	}
}

// Wakeup delivers tool_result to a parked call and re-acquires an active slot.
func (p *SlotPool) Wakeup(callID string, payload []byte) error {
	_, _, err := p.WakeupLease(callID, payload)
	return err
}

// WakeupLease delivers tool_result, returns the original ParkedCall (carrying SessionID),
// and acquires a fresh ActiveLease for the resumed turn.
func (p *SlotPool) WakeupLease(callID string, payload []byte) (*ParkedCall, *ActiveLease, error) {
	p.mu.Lock()
	expired := p.sweepLocked(time.Now())
	pc, ok := p.parked[callID]
	if !ok {
		p.mu.Unlock()
		runCancels(expired)
		return nil, nil, ErrParkedNotFound
	}
	if p.maxActive > 0 && p.active >= p.maxActive {
		p.mu.Unlock()
		runCancels(expired)
		return nil, nil, ErrActiveQuotaFull
	}
	delete(p.parked, callID)
	p.removeSessionCallLocked(pc.SessionID, callID)
	p.active++
	lease := &ActiveLease{pool: p}
	p.mu.Unlock()
	runCancels(expired)

	select {
	case pc.resultCh <- payload:
	default:
	}
	return pc, lease, nil
}

// WakeupBatch atomically validates and wakes a single or parallel batch of parked tool calls
// under one ActiveLease so MaxActive=1 never self-deadlocks and partial wakeups never corrupt session state.
func (p *SlotPool) WakeupBatch(results []ToolResultInput) (sessionID string, lease *ActiveLease, err error) {
	if len(results) == 0 {
		return "", nil, ErrParkedNotFound
	}
	p.mu.Lock()
	expired := p.sweepLocked(time.Now())

	matched := make([]*ParkedCall, 0, len(results))
	seen := make(map[string]struct{}, len(results))
	for _, tr := range results {
		if _, dup := seen[tr.ToolUseID]; dup {
			continue
		}
		seen[tr.ToolUseID] = struct{}{}
		pc, ok := p.parked[tr.ToolUseID]
		if !ok {
			p.mu.Unlock()
			runCancels(expired)
			return "", nil, ErrParkedNotFound
		}
		if sessionID == "" {
			sessionID = pc.SessionID
		} else if pc.SessionID != "" && pc.SessionID != sessionID {
			p.mu.Unlock()
			runCancels(expired)
			return "", nil, ErrParkedNotFound
		}
		matched = append(matched, pc)
	}
	if p.maxActive > 0 && p.active >= p.maxActive {
		p.mu.Unlock()
		runCancels(expired)
		return "", nil, ErrActiveQuotaFull
	}
	for _, pc := range matched {
		delete(p.parked, pc.CallID)
		p.removeSessionCallLocked(pc.SessionID, pc.CallID)
	}
	p.active++
	lease = &ActiveLease{pool: p}
	p.mu.Unlock()
	runCancels(expired)

	payloadByID := make(map[string][]byte, len(results))
	for _, tr := range results {
		payloadByID[tr.ToolUseID] = tr.Payload
	}
	for _, pc := range matched {
		select {
		case pc.resultCh <- payloadByID[pc.CallID]:
		default:
		}
	}
	return sessionID, lease, nil
}

// SupersedeSession cancels all stale parked calls belonging to sessionID.
func (p *SlotPool) SupersedeSession(sessionID string) int {
	p.mu.Lock()
	ids := p.bySession[sessionID]
	delete(p.bySession, sessionID)
	var cancels []func()
	for _, id := range ids {
		if pc, ok := p.parked[id]; ok {
			delete(p.parked, id)
			cancels = append(cancels, pc.cancelFn)
		}
	}
	p.mu.Unlock()
	runCancels(cancels)
	return len(cancels)
}

func (p *SlotPool) sweepLocked(now time.Time) []func() {
	var cancels []func()
	for id, pc := range p.parked {
		if now.After(pc.ExpiresAt) {
			delete(p.parked, id)
			p.removeSessionCallLocked(pc.SessionID, id)
			if pc.cancelFn != nil {
				cancels = append(cancels, pc.cancelFn)
			}
		}
	}
	return cancels
}

func (p *SlotPool) removeSessionCallLocked(sessionID, callID string) {
	if sessionID == "" {
		return
	}
	ids := p.bySession[sessionID]
	if len(ids) == 0 {
		return
	}
	kept := ids[:0]
	for _, id := range ids {
		if id != callID {
			kept = append(kept, id)
		}
	}
	if len(kept) == 0 {
		delete(p.bySession, sessionID)
	} else {
		p.bySession[sessionID] = kept
	}
}

func runCancels(cancels []func()) {
	for _, fn := range cancels {
		if fn != nil {
			fn()
		}
	}
}

func (p *SlotPool) Stats() (active, parked int) {
	p.mu.Lock()
	expired := p.sweepLocked(time.Now())
	active, parked = p.active, len(p.parked)
	p.mu.Unlock()
	runCancels(expired)
	return active, parked
}
