package gateway

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

// Chat and Messages can't return a Responses reasoning item. Use Magpie's
// call-ID suffix with a random, unguessable reference, never the ciphertext.
// A reference is usable only by the gateway key and account that made it.
const (
	reasoningMarker = "__rk16__"
	reasoningKeyLen = 16
	reasoningBudget = 32 << 20
)

type reasoningScope struct {
	key, group, affinity, account, seatGroup string
	provider                                 provider.ProviderName
}

type reasoningEntry struct {
	scope   reasoningScope
	id      string
	expires time.Time
	items   []json.RawMessage
	size    int
}

// Entries are immutable after publication. Keep them for history replay,
// including later rounds and retries, within a bounded per-gateway cache.
type reasoningCarry struct {
	mu      sync.Mutex
	entries map[string]*reasoningEntry
	order   []*reasoningEntry
	used    int
}

func (s *reasoningCarry) prune(now time.Time) {
	for len(s.order) > 0 {
		e := s.order[0]
		if len(s.order) <= historyEntries && s.used <= reasoningBudget && now.Before(e.expires) {
			break
		}
		delete(s.entries, e.id)
		s.used -= e.size
		s.order[0] = nil
		s.order = s.order[1:]
	}
}

func (s *reasoningCarry) lookup(scope reasoningScope, id string) *reasoningEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prune(time.Now())
	if e := s.entries[id]; e != nil && e.scope == scope {
		return e
	}
	return nil
}

type reasoningContextKey struct{}

// Each failover attempt gets its own scope, including the actual scheduled
// account. A different account must never receive its predecessor's seals.
func (gw *Gateway) withReasoningCarry(ctx context.Context, seat scheduler.Seat, key, group, affinity string) context.Context {
	if seat.Provider.NativeProtocol() != provider.ProtocolResponses || key == "" || seat.AccountID == "" {
		return ctx
	}
	return context.WithValue(ctx, reasoningContextKey{}, &reasoningAttempt{
		store: &gw.reasoningCarry,
		scope: reasoningScope{key, group, affinity, seat.AccountID, seat.GroupID, seat.Provider},
	})
}

type reasoningAttempt struct {
	store    *reasoningCarry
	scope    reasoningScope
	replayed map[string]bool
	seen     map[string]bool
	pending  *reasoningEntry
	staged   []*reasoningEntry
	size     int
}

// The terminal output may repeat items already delivered by output_item.done.
// Preserve whole items, including provider extensions and exact JSON numbers.
func (a *reasoningAttempt) observe(key string, item map[string]any) {
	if a == nil || a.seen[key] || a.size >= guard.MaxInspectBytes {
		return
	}
	enc, _ := item["encrypted_content"].(string)
	if enc == "" || strings.HasPrefix(enc, claudeEnvelope) {
		return
	}
	// Responses accepts a sealed item with a summary, but rejects replay
	// of reasoning text. Leave other sealed items in this turn intact.
	if content := item["content"]; content != nil {
		if parts, ok := content.([]any); !ok || len(parts) != 0 {
			return
		}
	}
	raw, err := json.Marshal(item)
	if err != nil {
		return
	}
	a.size += len(raw) + 1
	if a.size > guard.MaxInspectBytes {
		a.pending = nil
		return
	}
	if a.seen == nil {
		a.seen = make(map[string]bool)
	}
	a.seen[key] = true
	if a.pending == nil {
		a.pending = &reasoningEntry{scope: a.scope}
	}
	a.pending.items = append(a.pending.items, raw)
	a.pending.size += len(raw) + 24
}

// Reserve the group for the next call even if its name/ID arrives late.
// Its parallel siblings must not repeat the same reasoning.
func (a *reasoningAttempt) take() *reasoningEntry {
	if a == nil || a.pending == nil {
		return nil
	}
	e := a.pending
	a.pending = nil
	a.staged = append(a.staged, e)
	return e
}

func (e *reasoningEntry) attach(id string) string {
	var token [12]byte
	rand.Read(token[:])
	e.id = id + reasoningMarker + base64.RawURLEncoding.EncodeToString(token[:])
	e.size += len(e.id) + 192
	return e.id
}

// Never authorize a reference from a failed or truncated stream.
func (a *reasoningAttempt) commit() {
	if a == nil || len(a.staged) == 0 {
		return
	}
	s := a.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[string]*reasoningEntry)
	}
	now := time.Now()
	for _, e := range a.staged {
		e.expires = now.Add(historyTTL)
		s.entries[e.id] = e
		s.order = append(s.order, e)
		s.used += e.size
	}
	a.staged = nil
	s.prune(now)
}

// Remove only an exact reference suffix. The upstream's call and its
// result keep matching IDs even when the reference expired or is foreign.
func originalCallID(id string) string {
	at := len(id) - len(reasoningMarker) - reasoningKeyLen
	if at <= 0 || !strings.HasPrefix(id[at:], reasoningMarker) {
		return id
	}
	if _, err := base64.RawURLEncoding.DecodeString(id[len(id)-reasoningKeyLen:]); err != nil {
		return id
	}
	return id[:at]
}

func (a *reasoningAttempt) restore(req *IRRequest) bool {
	if a == nil {
		return false
	}
	req.includeSealed = a.scope.provider == provider.ProviderGrok &&
		(req.messagesThinking || req.ReasoningEffort != "" && req.ReasoningEffort != "none")
	remaining := guard.MaxInspectBytes
	a.replayed = nil
	for i := range req.Messages {
		m := &req.Messages[i]
		for j := range m.Parts {
			p := &m.Parts[j]
			switch p.Kind {
			case IRPartToolResult:
				p.CallID = originalCallID(p.CallID)
			case IRPartToolCall:
				id := p.ID
				p.ID = originalCallID(id)
				if p.ID == id || m.Role != "assistant" || a.replayed[id] {
					continue
				}
				e := a.store.lookup(a.scope, id)
				if e == nil || e.size > remaining {
					continue
				}
				if a.replayed == nil {
					a.replayed = make(map[string]bool)
				}
				a.replayed[id] = true
				remaining -= e.size
				m.sealed = append(m.sealed, e.items...)
			}
		}
	}
	return len(a.replayed) != 0
}

// Codex already retries unreadable history inside its worker. For Grok,
// retry only a clear, unbilled rejection of a request we added seals to.
// Never touch a Responses client's own input or a stream in progress.
func (a *reasoningAttempt) rejected(resp *http.Response) bool {
	if a == nil || a.scope.provider != provider.ProviderGrok || len(a.replayed) == 0 ||
		resp.StatusCode != http.StatusBadRequest || resp.Header.Get("X-Apiary-Usage") != "" ||
		strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		return false
	}
	const limit = 64 << 10
	br := bufio.NewReaderSize(resp.Body, limit)
	resp.Body = struct {
		io.Reader
		io.Closer
	}{br, resp.Body}
	raw, err := br.Peek(limit)
	if err != io.EOF || !json.Valid(raw) || bytes.Contains(raw, []byte(`"usage"`)) ||
		bytes.Contains(raw, []byte(`"output"`)) || !provider.RejectedHistory(provider.DecodeStreamError(raw)) {
		return false
	}
	// Re-encode the original request after invalidating just these entries.
	// Their IDs still unwrap, so tool declarations and results stay paired.
	a.store.mu.Lock()
	defer a.store.mu.Unlock()
	for id := range a.replayed {
		delete(a.store.entries, id)
	}
	return true
}
