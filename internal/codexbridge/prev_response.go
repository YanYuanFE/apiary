package codexbridge

import (
	"encoding/json"
	"strings"
	"sync"
	"time"
)

const (
	prevResponseTTL        = 2 * time.Hour
	prevResponseMaxEntries = 2048
)

type prevResponseEntry struct {
	items        []json.RawMessage
	instructions string
	expiresAt    time.Time
}

// prevResponseStore caches per-scope (GatewayKey) Responses turn history in memory so
// clients sending `previous_response_id` against ChatGPT's stateless store=false backend
// receive full reconstructed context (modeled after Magpie's prev_response.go).
type prevResponseStore struct {
	mu      sync.Mutex
	entries map[string]prevResponseEntry
}

var sharedPrevResponses = newPrevResponseStore()

// SaveWarmupResponse records a locally-answered WebSocket warmup turn (generate: false)
// under scope so the client's next turn referencing previous_response_id restores full context.
func SaveWarmupResponse(scope, responseID, instructions string, inputItems []any) {
	sharedPrevResponses.Save(scope, responseID, instructions, inputItems, nil, time.Now())
}

func newPrevResponseStore() *prevResponseStore {
	return &prevResponseStore{
		entries: make(map[string]prevResponseEntry),
	}
}

func prevResponseKey(scope, responseID string) string {
	return strings.TrimSpace(scope) + "|" + strings.TrimSpace(responseID)
}

func (s *prevResponseStore) Get(scope, responseID string, now time.Time) (items []any, instructions string, ok bool) {
	if s == nil || strings.TrimSpace(scope) == "" || strings.TrimSpace(responseID) == "" {
		return nil, "", false
	}
	if now.IsZero() {
		now = time.Now()
	}
	key := prevResponseKey(scope, responseID)
	s.mu.Lock()
	ent, found := s.entries[key]
	if found && now.After(ent.expiresAt) {
		delete(s.entries, key)
		found = false
	}
	s.mu.Unlock()
	if !found {
		return nil, "", false
	}
	out := make([]any, 0, len(ent.items))
	for _, raw := range ent.items {
		var v any
		if json.Unmarshal(raw, &v) == nil && v != nil {
			out = append(out, v)
		}
	}
	return out, ent.instructions, true
}

func (s *prevResponseStore) Save(scope, responseID, instructions string, inputItems []any, outputItems []json.RawMessage, now time.Time) {
	if s == nil || strings.TrimSpace(scope) == "" || strings.TrimSpace(responseID) == "" {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	combined := make([]json.RawMessage, 0, len(inputItems)+len(outputItems))
	for _, it := range inputItems {
		if b, err := json.Marshal(it); err == nil {
			combined = append(combined, b)
		}
	}
	for _, raw := range outputItems {
		if len(raw) > 0 {
			cp := make(json.RawMessage, len(raw))
			copy(cp, raw)
			combined = append(combined, cp)
		}
	}

	key := prevResponseKey(scope, responseID)
	s.mu.Lock()
	if s.entries == nil {
		s.entries = make(map[string]prevResponseEntry)
	}
	if len(s.entries) >= prevResponseMaxEntries {
		for k, v := range s.entries {
			if now.After(v.expiresAt) {
				delete(s.entries, k)
			}
		}
		if len(s.entries) >= prevResponseMaxEntries {
			// Evict earliest-expiring entry.
			var oldestKey string
			var oldestExp time.Time
			for k, v := range s.entries {
				if oldestKey == "" || v.expiresAt.Before(oldestExp) {
					oldestKey, oldestExp = k, v.expiresAt
				}
			}
			if oldestKey != "" {
				delete(s.entries, oldestKey)
			}
		}
	}
	s.entries[key] = prevResponseEntry{
		items:        combined,
		instructions: instructions,
		expiresAt:    now.Add(prevResponseTTL),
	}
	s.mu.Unlock()
}

// extractCompletedResponse extracts response.id and response.output from a response.completed
// SSE payload (either wrapped {"type":"response.completed","response":{...}} or raw response JSON).
func extractCompletedResponse(data []byte) (responseID string, outputItems []json.RawMessage) {
	var wrapped struct {
		Type     string `json:"type"`
		Response struct {
			ID     string            `json:"id"`
			Output []json.RawMessage `json:"output"`
		} `json:"response"`
	}
	if json.Unmarshal(data, &wrapped) == nil && wrapped.Response.ID != "" {
		return wrapped.Response.ID, wrapped.Response.Output
	}
	var direct struct {
		ID     string            `json:"id"`
		Output []json.RawMessage `json:"output"`
	}
	if json.Unmarshal(data, &direct) == nil && direct.ID != "" {
		return direct.ID, direct.Output
	}
	return "", nil
}
