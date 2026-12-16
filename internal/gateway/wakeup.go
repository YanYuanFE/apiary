package gateway

import (
	"encoding/json"
	"slices"
	"strings"
	"time"
)

// A batch contains no routing information. Its membership survives removal
// of the live session for the lifetime of the bounded call-affinity entries.
// Both registration and copying the order are protected by parkedMu.
type toolBatch struct {
	ids []string
}

func (gw *Gateway) registerBatchLocked(id string, route parkedCallRoute) *toolBatch {
	now := time.Now()
	same := func(r parkedCallRoute) bool {
		return r.batch != nil && now.Before(r.expiresAt) && r.gatewayKeyID == route.gatewayKeyID && r.accountID == route.accountID &&
			r.sessionID == route.sessionID && r.round == route.round && r.model == route.model
	}
	// The worker publishes call IDs in order, with the first ID as the
	// round reference. Older registrations only identify the session.
	first := gw.parkedCalls[route.round]
	if route.round != id && route.sessionID != "" && !same(first) {
		for _, r := range gw.parkedCalls {
			if same(r) {
				first = r
				break
			}
		}
	}
	if !same(first) {
		return &toolBatch{ids: []string{id}}
	}
	ids := first.batch.ids
	if !slices.Contains(ids, id) {
		index := len(ids)
		if route.match != "" {
			for index > 0 && gw.parkedCalls[ids[index-1]].position > route.position {
				index--
			}
		}
		first.batch.ids = slices.Insert(ids, index, id)
	}
	return first.batch
}

func (gw *Gateway) toolRouteLocked(key, id string, now time.Time) (parkedCallRoute, bool) {
	r, ok := gw.parkedCalls[id]
	if !ok || !now.Before(r.expiresAt) {
		r, ok = gw.callAffinity[id]
	}
	return r, ok && now.Before(r.expiresAt) && (r.gatewayKeyID == "" || r.gatewayKeyID == key)
}

func (gw *Gateway) knownToolBatch(key string, ids []string) bool {
	gw.parkedMu.Lock()
	defer gw.parkedMu.Unlock()
	now := time.Now()
	for _, id := range ids {
		if _, ok := gw.toolRouteLocked(key, id, now); ok {
			return true
		}
	}
	return false
}

// Each participant registers its immutable input before dialing the worker.
// Only the worker's shared-turn acknowledgement permits merging it into a
// continuation. No extra session cache survives the last reservation.
type wakeupPart struct {
	batch                       *wakeupReservation
	origin                      *toolBatch
	key                         string
	invalid                     bool
	partial, replayable, shared bool
	order, calls                []string
	submitted                   map[string]string // client ID -> worker ID
	renamed                     bool
	prefix, following           []json.RawMessage
	outputs                     map[string]json.RawMessage
}

type wakeItem struct {
	Type, Role, ID string
	CallID         string `json:"call_id"`
}

func (gw *Gateway) wakeupPart(key, account, session string, ids []string, body []byte) *wakeupPart {
	return gw.matchWakeupPart(key, account, session, ids, ids, body)
}

func (gw *Gateway) matchWakeupPart(key, account, session string, ids, clientIDs []string, body []byte) *wakeupPart {
	p := &wakeupPart{key: key, submitted: make(map[string]string), renamed: !slices.Equal(ids, clientIDs)}
	if len(ids) != len(clientIDs) || !gw.matchBatch(p, account, session, ids) {
		p.invalid = true
		return p
	}
	for i, id := range clientIDs {
		p.submitted[id] = ids[i]
	}
	// Require the original call declarations for cold replay. A live
	// session, in contrast, can be resumed with the results alone.
	var q struct {
		Input    json.RawMessage
		Messages []struct {
			Role      string
			Content   json.RawMessage
			ToolCalls []wakeItem `json:"tool_calls"`
		}
	}
	if json.Unmarshal(body, &q) != nil {
		p.invalid = true
		return p
	}
	var input []wakeItem
	_ = json.Unmarshal(q.Input, &input)
	// Collect only the final assistant call group. Interrupted calls in
	// earlier history must not make the current batch incomplete.
	inCalls := false
	for _, item := range input {
		switch item.Type {
		case "function_call", "custom_tool_call", "tool_search_call":
			if !inCalls {
				p.calls = nil
			}
			p.calls = append(p.calls, firstNonEmpty(item.CallID, item.ID))
			inCalls = true
		case "function_call_output", "custom_tool_call_output", "tool_search_output":
			if item.CallID != "" {
				inCalls = false
			}
		default:
			if item.Role == "user" {
				inCalls = false
			}
		}
	}
	inCalls = false
	for _, msg := range q.Messages {
		if msg.Role != "assistant" {
			inCalls = false
			continue
		}
		var blocks []wakeItem
		_ = json.Unmarshal(msg.Content, &blocks)
		if strings.HasPrefix(session, "agysess_") && len(msg.ToolCalls) == 0 && !slices.ContainsFunc(blocks, func(b wakeItem) bool { return b.Type == "tool_use" }) {
			continue
		}
		if !inCalls {
			p.calls = nil
		}
		inCalls = true
		for _, call := range msg.ToolCalls {
			p.calls = append(p.calls, call.ID)
		}
		for _, part := range blocks {
			if part.Type == "tool_use" {
				p.calls = append(p.calls, rawMessagesCallID(part.ID))
			}
		}
	}
	declared := make(map[string]bool)
	for _, id := range p.calls {
		if id == "" || declared[id] || p.origin != nil && !p.renamed && !slices.Contains(p.order, id) {
			p.invalid = true
			return p
		}
		declared[id] = true
		if p.submitted[id] == "" {
			p.partial = true
		}
	}
	p.invalid = len(p.submitted) != len(ids) || p.renamed && len(p.calls) != len(p.order)
	p.replayable = !p.invalid && !p.partial && len(declared) > 0 && len(declared) == len(p.submitted)
	return p
}

// Never combine known calls from different sessions or assistant turns.
// If none are known, the caller's own complete declarations can still
// supply a cold prompt (e.g. after a gateway restart).
func (gw *Gateway) matchBatch(p *wakeupPart, account, session string, ids []string) bool {
	gw.parkedMu.Lock()
	defer gw.parkedMu.Unlock()
	now := time.Now()
	for i, id := range ids {
		r, ok := gw.toolRouteLocked(p.key, id, now)
		if session != "" && (!ok || r.accountID != account || r.sessionID != session) {
			return false
		}
		if !ok {
			r.batch = nil
		}
		if i > 0 && p.origin != r.batch {
			return false
		}
		p.origin = r.batch
	}
	if p.origin != nil {
		p.order = slices.Clone(p.origin.ids)
		p.partial = len(ids) != len(p.order)
	}
	return true
}

// Split only the current request. Its parent already contains the complete
// preceding exchange, possibly shared by many response IDs.
func (p *wakeupPart) readInput(body []byte) {
	var q struct{ Input json.RawMessage }
	if json.Unmarshal(body, &q) != nil || len(q.Input) == 0 {
		return
	}
	var items []json.RawMessage
	if q.Input[0] == '{' {
		items = []json.RawMessage{q.Input}
	} else if json.Unmarshal(q.Input, &items) != nil {
		return
	}
	p.outputs = make(map[string]json.RawMessage)
	for _, raw := range items {
		var item wakeItem
		if json.Unmarshal(raw, &item) != nil {
			continue
		}
		if workerID := p.submitted[item.CallID]; workerID != "" && (item.Type == "function_call_output" || item.Type == "custom_tool_call_output" || item.Type == "tool_search_output") {
			p.outputs[workerID] = raw
		} else if len(p.outputs) == 0 {
			p.prefix = append(p.prefix, raw)
		} else {
			p.following = append(p.following, raw)
		}
	}
}

func (p *wakeupPart) mergeHistory(tr *PodLoadTracker, t *historyTurn) bool {
	if p.batch == nil || len(p.outputs) == 0 || len(p.order) == 0 {
		return false
	}
	tr.mu.Lock()
	parts := slices.Clone(p.batch.parts)
	tr.mu.Unlock()
	byID := make(map[string]*wakeupPart)
	for _, part := range parts {
		if part.key == p.key && part.origin == p.origin {
			for id := range part.outputs {
				byID[id] = part
			}
		}
	}
	// Each request may use a different set of aliases. Gather by worker
	// ID, then write the aliases declared by this particular response.
	items := slices.Clone(p.prefix)
	var following []json.RawMessage
	seen := map[string]bool{}
	for i, id := range p.order {
		part := byID[id]
		if part == nil {
			return false
		}
		clientID := id
		if p.renamed {
			clientID = p.calls[i]
		}
		output := part.outputs[id]
		if p.renamed || part.renamed {
			var fields map[string]json.RawMessage
			if json.Unmarshal(output, &fields) != nil {
				return false
			}
			fields["call_id"], _ = json.Marshal(clientID)
			output, _ = json.Marshal(fields)
		}
		items = append(items, output)
		for _, raw := range part.following {
			if !seen[string(raw)] {
				following = append(following, raw)
				seen[string(raw)] = true
			}
		}
	}
	if b, err := json.Marshal(append(items, following...)); err == nil {
		t.input = arrayItems(b)
		return true
	}
	return false
}
