package claudebridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

// A session hint alone cannot distinguish branches. Hash normalized message
// boundaries, the worker's effective instructions, and the caller's scope.
// Only the digest survives the request. Tool results have their own park path.
type turnKey [sha256.Size]byte

func (k turnKey) append(part string) turnKey {
	h := sha256.New()
	h.Write(k[:])
	io.WriteString(h, part)
	var out turnKey
	h.Sum(out[:0])
	return out
}

// A tool round can arrive as several HTTP requests, then reappear as one
// user message (or vice versa). Hash the prefix once, results by call ID,
// and the follow-up blocks separately, retaining no raw messages.
type resultHistory struct {
	base    turnKey
	results map[string]turnKey
	extra   []turnKey
}

func (h resultHistory) active() bool { return len(h.results) != 0 }

func (h *resultHistory) add(base turnKey, role, id string, content any) bool {
	if role != "tool" && role != "user" {
		return false
	}
	blocks, ok := content.([]any)
	if role == "tool" {
		blocks = []any{map[string]any{"type": "tool_result", "tool_use_id": id, "content": content}}
	} else if !ok {
		if !h.active() {
			return false
		}
		blocks = []any{map[string]any{"type": "text", "text": content}}
	}
	if !h.active() {
		if !slices.ContainsFunc(blocks, func(v any) bool {
			b, _ := v.(map[string]any)
			return b["type"] == "tool_result" && asString(b["tool_use_id"]) != ""
		}) {
			return false
		}
		h.base, h.results = base, make(map[string]turnKey)
	}
	for _, v := range blocks {
		b, _ := v.(map[string]any)
		raw, _ := json.Marshal(v)
		if key := asString(b["tool_use_id"]); b["type"] == "tool_result" && key != "" {
			h.results[key] = h.results[key].append(string(raw))
		} else {
			h.extra = append(h.extra, sha256.Sum256(raw))
		}
	}
	return true
}

func (h resultHistory) digest() turnKey {
	ids := make([]string, 0, len(h.results))
	for id := range h.results {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	k := h.base
	for _, id := range ids {
		result := h.results[id]
		k = k.append(string(result[:]))
	}
	for _, part := range h.extra {
		k = k.append(string(part[:]))
	}
	return k
}

func (turn *CanonicalTurn) prefix(keyID, conversation string) turnKey {
	if keyID == "" || turn.HasImage || len(turn.Images) > 0 {
		return turnKey{}
	}
	if len(turn.ToolResults) > 0 {
		if turn.beforeTools == (turnKey{}) || turn.batch != nil && turn.batch.shared {
			return turnKey{}
		}
	} else if turn.latest == "" {
		return turnKey{}
	}
	b, err := json.Marshal([]any{keyID, conversation, turn.Model, turn.System, turn.Tools, turn.WebSearch, turn.Effort, turn.ThinkingDisabled})
	if err != nil {
		return turnKey{}
	}
	key := turnKey(sha256.Sum256(b))
	for _, part := range turn.history {
		key = key.append(part)
	}
	return key
}

func (s *TUISession) remember(turn CanonicalTurn, res *TurnResult) {
	if turn.prefixKey == (turnKey{}) || res.APIStatus >= 400 || len(res.ToolCalls) > 0 || strings.TrimSpace(res.Text) == "" {
		return
	}
	key := turn.prefixKey
	if len(turn.ToolResults) == 0 {
		key = key.append("[user]\n" + turn.latest)
	}
	key = key.append("[assistant]\n" + strings.TrimSpace(res.Text))
	s.mu.Lock()
	s.nextTurn = key
	s.mu.Unlock()
}

func (s *TUISession) continuation() turnKey {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nextTurn
}

func (s *TUISession) follows(turn CanonicalTurn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.webSearch == turn.WebSearch && (s.parkScope == (turnKey{}) || s.parkScope == turn.parkScope) &&
		(turn.System == "" && turn.beforeTools == (turnKey{}) || s.parkSystem == (turnKey{}) || s.parkSystem == (turnKey{}).append(turn.System)) &&
		(turn.beforeTools == (turnKey{}) || s.heard == (turnKey{}) || s.heard == turn.beforeTools)
}

// Claim the matching process exactly once, under the same lock as eviction.
// Each concurrent branch can independently resume the last confirmed reply.
func (p *TUISessionPool) takeContinuation(key turnKey) (*TUISession, *transcriptSnapshot) {
	if key == (turnKey{}) {
		return nil, nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pruneSnapshotsLocked(time.Now())
	snap := p.snapshots[key]
	for _, s := range p.sessions {
		if s.continuation() != key || s.IsBusyOrWaiting() || !s.ParkedSince().IsZero() || !s.AcquireTurn() {
			continue
		}
		s.mu.Lock()
		s.nextTurn = turnKey{}
		s.mu.Unlock()
		return s, nil
	}
	return nil, snap
}

// Keep an immutable checkpoint after a confirmed reply. A busy or canceled
// turn may have appended partial rows, so never reread it for a branch.
const (
	maxTranscript      = 4 << 20
	maxSnapshotsBytes  = 16 << 20
	maxSnapshots       = 32
	maxOneOffSnapshots = 8
)

type transcriptSnapshot struct {
	uuid    string
	data    []byte
	expires time.Time
	oneOff  bool
}

func (p *TUISessionPool) pruneSnapshotsLocked(now time.Time) {
	total := 0
	oneOffs := 0
	for key, s := range p.snapshots {
		if !now.Before(s.expires) {
			delete(p.snapshots, key)
			continue
		}
		total += len(s.data)
		if s.oneOff {
			oneOffs++
		}
	}
	evict := func(preferOneOff bool) bool {
		var victim turnKey
		found := false
		for k, s := range p.snapshots {
			if preferOneOff && !s.oneOff {
				continue
			}
			if !found || s.expires.Before(p.snapshots[victim].expires) {
				victim = k
				found = true
			}
		}
		if !found {
			return false
		}
		if p.snapshots[victim].oneOff {
			oneOffs--
		}
		total -= len(p.snapshots[victim].data)
		delete(p.snapshots, victim)
		return true
	}
	for oneOffs > maxOneOffSnapshots {
		if !evict(true) {
			break
		}
	}
	for total > maxSnapshotsBytes || len(p.snapshots) > maxSnapshots {
		if oneOffs > 0 && evict(true) {
			continue
		}
		if !evict(false) {
			break
		}
	}
}

func (p *TUISessionPool) saveSnapshot(s *TUISession, oneOff bool) {
	key := s.continuation()
	if key == (turnKey{}) || !s.IsRealClaude || s.IsClosed() || !s.ParkedSince().IsZero() {
		return
	}
	readConfirmed := func() ([]byte, bool) {
		f, err := os.Open(s.TranscriptPath)
		if err != nil {
			return nil, false
		}
		defer f.Close()
		data, err := io.ReadAll(io.LimitReader(f, maxTranscript+1))
		if err != nil || len(data) == 0 || len(data) > maxTranscript {
			return nil, false
		}
		// If Claude Code is mid-write on a trailing metadata row (e.g. last-prompt), truncate
		// to the last complete newline so the confirmed reply snapshot is still preserved.
		if data[len(data)-1] != '\n' {
			lastNL := bytes.LastIndexByte(data, '\n')
			if lastNL < 0 {
				return nil, false
			}
			data = data[:lastNL+1]
		}
		assistant := false
		for _, line := range bytes.Split(bytes.TrimSpace(data), []byte{'\n'}) {
			var row struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(line, &row) != nil {
				return nil, false
			}
			if row.Type == "assistant" || row.Type == "user" {
				assistant = row.Type == "assistant"
			}
		}
		return data, assistant
	}
	var data []byte
	var ok bool
	for attempt := 0; attempt < 8; attempt++ {
		if data, ok = readConfirmed(); ok {
			break
		}
		if s.IsClosed() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !ok {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	select {
	case <-p.stopCh:
		return
	default:
	}
	if p.snapshots == nil {
		p.snapshots = make(map[turnKey]*transcriptSnapshot)
	}
	now := time.Now()
	p.snapshots[key] = &transcriptSnapshot{uuid: s.TranscriptUUID, data: data, expires: now.Add(p.idleTTL), oneOff: oneOff}
	p.pruneSnapshotsLocked(now)
}

// Only an original call in this conversation with a replaced opening
// supersedes the parked run. Edits further down are independent branches.
func (s *TUISession) compactedBy(turn CanonicalTurn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.parkScope == turn.parkScope && s.opening != (turnKey{}) && turn.opening != (turnKey{}) && s.opening != turn.opening && s.busyTurns == 0 && !s.acceptingTools && (s.pending == nil || len(s.pending.parts) == 0)
}

// Call IDs are client-local aliases. Use declaration positions only for
// prefix matching, leaving the original IDs in the prompt and MCP payload.
type historyIDs map[string]string

func (ids historyIDs) id(id string, declare bool) string {
	if id == "" {
		return ""
	}
	if alias, ok := ids[id]; ok {
		return alias
	}
	if !declare {
		return id
	}
	alias := "#" + strconv.Itoa(len(ids))
	ids[id] = alias
	return alias
}

func (ids historyIDs) content(role string, content any) any {
	blocks, ok := content.([]any)
	if !ok {
		return content
	}
	var normalized []any
	for i, v := range blocks {
		b, _ := v.(map[string]any)
		key := ""
		switch {
		case role == "assistant" && b["type"] == "tool_use":
			key = "id"
		case role == "user" && b["type"] == "tool_result":
			key = "tool_use_id"
		default:
			continue
		}
		if normalized == nil {
			normalized = slices.Clone(blocks)
		}
		copyBlock := maps.Clone(b)
		copyBlock[key] = ids.id(asString(b[key]), key == "id")
		normalized[i] = copyBlock
	}
	if normalized != nil {
		return normalized
	}
	return content
}
