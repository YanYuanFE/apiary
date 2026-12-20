package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/provider"
)

// Only digests are shared across requests. The gateway key, groups, session
// and actual account all participate in the digest, including on failover.
type grokSealState struct {
	refused bool
	expires time.Time
}

func (a *reasoningAttempt) sealKey(seal string) [sha256.Size]byte {
	s := a.scope
	h := sha256.New()
	for _, v := range []string{s.key, s.group, s.affinity, s.account, s.seatGroup, seal} {
		io.WriteString(h, v)
		h.Write([]byte{0})
	}
	return [sha256.Size]byte(h.Sum(nil))
}

func (a *reasoningAttempt) rememberSeal(key [sha256.Size]byte, refused bool) {
	s := a.store
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seals == nil {
		s.seals = make(map[[sha256.Size]byte]grokSealState)
	}
	const capacity = 1 << 16
	now := time.Now()
	if len(s.seals) >= capacity {
		for k, v := range s.seals {
			if !now.Before(v.expires) {
				delete(s.seals, k)
			}
		}
		if len(s.seals) >= capacity {
			for k := range s.seals {
				delete(s.seals, k)
				if len(s.seals) <= capacity*3/4 {
					break
				}
			}
		}
	}
	s.seals[key] = grokSealState{refused, now.Add(historyTTL)}
}

func (a *reasoningAttempt) sealState(key [sha256.Size]byte) (known, refused bool) {
	s := a.store
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.seals[key]
	if !ok || !time.Now().Before(v.expires) {
		return false, false
	}
	return true, v.refused
}

type sealedItem struct {
	Type      string
	Encrypted string `json:"encrypted_content"`
}

func (a *reasoningAttempt) noteGrokItem(raw []byte) {
	if !bytes.Contains(raw, []byte("encrypted_content")) && !bytes.Contains(raw, []byte(`\u`)) {
		return
	}
	var it struct {
		sealedItem
		Content json.RawMessage
	}
	if json.Unmarshal(raw, &it) != nil {
		return
	}
	if it.Encrypted != "" {
		a.rememberSeal(a.sealKey(it.Encrypted), false)
	}
	if it.Type == "agent_message" {
		var parts []sealedItem
		if json.Unmarshal(it.Content, &parts) != nil {
			return
		}
		for _, p := range parts {
			if p.Type == "encrypted_content" && p.Encrypted != "" {
				a.rememberSeal(a.sealKey(p.Encrypted), false)
			}
		}
	}
}

// At most three progressively smaller replays, each requiring a fresh,
// explicit rejection before output. Never remove a native checkpoint.
type grokReplay struct {
	attempt    *reasoningAttempt
	checkpoint bool
	stage      int
}

const (
	omitRefused = iota
	omitForeign
	omitAll
	omitCompaction
)

func (r *grokReplay) omit(seal string, compaction bool) bool {
	if seal == "" || compaction && r.checkpoint {
		return false
	}
	key := r.attempt.sealKey(seal)
	known, refused := r.attempt.sealState(key)
	// A compaction returned by this account may be the only copy
	// of the earlier conversation, even on a store:false turn.
	if compaction && known && !refused {
		return false
	}
	if r.stage == omitRefused {
		return refused
	}
	if compaction != (r.stage == omitCompaction) || r.stage == omitForeign && known && !refused {
		return false
	}
	r.attempt.rememberSeal(key, true)
	return true
}

// Re-encode validated fields without expanding every HTML character in
// code and tool results. Recheck the worker bound after inserting notes.
func replayJSON(v any) []byte {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if enc.Encode(v) != nil {
		return nil
	}
	return bytes.TrimSuffix(b.Bytes(), []byte{'\n'})
}

func (r *grokReplay) filter(body []byte) ([]byte, bool) {
	var q wireObject
	var items []json.RawMessage
	if json.Unmarshal(body, &q) != nil || json.Unmarshal(q["input"], &items) != nil {
		return body, false
	}
	kept := items[:0]
	changed := false
	for _, raw := range items {
		var it sealedItem
		if json.Unmarshal(raw, &it) == nil {
			compact := it.Type == "compaction" || it.Type == "compaction_summary" || it.Type == "context_compaction"
			if r.omit(it.Encrypted, compact) {
				changed = true
				if it.Type == "reasoning" || compact {
					continue
				}
				var m wireObject
				if json.Unmarshal(raw, &m) != nil {
					return body, false
				}
				delete(m, "encrypted_content")
				raw = replayJSON(m)
			}
			if it.Type == "agent_message" {
				if next, ok := r.agentMessage(raw); ok {
					raw, changed = next, true
				}
			}
		}
		kept = append(kept, raw)
	}
	if !changed {
		return body, false
	}
	q["input"] = replayJSON(kept)
	out := replayJSON(q)
	if len(out) == 0 || len(out) > guard.MaxInspectBytes {
		return body, false
	}
	return out, true
}

// Agent notifications can also carry a sealed part. Keep the envelope and
// all visible text. NEW_TASK messages are instructions, not sealed replies.
func (r *grokReplay) agentMessage(raw []byte) ([]byte, bool) {
	var m wireObject
	var parts []json.RawMessage
	if json.Unmarshal(raw, &m) != nil || json.Unmarshal(m["content"], &parts) != nil {
		return nil, false
	}
	message := false
	for _, part := range parts {
		var p struct{ Type, Text string }
		if json.Unmarshal(part, &p) == nil && p.Type == "input_text" && strings.HasPrefix(p.Text, "Message Type: MESSAGE\n") {
			message = true
			break
		}
	}
	if !message {
		return nil, false
	}
	changed := false
	for i, part := range parts {
		var p sealedItem
		if json.Unmarshal(part, &p) == nil && p.Type == "encrypted_content" && r.omit(p.Encrypted, false) {
			parts[i] = json.RawMessage(`{"type":"input_text","text":"[This message was sealed by another server and could not be opened here. The agent's final result will still arrive as text.]"}`)
			changed = true
		}
	}
	if !changed {
		return nil, false
	}
	m["content"] = replayJSON(parts)
	return replayJSON(m), true
}

func (r *grokReplay) next(body []byte) ([]byte, bool) {
	// Carried items were supplied only by this gateway, under this scope.
	// Invalidate the rejected references, leaving original call IDs untouched.
	if a := r.attempt; len(a.replayed) > 0 {
		a.store.revoke(a.replayed)
		a.replayed = nil
		r.stage = omitForeign
	}
	for r.stage < omitCompaction {
		r.stage++
		if b, ok := r.filter(body); ok {
			return b, true
		}
	}
	return body, false
}

// Only peek once. The ordinary forwarder consumes the same buffered bytes
// and live reader if the stream commits or does not qualify for recovery.
func (r *grokReplay) request(client *http.Client, req *http.Request, body []byte) (*http.Response, *ssePeekResult, error) {
	ctx := req.Context()
	for {
		resp, err := requestWorker(client, req)
		if err != nil || r == nil || ctx.Err() != nil || workerNoRetry(resp.Header) {
			return resp, nil, err
		}
		var peek *ssePeekResult
		if resp.StatusCode >= 200 && resp.StatusCode < 300 && strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
			p := peekSSEBeforeCommitWithTimeout(ctx, resp.Body, defaultSSEPeekTTL)
			peek = &p
			if !p.failed || p.started || p.failure == nil || p.failure.NoRetry || !provider.RejectedHistory(*p.failure) {
				return resp, peek, nil
			}
		} else if !grokRejectedHTTP(resp) {
			return resp, nil, nil
		}
		// An unreadable history is not a transient failure of the account.
		resp.Header.Set("X-Apiary-No-Retry", "1")
		if ctx.Err() != nil {
			return resp, peek, nil
		}
		retry, ok := r.next(body)
		if !ok {
			return resp, peek, nil
		}
		resp.Body.Close()
		req = req.Clone(ctx)
		req.Body = io.NopCloser(bytes.NewReader(retry))
		req.ContentLength, req.GetBody = int64(len(retry)), nil
		body = retry
	}
}
