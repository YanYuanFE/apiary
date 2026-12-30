package codexbridge

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

const (
	codexTurnStateTTL        = 2 * time.Hour
	codexTurnStateMaxEntries = 512
	liteHeader               = "X-OpenAI-Internal-Codex-Responses-Lite"
	liteMetadata             = "ws_request_header_x_openai_internal_codex_responses_lite"
)

// CopyTurnHeaders forwards only request metadata. Account credentials,
// installation identity, and validated turn state are supplied separately by
// the worker.
func CopyTurnHeaders(dst, src http.Header) {
	for _, name := range []string{
		"X-Codex-Turn-Metadata",
		"X-OpenAI-Subagent",
		"X-Codex-Parent-Thread-Id",
		"X-Codex-Window-Id",
		"X-Codex-Beta-Features",
	} {
		if value := strings.TrimSpace(src.Get(name)); value != "" {
			dst.Set(name, value)
		}
	}
	if strings.EqualFold(strings.TrimSpace(src.Get(liteHeader)), "true") {
		dst.Set(liteHeader, "true")
	}
}

type codexTurnMetadata struct {
	Turn   string `json:"turn_id"`
	Thread string `json:"thread_id"`
	Source string `json:"thread_source"`
}

// Codex sends the metadata either as a JSON-encoded string or as the
// object itself. Some clients project these fields onto client_metadata.
func codexMetadata(cm map[string]any) codexTurnMetadata {
	var m codexTurnMetadata
	switch raw := cm["x-codex-turn-metadata"].(type) {
	case string:
		if json.Unmarshal([]byte(raw), &m) == nil {
			return m
		}
	case map[string]any:
		cm = raw
	}
	m.Turn, _ = cm["turn_id"].(string)
	m.Thread, _ = cm["thread_id"].(string)
	m.Source, _ = cm["thread_source"].(string)
	return m
}

// CallKind identifies auxiliary Codex requests, including hidden threads
// whose source is projected into metadata instead of a subagent header.
func CallKind(h http.Header, body []byte) string {
	if kind := strings.TrimSpace(h.Get("X-OpenAI-Subagent")); kind != "" {
		return kind
	}
	if h.Get("X-OpenAI-Memgen-Request") != "" {
		return "memgen"
	}
	var req struct {
		Metadata map[string]any `json:"client_metadata"`
	}
	if json.Unmarshal(body, &req) == nil {
		switch source := strings.TrimSpace(codexMetadata(req.Metadata).Source); source {
		case "", "user", "subagent":
		default:
			return source
		}
	}
	var meta codexTurnMetadata
	_ = json.Unmarshal([]byte(h.Get("X-Codex-Turn-Metadata")), &meta)
	return strings.TrimSpace(meta.Source)
}

func extractCodexThreadID(hdr http.Header, thread string) string {
	if thread = strings.TrimSpace(thread); thread != "" {
		return thread
	}
	if raw := hdr.Get("X-Codex-Turn-Metadata"); raw != "" {
		var m codexTurnMetadata
		if json.Unmarshal([]byte(raw), &m) == nil {
			return strings.TrimSpace(m.Thread)
		}
	}
	return ""
}

// A thread spans many turns. Never use its prompt cache key alone to
// associate a new turn with the last state returned by the upstream.
func extractCodexTurnKey(hdr http.Header, thread, turn string) string {
	if raw := hdr.Get("X-Codex-Turn-Metadata"); raw != "" && (thread == "" || turn == "") {
		var m codexTurnMetadata
		if json.Unmarshal([]byte(raw), &m) == nil {
			if thread == "" {
				thread = m.Thread
			}
			if turn == "" {
				turn = m.Turn
			}
		}
	}
	if turn = strings.TrimSpace(turn); turn == "" {
		return ""
	}
	return strings.TrimSpace(thread) + "\x00" + turn
}

type codexTurnCacheKey struct{ scope, id string }
type codexTurnStateEntry struct {
	state   string
	turnKey string // non-empty when bound to a specific thread+turn
	at      time.Time
}

type codexTurnCache map[codexTurnCacheKey]codexTurnStateEntry

// The worker owns one account. Scope both the implicit lookup and the
// explicit client-supplied state to the gateway key that received it, and
// enforce official Codex OnceLock semantics (first value per turn is sticky;
// a state bound to one turn is never reused by a different turn).
func (h *WorkerHandler) loadTurnState(scope, turnKey, incomingState string) string {
	now := time.Now()
	incoming := strings.TrimSpace(incomingState)
	h.turnStateMu.Lock()
	defer h.turnStateMu.Unlock()
	if turnKey != "" {
		if s := h.turnStates.get(scope, turnKey, now); s != "" {
			return s
		}
		if incoming != "" {
			if e, ok := h.knownTurnStates.getEntry(scope, incoming, now); ok {
				if e.turnKey != "" && e.turnKey != turnKey {
					return ""
				}
				return e.state
			}
		}
		return ""
	}
	if incoming != "" {
		if s := h.knownTurnStates.get(scope, incoming, now); s != "" {
			return s
		}
	}
	return ""
}

func (h *WorkerHandler) saveTurnState(scope, turnKey, state string) {
	state = strings.TrimSpace(state)
	if state == "" {
		return
	}
	now := time.Now()
	h.turnStateMu.Lock()
	defer h.turnStateMu.Unlock()
	if turnKey != "" {
		// Official Codex uses OnceLock per turn: once a turn receives its first
		// non-empty turn state, subsequent metadata frames must not overwrite it.
		if existing := h.turnStates.get(scope, turnKey, now); existing != "" {
			return
		}
		h.turnStates.putEntry(scope, turnKey, codexTurnStateEntry{
			state:   state,
			turnKey: turnKey,
			at:      now,
		})
	}
	if existing, ok := h.knownTurnStates.getEntry(scope, state, now); ok {
		if existing.turnKey == "" && turnKey != "" {
			existing.turnKey = turnKey
			existing.at = now
			h.knownTurnStates.putEntry(scope, state, existing)
		}
		return
	}
	h.knownTurnStates.putEntry(scope, state, codexTurnStateEntry{
		state:   state,
		turnKey: turnKey,
		at:      now,
	})
}

func (c codexTurnCache) getEntry(scope, id string, now time.Time) (codexTurnStateEntry, bool) {
	if id == "" {
		return codexTurnStateEntry{}, false
	}
	key := codexTurnCacheKey{scope, id}
	e, ok := c[key]
	if !ok {
		return codexTurnStateEntry{}, false
	}
	if now.Sub(e.at) > codexTurnStateTTL {
		delete(c, key)
		return codexTurnStateEntry{}, false
	}
	e.at = now
	c[key] = e
	return e, true
}

func (c codexTurnCache) get(scope, id string, now time.Time) string {
	e, ok := c.getEntry(scope, id, now)
	if !ok {
		return ""
	}
	return e.state
}

func (c *codexTurnCache) put(scope, id, state string, now time.Time) {
	c.putEntry(scope, id, codexTurnStateEntry{state: state, at: now})
}

func (c *codexTurnCache) putEntry(scope, id string, entry codexTurnStateEntry) {
	if id == "" {
		return
	}
	if *c == nil {
		*c = make(codexTurnCache)
	}
	key := codexTurnCacheKey{scope, id}
	if _, exists := (*c)[key]; !exists && len(*c) >= codexTurnStateMaxEntries {
		var oldest codexTurnCacheKey
		var at time.Time
		for k, e := range *c {
			if at.IsZero() || e.at.Before(at) {
				oldest, at = k, e.at
			}
		}
		delete(*c, oldest)
	}
	(*c)[key] = entry
}

// AuxiliaryCall identifies Codex calls outside the main conversation.
func AuxiliaryCall(header http.Header, body []byte, model string) bool {
	switch CallKind(header, body) {
	case "guardian", "auto_review", "guardian_review", "memory_consolidation", "memgen", "memory",
		"thread_title", "thread_title_reconsideration", "title_generation", "title", "thread_description",
		"thread_summary", "composer_predictions", "collab_spawn", "thread_spawn", "agent_job",
		"ambient_suggestions", "ambient_suggestion_safety":
		return true
	}
	return model == "codex-auto-review"
}
