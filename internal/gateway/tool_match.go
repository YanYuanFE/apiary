package gateway

import (
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/agybridge"
	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/provider"
)

type toolProof struct {
	digest   string
	position int
}

func inspectParked(fields string, fn ParkedCallback) {
	if fn == nil {
		return
	}
	var ids, session, match string
	for _, field := range strings.Fields(fields) {
		name, value, _ := strings.Cut(field, "=")
		switch name {
		case "call_id":
			ids = value
		case "session_id":
			session = value
		case "match":
			match = value
		}
	}
	for id := range strings.SplitSeq(ids, ",") {
		if id = strings.TrimSpace(id); id != "" {
			fn(id, session, match)
		}
	}
}

// Resolve a renamed call only if all its declarations select one run.
// Two identical concurrent branches are ambiguous and must stay separate.
func (gw *Gateway) remapToolIDs(key, conversation, model, path string, body []byte, ids []string) []string {
	if !gw.hasToolMatch(key, model) {
		return nil
	}
	// A renamed or partial result is proof for a live callback only.
	// Cold conversion may synthesize missing siblings or escape IDs.
	live := protocolTranslation{liveTools: true, agyTools: true}
	var digest string
	var names []string
	protocol := provider.ProtocolForPath(path)
	if gw.hasToolMatchPrefix(key, model, "agy-") {
		if chat, _, err := live.request(protocol, provider.ProtocolChat, body, model); err == nil {
			digest, names = agybridge.ToolResultMatch(chat, agybridge.ToolScope(key, conversation))
		}
		if digest != "" {
			if matched := gw.matchDigest(key, model, digest, names, ids); len(matched) > 0 {
				return matched
			}
		}
	}
	messages, _, err := live.request(protocol, provider.ProtocolMessages, body, model)
	if err != nil {
		return nil
	}
	digest, names = claudebridge.ToolResultMatch(messages, key, conversation)
	return gw.matchDigest(key, model, digest, names, ids)
}

func (gw *Gateway) matchDigest(key, model, digest string, names, ids []string) []string {
	if digest == "" {
		return nil
	}
	peer := make([]string, len(names))
	gw.parkedMu.Lock()
	defer gw.parkedMu.Unlock()
	now := time.Now()
	var run parkedCallRoute
	for _, id := range names {
		if r, ok := gw.parkedCalls[id]; ok && r.expiresAt.After(now) {
			return nil
		}
	}
	for id, r := range gw.parkedCalls {
		if r.gatewayKeyID != key || r.match != digest || (r.model != "" && r.model != model && provider.BaseModelID(r.model) != provider.BaseModelID(model)) || r.sessionID == "" || !r.expiresAt.After(now) {
			continue
		}
		if run.sessionID != "" && (run.sessionID != r.sessionID || run.accountID != r.accountID || run.round != r.round) {
			return nil
		}
		if r.position < 0 || r.position >= len(peer) || peer[r.position] != "" {
			return nil
		}
		run = r
		peer[r.position] = id
	}
	mapped := make(map[string]string, len(names))
	for i, id := range names {
		if peer[i] == "" {
			return nil
		}
		mapped[id] = peer[i]
	}
	out := make([]string, len(ids))
	for i, id := range ids {
		if mapped[id] == "" {
			return nil
		}
		out[i] = mapped[id]
	}
	return out
}

// A client may send native tool outputs on every turn. Only pay for
// translating them when a live native run could match.
func (gw *Gateway) hasToolMatch(key, model string) bool { return gw.hasToolMatchPrefix(key, model, "") }

func (gw *Gateway) hasToolMatchPrefix(key, model, prefix string) bool {
	gw.parkedMu.Lock()
	defer gw.parkedMu.Unlock()
	now := time.Now()
	for _, r := range gw.parkedCalls {
		if r.gatewayKeyID == key && r.sessionID != "" && r.match != "" && strings.HasPrefix(r.match, prefix) && now.Before(r.expiresAt) &&
			(r.model == "" || r.model == model || provider.BaseModelID(r.model) == provider.BaseModelID(model)) {
			return true
		}
	}
	return false
}
