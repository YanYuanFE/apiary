package codexbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"sync"
	"time"
)

const (
	refusedSealTTL         = 2 * time.Hour
	refusedSealMaxScopes   = 2048
	refusedSealMaxPerScope = 256
)

type refusedSealEntry struct {
	hashes  map[[32]byte]struct{}
	touched time.Time
}

// refusedSealCache remembers SHA-256 hashes of encrypted_content seals refused by
// this Codex worker's account for a given conversation scope (Magpie refusedSeals).
// Subsequent turns strip those exact foreign seals proactively before hitting upstream,
// while leaving new seals created by this account intact.
type refusedSealCache struct {
	mu      sync.Mutex
	entries map[string]*refusedSealEntry
}

func sealScopeKey(accountID, gwKey, cacheKey, threadID string) string {
	var base string
	switch {
	case threadID != "":
		base = gwKey + "|t:" + threadID
	case cacheKey != "":
		base = gwKey + "|c:" + cacheKey
	default:
		return ""
	}
	if accountID != "" {
		return accountID + "|" + base
	}
	return base
}

func (c *refusedSealCache) remember(scope string, hashes [][32]byte, now time.Time) {
	if c == nil || scope == "" || len(hashes) == 0 {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[string]*refusedSealEntry)
	}
	if len(c.entries) >= refusedSealMaxScopes {
		c.pruneLocked(now)
	}
	e := c.entries[scope]
	if e == nil || now.Sub(e.touched) > refusedSealTTL {
		e = &refusedSealEntry{hashes: make(map[[32]byte]struct{}, len(hashes))}
		c.entries[scope] = e
	}
	e.touched = now
	for _, h := range hashes {
		if len(e.hashes) >= refusedSealMaxPerScope {
			break
		}
		e.hashes[h] = struct{}{}
	}
}

func (c *refusedSealCache) lookup(scope string, now time.Time) map[[32]byte]struct{} {
	if c == nil || scope == "" {
		return nil
	}
	if now.IsZero() {
		now = time.Now()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.entries[scope]
	if e == nil {
		return nil
	}
	if now.Sub(e.touched) > refusedSealTTL {
		delete(c.entries, scope)
		return nil
	}
	if len(e.hashes) == 0 {
		return nil
	}
	e.touched = now
	out := make(map[[32]byte]struct{}, len(e.hashes))
	for h := range e.hashes {
		out[h] = struct{}{}
	}
	return out
}

func (c *refusedSealCache) pruneLocked(now time.Time) {
	var oldestKey string
	var oldestTime time.Time
	for k, e := range c.entries {
		if now.Sub(e.touched) > refusedSealTTL {
			delete(c.entries, k)
			continue
		}
		if oldestKey == "" || e.touched.Before(oldestTime) {
			oldestKey = k
			oldestTime = e.touched
		}
	}
	if len(c.entries) >= refusedSealMaxScopes && oldestKey != "" {
		delete(c.entries, oldestKey)
	}
}

func hashSealString(s string) [32]byte {
	return sha256.Sum256([]byte(s))
}

func hasEncryptedBytes(body []byte) bool {
	return bytes.Contains(body, []byte("encrypted_content")) || bytes.Contains(body, []byte("encrypted_output"))
}

func collectCodexSealHashes(body []byte) map[[32]byte]struct{} {
	if !hasEncryptedBytes(body) {
		return nil
	}
	var q struct {
		Input []json.RawMessage `json:"input"`
	}
	if json.Unmarshal(body, &q) != nil || len(q.Input) == 0 {
		return nil
	}
	out := make(map[[32]byte]struct{})
	for _, raw := range q.Input {
		if !hasEncryptedBytes(raw) {
			continue
		}
		var item map[string]any
		if json.Unmarshal(raw, &item) != nil {
			continue
		}
		collectSealsFromValue(item, out)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func collectSealsFromValue(v any, out map[[32]byte]struct{}) {
	switch x := v.(type) {
	case map[string]any:
		for _, field := range []string{"encrypted_content", "encrypted_output"} {
			if s, ok := x[field].(string); ok && s != "" {
				out[hashSealString(s)] = struct{}{}
			}
		}
		if sub, ok := x["content"]; ok {
			collectSealsFromValue(sub, out)
		}
		if sub, ok := x["output"]; ok {
			collectSealsFromValue(sub, out)
		}
	case []any:
		for _, el := range x {
			collectSealsFromValue(el, out)
		}
	}
}

func diffRemovedSealHashes(before, after []byte) [][32]byte {
	prev := collectCodexSealHashes(before)
	if len(prev) == 0 {
		return nil
	}
	curr := collectCodexSealHashes(after)
	var removed [][32]byte
	for h := range prev {
		if _, still := curr[h]; !still {
			removed = append(removed, h)
		}
	}
	return removed
}

// withoutRememberedCodexSeals proactively removes only the specific encrypted_content
// seals remembered as refused by this worker's account, leaving all other seals untouched.
func withoutRememberedCodexSeals(body []byte, refused map[[32]byte]struct{}) ([]byte, bool) {
	if len(refused) == 0 || !hasEncryptedBytes(body) {
		return nil, false
	}
	var m map[string]json.RawMessage
	var items []json.RawMessage
	if json.Unmarshal(body, &m) != nil || json.Unmarshal(m["input"], &items) != nil {
		return nil, false
	}
	kept := make([]json.RawMessage, 0, len(items))
	changed := false
	for _, raw := range items {
		if !hasEncryptedBytes(raw) {
			kept = append(kept, raw)
			continue
		}
		rewritten, drop, itemChanged := stripRememberedItemSeals(raw, refused)
		if itemChanged {
			changed = true
		}
		if drop {
			continue
		}
		kept = append(kept, rewritten)
	}
	if !changed {
		return nil, false
	}
	m["input"], _ = json.Marshal(kept)
	out, err := json.Marshal(m)
	return out, err == nil
}

func stripRememberedItemSeals(raw []byte, refused map[[32]byte]struct{}) (out []byte, drop bool, changed bool) {
	var item map[string]json.RawMessage
	if json.Unmarshal(raw, &item) != nil {
		return raw, false, false
	}
	var typ string
	_ = json.Unmarshal(item["type"], &typ)

	var topEnc string
	if rawEnc, ok := item["encrypted_content"]; ok {
		_ = json.Unmarshal(rawEnc, &topEnc)
	}
	_, topRefused := refused[hashSealString(topEnc)]
	topRefused = topEnc != "" && topRefused

	switch typ {
	case "reasoning", "compaction", "compaction_summary", "context_compaction":
		if topRefused {
			return nil, true, true
		}
		return raw, false, false

	case "agent_message":
		itemChanged := false
		if topRefused {
			delete(item, "encrypted_content")
			itemChanged = true
		}
		if len(item["content"]) > 0 {
			var parts []map[string]any
			dec := json.NewDecoder(bytes.NewReader(item["content"]))
			dec.UseNumber()
			if dec.Decode(&parts) == nil {
				var author string
				_ = json.Unmarshal(item["author"], &author)
				note := sealedAgentMessageNote(author)
				partsChanged := false
				for i, p := range parts {
					if c, _ := p["encrypted_content"].(string); c != "" {
						if _, ok := refused[hashSealString(c)]; ok {
							if p["type"] == "encrypted_content" {
								parts[i] = map[string]any{"type": "input_text", "text": note}
							} else {
								delete(p, "encrypted_content")
							}
							partsChanged = true
						}
					}
				}
				if partsChanged {
					if cb, err := json.Marshal(parts); err == nil {
						item["content"] = cb
						itemChanged = true
					}
				}
			}
		}
		if !itemChanged {
			return raw, false, false
		}
		b, err := json.Marshal(item)
		if err != nil {
			return raw, false, false
		}
		return b, false, true

	case "function_call_output", "custom_tool_call_output", "local_shell_call_output":
		itemChanged := false
		if topRefused {
			delete(item, "encrypted_content")
			itemChanged = true
		}
		if rawEncOut, ok := item["encrypted_output"]; ok {
			var s string
			if json.Unmarshal(rawEncOut, &s) == nil && s != "" {
				if _, ok := refused[hashSealString(s)]; ok {
					delete(item, "encrypted_output")
					itemChanged = true
				}
			}
		}
		if rawOut, ok := item["output"]; ok && len(rawOut) > 0 && hasEncryptedBytes(rawOut) {
			var parsed any
			dec := json.NewDecoder(bytes.NewReader(rawOut))
			dec.UseNumber()
			if dec.Decode(&parsed) == nil {
				if cleaned, outChanged := stripRememberedOutputValue(parsed, refused); outChanged {
					if b, err := json.Marshal(cleaned); err == nil {
						item["output"] = b
						itemChanged = true
					}
				}
			}
		}
		if !itemChanged {
			return raw, false, false
		}
		b, err := json.Marshal(item)
		if err != nil {
			return raw, false, false
		}
		return b, false, true

	default:
		if !topRefused {
			return raw, false, false
		}
		delete(item, "encrypted_content")
		b, err := json.Marshal(item)
		if err != nil {
			return raw, false, false
		}
		return b, false, true
	}
}

func stripRememberedOutputValue(v any, refused map[[32]byte]struct{}) (any, bool) {
	switch x := v.(type) {
	case []any:
		kept := make([]any, 0, len(x))
		changed := false
		for _, el := range x {
			pm, ok := el.(map[string]any)
			if !ok {
				kept = append(kept, el)
				continue
			}
			pt, _ := pm["type"].(string)
			enc, _ := pm["encrypted_content"].(string)
			encOut, _ := pm["encrypted_output"].(string)
			if (pt == "encrypted_content" || pt == "encrypted_function_output") &&
				((enc != "" && isHashRefused(enc, refused)) || (encOut != "" && isHashRefused(encOut, refused))) {
				changed = true
				continue
			}
			elemChanged := false
			if enc != "" && isHashRefused(enc, refused) {
				delete(pm, "encrypted_content")
				elemChanged = true
			}
			if encOut != "" && isHashRefused(encOut, refused) {
				delete(pm, "encrypted_output")
				elemChanged = true
			}
			if sub, ok := pm["content"]; ok {
				if cleanedSub, subChanged := stripRememberedOutputValue(sub, refused); subChanged {
					pm["content"] = cleanedSub
					elemChanged = true
				}
			}
			if elemChanged {
				changed = true
			}
			kept = append(kept, pm)
		}
		if !changed {
			return v, false
		}
		if len(kept) == 0 {
			return "", true
		}
		return kept, true

	case map[string]any:
		pt, _ := x["type"].(string)
		enc, _ := x["encrypted_content"].(string)
		encOut, _ := x["encrypted_output"].(string)
		if (pt == "encrypted_content" || pt == "encrypted_function_output") &&
			((enc != "" && isHashRefused(enc, refused)) || (encOut != "" && isHashRefused(encOut, refused))) {
			return "", true
		}
		changed := false
		if enc != "" && isHashRefused(enc, refused) {
			delete(x, "encrypted_content")
			changed = true
		}
		if encOut != "" && isHashRefused(encOut, refused) {
			delete(x, "encrypted_output")
			changed = true
		}
		if sub, ok := x["content"]; ok {
			if cleanedSub, subChanged := stripRememberedOutputValue(sub, refused); subChanged {
				x["content"] = cleanedSub
				changed = true
			}
		}
		return x, changed

	default:
		return v, false
	}
}

func isHashRefused(s string, refused map[[32]byte]struct{}) bool {
	if s == "" || len(refused) == 0 {
		return false
	}
	_, ok := refused[hashSealString(s)]
	return ok
}

func sealedAgentMessageNote(author string) string {
	author = strings.TrimSpace(author)
	if author == "" {
		author = "another agent"
	}
	return "[This message from " + author + " was sealed by the server that answered that agent, and only that server can open it, so it was left out here. An agent's final result still reaches the agent that spawned it as text.]"
}
