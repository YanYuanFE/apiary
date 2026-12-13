package claudebridge

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"strings"
)

type toolMatch struct {
	digest string
	ids    []string
}

func (turn *CanonicalTurn) setScope(key, conversation string) {
	turn.parkScope = turnKey{}.append(key).append(conversation).append(turn.Model)
}

// The digest is over an ordered exchange with normalized arguments.
// No prompt, tool input or client-chosen identifier is retained in the gateway.
func (turn *CanonicalTurn) matchFor(prefix turnKey, calls []ToolCallEvent) toolMatch {
	if len(calls) == 0 || prefix == (turnKey{}) {
		return toolMatch{}
	}
	k := turn.parkScope.append(string(prefix[:]))
	seen := make(map[string]bool)
	var ids []string
	for _, call := range calls {
		if call.CallID == "" || call.Name == "" || seen[call.CallID] {
			return toolMatch{}
		}
		seen[call.CallID] = true
		ids = append(ids, call.CallID)
		var args map[string]any
		d := json.NewDecoder(bytes.NewReader(call.Arguments))
		d.UseNumber()
		if d.Decode(&args) != nil || args == nil {
			return toolMatch{}
		}
		raw, err := json.Marshal(args)
		if err != nil {
			return toolMatch{}
		}
		k = k.append(call.Name).append(string(raw))
	}
	return toolMatch{digest: hex.EncodeToString(k[:]), ids: ids}
}

func (turn *CanonicalTurn) readCalls(content any) {
	parts, _ := content.([]any)
	for _, raw := range parts {
		p, _ := raw.(map[string]any)
		if p["type"] != "tool_use" {
			continue
		}
		args, _ := json.Marshal(p["input"])
		turn.declared = append(turn.declared, ToolCallEvent{CallID: asString(p["id"]), Name: asString(p["name"]), Arguments: args})
	}
}

// ToolResultMatch uses the same Messages representation as the target
// worker, including the gateway's verified conversation scope.
func ToolResultMatch(body []byte, key, conversation string) (string, []string) {
	turn := parseCanonicalTurn("/v1/messages", body)
	turn.setScope(key, conversation)
	m := turn.matchFor(turn.beforeTools, turn.declared)
	return m.digest, m.ids
}

// Remap only when all results refer to one uniquely identified batch.
// Preserve the client's own IDs in history and on replay.
func (s *TUISession) remapResults(turn *CanonicalTurn) {
	s.mu.Lock()
	parked := s.match
	s.mu.Unlock()
	if parked.digest == "" || len(turn.declared) != len(parked.ids) {
		return
	}
	for _, result := range turn.ToolResults {
		for _, id := range parked.ids {
			if result.ToolUseID == id {
				return
			}
		}
	}
	match := turn.matchFor(turn.beforeTools, turn.declared)
	if match.digest != parked.digest {
		return
	}
	byID := make(map[string]string)
	for i, id := range match.ids {
		byID[id] = parked.ids[i]
	}
	for _, result := range turn.ToolResults {
		if strings.TrimSpace(byID[result.ToolUseID]) == "" {
			return
		}
	}
	for i := range turn.ToolResults {
		result := &turn.ToolResults[i]
		result.ToolUseID = byID[result.ToolUseID]
	}
}
