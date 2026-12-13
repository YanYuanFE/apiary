package gateway

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
)

// Repair missing IDs before routing as well as when translating a standalone
// request. Only a cold native Chat relay should synthesize missing answers.
func repairChatBody(body []byte, pair bool) []byte {
	if !bytes.Contains(body, []byte(`"tool_calls"`)) && !bytes.Contains(body, []byte(`\u`)) &&
		(!pair || !bytes.Contains(body, []byte(`"tool_call_id"`)) && !bytes.Contains(body, []byte(`"assistant"`))) {
		return body
	}
	// Routing and cross-protocol conversion only need to check IDs. Avoid
	// decoding large tool results or images on requests already carrying IDs.
	if !pair && chatIDsPresent(body) {
		return body
	}
	var raw map[string]json.RawMessage
	var msgs []map[string]any
	if json.Unmarshal(body, &raw) != nil || decodeWire(raw["messages"], &msgs) != nil {
		return body
	}
	changed := fillChatCallIDs(msgs)
	if pair {
		paired := pairChatMessages(msgs)
		changed = changed || !reflect.DeepEqual(paired, msgs)
		msgs = paired
	}
	if !changed {
		return body
	}
	b, err := json.Marshal(msgs)
	if err != nil {
		return body
	}
	raw["messages"] = b
	b, err = json.Marshal(raw)
	if err != nil {
		return body
	}
	return b
}

func chatIDsPresent(body []byte) bool {
	var q struct {
		Messages []struct {
			Calls []struct{ ID string } `json:"tool_calls"`
		}
	}
	if json.Unmarshal(body, &q) != nil {
		return false
	}
	for _, m := range q.Messages {
		for _, call := range m.Calls {
			if call.ID == "" {
				return false
			}
		}
	}
	return true
}

// An agent may have stored an upstream call with no ID. Give that call and
// its result the same stable ID even when the history is replayed later.
// Results already carrying IDs never consume a slot in the missing-ID list.
func fillChatCallIDs(msgs []map[string]any) bool {
	var pending []string
	changed := false
	for i, m := range msgs {
		switch m["role"] {
		case "assistant":
			calls, _ := m["tool_calls"].([]any)
			if len(calls) == 0 {
				continue
			}
			pending = nil
			used := make(map[string]bool, len(calls))
			for _, raw := range calls {
				call, _ := raw.(map[string]any)
				id, _ := call["id"].(string)
				used[id] = true
			}
			if !used[""] {
				continue
			}
			for j, raw := range calls {
				call, _ := raw.(map[string]any)
				if id, _ := call["id"].(string); call == nil || id != "" {
					continue
				}
				fn, _ := call["function"].(map[string]any)
				name, _ := fn["name"].(string)
				var args []byte
				if value, ok := fn["arguments"]; ok {
					args, _ = json.Marshal(value)
				}
				sum := sha256.Sum256(fmt.Appendf(nil, "%d.%d\x00%s\x00%s", i, j, name, args))
				id := fmt.Sprintf("call_%x", sum[:12])
				for used[id] {
					id += "_"
				}
				used[id] = true
				call["id"] = id
				pending = append(pending, id)
				changed = true
			}
		case "tool":
			if id, _ := m["tool_call_id"].(string); id == "" && len(pending) > 0 {
				m["tool_call_id"], pending = pending[0], pending[1:]
			}
		}
	}
	return changed
}

func emptyChatText(m map[string]any) bool {
	switch v := m["content"].(type) {
	case nil:
		return true
	case string:
		return strings.TrimSpace(v) == ""
	case []any:
		for _, part := range v {
			p, _ := part.(map[string]any)
			if p["type"] != "text" || strings.TrimSpace(extractTextFromAny(p["text"])) != "" {
				return false
			}
		}
		return true
	}
	return false
}

// Strict Chat servers require one contiguous answer per assistant tool
// call. Keep real results first in declaration order. An interrupted call
// receives a diagnostic only when the exchange is closed.
func pairChatMessages(msgs []map[string]any) []map[string]any {
	out := make([]map[string]any, 0, len(msgs))
	var ids []string
	var held []map[string]any
	answers := map[string]map[string]any{}
	flush := func() {
		for _, id := range ids {
			if m := answers[id]; m != nil {
				out = append(out, m)
			}
		}
		for _, id := range ids {
			if answers[id] == nil {
				out = append(out, map[string]any{"role": "tool", "tool_call_id": id, "content": "[The result of this tool call is unavailable: the turn was interrupted.]"})
			}
		}
		out = append(out, held...)
		held, ids = nil, nil
		clear(answers)
	}
	for _, m := range msgs {
		switch m["role"] {
		case "assistant":
			calls, _ := m["tool_calls"].([]any)
			blank := emptyChatText(m) && m["function_call"] == nil && m["audio"] == nil && m["prefix"] != true && m["partial"] != true && extractTextFromAny(m["refusal"]) == ""
			if len(calls) == 0 && blank {
				continue
			}
			if len(ids) > 0 && len(calls) > 0 && len(held) == 0 && blank && len(out) > 0 && len(answers) == len(ids) && allUnanswered(answers) {
				last := maps.Clone(out[len(out)-1])
				prev, _ := last["tool_calls"].([]any)
				last["tool_calls"] = append(slices.Clone(prev), calls...)
				if text, _ := m["reasoning_content"].(string); text != "" {
					last["reasoning_content"] = extractTextFromAny(last["reasoning_content"]) + text
				}
				out[len(out)-1] = last
			} else {
				flush()
				out = append(out, m)
			}
			for _, c := range calls {
				call, _ := c.(map[string]any)
				if id, _ := call["id"].(string); id != "" {
					if _, seen := answers[id]; !seen {
						ids = append(ids, id)
						answers[id] = nil
					}
				}
			}
			continue
		case "tool":
			id, _ := m["tool_call_id"].(string)
			if prev, ok := answers[id]; ok {
				if prev == nil {
					answers[id] = m
				}
				continue
			}
			flush()
			text := extractTextFromAny(m["content"])
			if strings.TrimSpace(text) == "" {
				text = "Tool result received."
			}
			if n := len(out); n > 0 && out[n-1]["role"] == "user" {
				if prior, ok := out[n-1]["content"].(string); ok {
					out[n-1] = maps.Clone(out[n-1])
					out[n-1]["content"] = prior + "\n\n" + text
					continue
				}
			}
			m = map[string]any{"role": "user", "content": text}
		case "system", "developer":
			if len(ids) > 0 {
				held = append(held, m)
				continue
			}
		default:
			flush()
		}
		out = append(out, m)
	}
	flush()
	return out
}

func allUnanswered(answers map[string]map[string]any) bool {
	for _, m := range answers {
		if m != nil {
			return false
		}
	}
	return true
}
