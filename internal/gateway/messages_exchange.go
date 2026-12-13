package gateway

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"regexp"
	"strings"
	"unicode/utf8"
)

var messagesIDChars = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// Reserve the prefix too, so a provider's own mp_ IDs round-trip.
func messagesCallID(id string) string {
	if id == "" || messagesIDChars.MatchString(id) && !strings.HasPrefix(id, "mp_") {
		return id
	}
	return "mp_" + base64.RawURLEncoding.EncodeToString([]byte(id))
}

func rawMessagesCallID(id string) string {
	s, ok := strings.CutPrefix(id, "mp_")
	if !ok {
		return id
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || !utf8.Valid(b) || messagesCallID(string(b)) != id {
		return id
	}
	return string(b)
}

// A live callback can arrive over Messages even when the previous request
// used a different API. Keep all native extensions and nested tool payloads.
func restoreLiveMessagesIDs(body []byte) []byte {
	if !bytes.Contains(body, []byte("mp_")) && !bytes.Contains(body, []byte(`\u`)) {
		return body
	}
	var q map[string]any
	if decodeWire(body, &q) != nil {
		return body
	}
	changed := false
	msgs, _ := q["messages"].([]any)
	for _, m := range msgs {
		msg, _ := m.(map[string]any)
		blocks, _ := msg["content"].([]any)
		for _, b := range blocks {
			block, _ := b.(map[string]any)
			field := "id"
			switch block["type"] {
			case "tool_use":
			case "tool_result":
				field = "tool_use_id"
			default:
				continue
			}
			id, _ := block[field].(string)
			if raw := rawMessagesCallID(id); raw != id {
				block[field] = raw
				changed = true
			}
		}
	}
	if changed {
		if out, err := json.Marshal(q); err == nil {
			return out
		}
	}
	return body
}

// Adjacent tool results answer one assistant turn. Preserve ordinary user
// boundaries, especially a screenshot followed by a separate instruction.
func messagesExchanges(turns []IRMessage, live bool) []IRMessage {
	out := make([]IRMessage, 0, len(turns))
	for _, m := range turns {
		merge := m.Role == "assistant" || m.Role == "tool"
		if n := len(out); merge && n > 0 && m.Role == out[n-1].Role {
			out[n-1].Parts = append(out[n-1].Parts, m.Parts...)
		} else {
			m.Parts = append([]IRPart(nil), m.Parts...)
			out = append(out, m)
		}
	}
	// The live worker already has the calls. Siblings may answer them
	// in separate requests, so never infer a missing result here.
	if live {
		return out
	}
	var pending []string
	open := make(map[string]bool)
	for i := 0; i < len(out) || len(pending) > 0; i++ {
		if i == len(out) {
			out = append(out, IRMessage{Role: "user"})
		}
		m := &out[i]
		if m.Role == "assistant" {
			var calls []IRPart
			head := m.Parts[:0]
			for _, p := range m.Parts {
				if p.Kind == IRPartToolCall {
					pending = append(pending, p.ID)
					open[p.ID] = true
					calls = append(calls, p)
				} else if len(calls) > 0 && p.Kind == IRPartThinking {
					calls = append(calls, p)
				} else {
					head = append(head, p)
				}
			}
			m.Parts = append(head, calls...)
			continue
		}
		if len(pending) == 0 && m.Role != "tool" {
			continue
		}
		var answers, rest []IRPart
		for _, p := range m.Parts {
			if p.Kind != IRPartToolResult {
				rest = append(rest, p)
				continue
			}
			if unanswered, known := open[p.CallID]; !known {
				if strings.TrimSpace(p.Text) == "" && len(p.Images) == 0 {
					p.Text = "Tool result received."
				}
				if p.Text != "" {
					rest = append(rest, IRPart{Kind: IRPartText, Text: p.Text})
				}
				rest = append(rest, p.Images...)
			} else if unanswered {
				open[p.CallID] = false
				answers = append(answers, p)
			}
		}
		for _, id := range pending {
			if open[id] {
				answers = append(answers, IRPart{Kind: IRPartToolResult, CallID: id, IsError: true,
					Text: "[The result of this tool call is unavailable: the turn was interrupted.]"})
			}
		}
		m.Parts = append(answers, rest...)
		clear(open)
		pending = nil
	}
	return out
}
