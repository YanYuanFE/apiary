package agybridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
)

type chatMessage struct {
	Role       string         `json:"role"`
	Content    any            `json:"content"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
	ToolCalls  []chatToolCall `json:"tool_calls,omitempty"`
	IsError    bool           `json:"is_error,omitempty"`
}
type chatToolCall struct {
	ID       string `json:"id"`
	Function struct {
		Name      string `json:"name"`
		Arguments any    `json:"arguments"`
	} `json:"function"`
}

// Keep free-form numeric identifiers exact across matching, hashing and
// tool argument reconstruction. A float64 rounds adjacent large integers.
func decodeToolJSON(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if len(bytes.TrimSpace(raw[dec.InputOffset():])) != 0 {
		return fmt.Errorf("unexpected trailing JSON data")
	}
	return nil
}

func givenArgs(a any) any {
	if a == nil {
		return map[string]any{}
	}
	if s, ok := a.(string); ok {
		var value any
		if decodeToolJSON([]byte(s), &value) == nil {
			return value
		}
	}
	return a
}

// Gemini can turn a free-form parameter into JSON text at any depth.
// Two different strings remain different unless one JSON-quotes the other.
func sameArgs(a, b any) bool {
	if s, ok := a.(string); ok {
		if t, both := b.(string); both {
			if s == t {
				return true
			}
			quoted := func(raw, want string) bool {
				var decoded any
				return decodeToolJSON([]byte(raw), &decoded) == nil && decoded == want
			}
			return quoted(s, t) || quoted(t, s)
		}
		var next any
		if decodeToolJSON([]byte(s), &next) != nil {
			return false
		}
		if _, again := next.(string); again {
			return false
		}
		return sameArgs(next, b)
	}
	if _, ok := b.(string); ok {
		return sameArgs(b, a)
	}
	switch left := a.(type) {
	case []any:
		right, ok := b.([]any)
		if !ok || len(left) != len(right) {
			return false
		}
		for i, v := range left {
			if !sameArgs(v, right[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		right, ok := b.(map[string]any)
		if !ok || len(left) != len(right) {
			return false
		}
		for k, v := range left {
			if other, ok := right[k]; !ok || !sameArgs(v, other) {
				return false
			}
		}
		return true
	default:
		return jsonEqual(a, b)
	}
}

// A digest only selects a candidate. The worker compares actual arguments
// with sameArgs before delivering any result.
func digestArg(value any, depth int) any {
	if depth > 64 {
		return value
	}
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, x := range v {
			out[key] = digestArg(x, depth+1)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, x := range v {
			out[i] = digestArg(x, depth+1)
		}
		return out
	case string:
		var decoded any
		if decodeToolJSON([]byte(v), &decoded) == nil {
			return digestArg(decoded, depth+1)
		}
	}
	return value
}

var callNoteRE = regexp.MustCompile(`\[From the result of (?:[^\n\[\]]*? \(tool call ([^\s()\[\]]+)\)|tool call ([^\s()\[\]]+)):\]`)

func normalizedNotes(content any, ids map[string]string) any {
	replace := func(text string) string {
		return callNoteRE.ReplaceAllStringFunc(text, func(note string) string {
			m := callNoteRE.FindStringSubmatchIndex(note)
			if m[2] < 0 {
				m = m[2:]
			}
			if id := ids[note[m[2]:m[3]]]; id != "" {
				return note[:m[2]] + id + note[m[3]:]
			}
			return note
		})
	}
	switch v := content.(type) {
	case string:
		return replace(v)
	case []any:
		out := append([]any(nil), v...)
		for i, part := range v {
			obj, ok := part.(map[string]any)
			if !ok || obj["type"] != "text" && obj["type"] != "input_text" {
				continue
			}
			if text, ok := obj["text"].(string); ok {
				copy := map[string]any{}
				for k, x := range obj {
					copy[k] = x
				}
				copy["text"] = replace(text)
				out[i] = copy
			}
		}
		return out
	}
	return content
}

func normalizedHistory(messages []chatMessage, loose bool) []chatMessage {
	ids := map[string]string{}
	out := append([]chatMessage(nil), messages...)
	for i := range out {
		m := &out[i]
		if len(m.ToolCalls) > 0 {
			m.ToolCalls = append([]chatToolCall(nil), m.ToolCalls...)
			for j := range m.ToolCalls {
				c := &m.ToolCalls[j]
				if c.ID != "" {
					if ids[c.ID] == "" {
						ids[c.ID] = fmt.Sprintf("#%d", len(ids))
					}
					c.ID = ids[c.ID]
				}
				c.Function.Arguments = givenArgs(c.Function.Arguments)
				if loose {
					c.Function.Arguments = digestArg(c.Function.Arguments, 0)
				}
			}
		} else if m.Role == "tool" && ids[m.ToolCallID] != "" {
			m.ToolCallID = ids[m.ToolCallID]
		} else if m.Role == "user" && len(ids) > 0 {
			m.Content = normalizedNotes(m.Content, ids)
		}
		if m.Role == "developer" {
			m.Role = "system"
		}
		m.Content = normalizedContent(m.Content)
	}
	return out
}

func equalHistory(a, b []chatMessage) bool {
	if len(a) != len(b) {
		return false
	}
	a, b = normalizedHistory(a, false), normalizedHistory(b, false)
	for i, x := range a {
		y := b[i]
		if x.Role != y.Role || x.ToolCallID != y.ToolCallID || x.IsError != y.IsError || len(x.ToolCalls) != len(y.ToolCalls) || !jsonEqual(x.Content, y.Content) {
			return false
		}
		for j, c := range x.ToolCalls {
			d := y.ToolCalls[j]
			if c.ID != d.ID || c.Function.Name != d.Function.Name || !sameArgs(c.Function.Arguments, d.Function.Arguments) {
				return false
			}
		}
	}
	return true
}

func jsonEqual(a, b any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

// With the original pending IDs a shorter history may finish the current
// step. It must never become a reusable native prefix.
func cutEarlierHistory(expected, actual []chatMessage) bool {
	for len(expected) > 0 && len(actual) > 0 && jsonEqual(expected[0], actual[0]) {
		expected = expected[1:]
		actual = actual[1:]
	}
	for len(expected) > 0 && len(actual) > 0 && jsonEqual(expected[len(expected)-1], actual[len(actual)-1]) {
		expected = expected[:len(expected)-1]
		actual = actual[:len(actual)-1]
	}
	if len(expected) == 0 || len(actual) > len(expected) {
		return false
	}
	a, _ := json.Marshal(expected)
	b, _ := json.Marshal(actual)
	if len(actual) > 0 && len(b) >= len(a) {
		return false
	}
	if len(actual) < len(expected) {
		return true
	}
	for i, x := range expected {
		y := actual[i]
		if x.Role == "tool" {
			x.Content = ""
			y.Content = ""
		}
		if !jsonEqual(x, y) {
			return false
		}
	}
	return true
}

func historyKey(scope, model string, messages []chatMessage, loose bool) string {
	if scope == "" || len(messages) == 0 {
		return ""
	}
	h := sha256.New()
	_ = json.NewEncoder(h).Encode([]any{scope, model, normalizedHistory(messages, loose)})
	return hex.EncodeToString(h.Sum(nil))
}

type sessionPrefix struct {
	key string
	// Only the strict key is persisted. Within one worker a client can
	// change the representation of a free-form argument between requests.
	candidate *argumentProof
}

type argumentProof struct {
	digest string
	args   string
}

func (a *argumentProof) matches(other *argumentProof) bool {
	if a == nil || other == nil || a.digest != other.digest {
		return false
	}
	return sameArgs(givenArgs(a.args), givenArgs(other.args))
}

func chatPrefix(scope, model string, req chatReq, excludeLast bool, appendAssistant string) sessionPrefix {
	messages := req.Messages
	if excludeLast && len(messages) > 0 {
		messages = messages[:len(messages)-1]
	}
	if appendAssistant != "" {
		messages = append(messages[:len(messages):len(messages)], chatMessage{Role: "assistant", Content: appendAssistant})
	}
	prefix := sessionPrefix{key: historyKey(scope, model, messages, false)}
	var args []any
	for _, m := range messages {
		for _, call := range m.ToolCalls {
			args = append(args, givenArgs(call.Function.Arguments))
		}
	}
	if len(args) > 0 {
		// Bound the in-memory proof independently of the transcript length.
		if raw, err := json.Marshal(args); err == nil && len(raw) <= 256<<10 {
			prefix.candidate = &argumentProof{digest: historyKey(scope, model, messages, true), args: string(raw)}
		}
	}
	return prefix
}

func pendingIndex(messages []chatMessage) int {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role == "assistant" && len(messages[i].ToolCalls) > 0 {
			return i
		}
	}
	return -1
}

func toolMatchKey(scope string, prefix []chatMessage, calls []chatToolCall) string {
	if scope == "" || len(calls) == 0 {
		return ""
	}
	history := append(prefix[:len(prefix):len(prefix)], chatMessage{Role: "assistant", ToolCalls: calls})
	return "agy-" + historyKey(scope, "agy-tool", history, true)
}

// ToolResultMatch provides the gateway with a scoped, order-preserving key.
// Only a complete declaration and a bijection to the returned results qualify.
func ToolResultMatch(body []byte, scope string) (string, []string) {
	var req chatReq
	if decodeToolJSON(body, &req) != nil {
		return "", nil
	}
	i := pendingIndex(req.Messages)
	if i < 0 {
		return "", nil
	}
	results := extractTrailingToolResults(req)
	calls := req.Messages[i].ToolCalls
	if len(calls) != len(results) {
		return "", nil
	}
	ids := make([]string, len(calls))
	seen := map[string]bool{}
	for i, c := range calls {
		if c.ID == "" || seen[c.ID] {
			return "", nil
		}
		seen[c.ID] = true
		ids[i] = c.ID
	}
	for _, r := range results {
		if !seen[r.CallID] {
			return "", nil
		}
		delete(seen, r.CallID)
	}
	return toolMatchKey(scope, req.Messages[:i], calls), ids
}

func callsForClient(pending []*agyPendingCall) []chatToolCall {
	out := make([]chatToolCall, len(pending))
	for i, c := range pending {
		out[i].ID = c.CallID
		out[i].Function.Name = c.OrigName
		out[i].Function.Arguments = c.Arguments
	}
	return out
}

// Record the call with its result so replay doesn't teach agy to write
// literal function invocations in assistant text.
func replayToolHistory(messages []chatMessage) []chatMessage {
	calls := map[string]chatToolCall{}
	out := append([]chatMessage(nil), messages...)
	for i, m := range messages {
		for _, call := range m.ToolCalls {
			calls[call.ID] = call
		}
		if m.Role != "tool" {
			continue
		}
		label := "Tool result (" + m.ToolCallID + ")"
		if c, ok := calls[m.ToolCallID]; ok {
			args, _ := json.Marshal(givenArgs(c.Function.Arguments))
			label = fmt.Sprintf("[called %s %s as %s]\n%s", c.Function.Name, args, c.ID, label)
		}
		if m.IsError {
			label += " [error]"
		}
		blocks := []any{map[string]any{"type": "text", "text": label + ":"}}
		if v, ok := m.Content.([]any); ok {
			blocks = append(blocks, v...)
		} else if s, ok := m.Content.(string); ok {
			blocks = append(blocks, map[string]any{"type": "text", "text": s})
		}
		out[i] = chatMessage{Role: "user", Content: blocks}
	}
	return out
}

func (p *parkedAgyTurn) matches(req chatReq, results []agyIncomingToolResult) (map[string]string, bool) {
	if len(results) == 0 || len(results) != len(p.pendingOrder) {
		return nil, false
	}
	i := pendingIndex(req.Messages)
	remap := map[string]string{}
	if i < 0 {
		if len(req.Messages) > 0 && req.Messages[0].Role != "tool" {
			return nil, false
		}
		for _, call := range p.pendingOrder {
			remap[call.CallID] = call.CallID
		}
	} else {
		asked := req.Messages[i].ToolCalls
		if len(asked) != len(p.pendingOrder) {
			return nil, false
		}
		rotated := false
		for j, c := range asked {
			want := p.pendingOrder[j]
			if c.ID == "" || remap[c.ID] != "" || c.Function.Name != want.OrigName || !sameArgs(givenArgs(c.Function.Arguments), givenArgs(want.Arguments)) {
				return nil, false
			}
			remap[c.ID] = want.CallID
			rotated = rotated || c.ID != want.CallID
		}
		if !equalHistory(p.history, req.Messages[:i]) {
			if rotated || !p.holding() || !cutEarlierHistory(p.history, req.Messages[:i]) {
				return nil, false
			}
		} else if !validResults(results, remap) {
			return nil, false
		} else {
			return remap, false
		}
	}
	if !validResults(results, remap) {
		return nil, false
	}
	return remap, true
}

func validResults(results []agyIncomingToolResult, remap map[string]string) bool {
	seen := map[string]bool{}
	for _, r := range results {
		if remap[r.CallID] == "" || seen[r.CallID] {
			return false
		}
		seen[r.CallID] = true
	}
	return true
}

// ToolScope keeps gateway account ownership and the optional client session
// together for both live callbacks and native session keys.
func ToolScope(key, conversation string) string {
	if key == "" || conversation == "" {
		return key
	}
	return key + "\x00" + conversation
}

func completeExchange(req chatReq, results []agyIncomingToolResult) bool {
	i := pendingIndex(req.Messages)
	if i < 0 || len(results) == 0 || len(results) != len(req.Messages[i].ToolCalls) {
		return false
	}
	ids := map[string]string{}
	for _, c := range req.Messages[i].ToolCalls {
		if c.ID == "" || ids[c.ID] != "" {
			return false
		}
		ids[c.ID] = c.ID
	}
	return validResults(results, ids)
}

func normalizedContent(value any) any {
	switch v := value.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(v)
	case []any:
		var text []string
		for _, raw := range v {
			part, _ := raw.(map[string]any)
			if part["type"] != "text" && part["type"] != "input_text" {
				return v
			}
			body, _ := part["text"].(string)
			text = append(text, body)
		}
		return strings.TrimSpace(strings.Join(text, "\n"))
	}
	return value
}
