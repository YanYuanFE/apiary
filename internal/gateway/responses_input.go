package gateway

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/apiary-dev/apiary/internal/provider"
)

// Providers may deliver arguments as deltas, a final snapshot, or both.
// An output index and an item id refer to the same accumulator.
type responseInput struct {
	lastCall string
	aliases  map[string]string
	text     map[string]*strings.Builder
}

func (r *responseInput) key(m, item map[string]any) string {
	if r.aliases == nil {
		r.aliases = make(map[string]string)
		r.text = make(map[string]*strings.Builder)
	}
	id, _ := item["id"].(string)
	if id == "" {
		id, _ = m["item_id"].(string)
	}
	call, _ := item["call_id"].(string)
	if call == "" {
		call, _ = m["call_id"].(string)
	}
	index := ""
	if v, ok := m["output_index"]; ok {
		index = fmt.Sprint("#", v)
	}
	key := ""
	for _, alias := range []string{id, call, index} {
		if v := r.aliases[alias]; v != "" {
			key = v
			break
		}
	}
	if key == "" {
		key = firstErrField(id, call, index, "#0")
	}
	for _, alias := range []string{id, call, index} {
		if alias != "" {
			r.aliases[alias] = key
		}
	}
	return key
}

func (c *irCollector) responseFragment(key, value string, thought, full bool) {
	if value == "" {
		return
	}
	if thought {
		key = "thought:" + key
	}
	b := c.incoming.text[key]
	if b == nil {
		b = &strings.Builder{}
		c.incoming.text[key] = b
	}
	if full {
		var ok bool
		value, ok = strings.CutPrefix(value, b.String())
		if !ok {
			return
		}
	}
	b.WriteString(value)
	if thought {
		c.onThinking(value)
	} else {
		c.onText(value)
	}
}
func (c *irCollector) responseSnapshot(key string, item map[string]any) {
	switch item["type"] {
	case "function_call":
		id, _ := item["call_id"].(string)
		if id == "" && c.toolByKey[key] == nil {
			id, _ = item["id"].(string)
		}
		name, _ := item["name"].(string)
		args, _ := item["arguments"].(string)
		if obj, ok := item["arguments"].(map[string]any); ok {
			b, _ := json.Marshal(obj)
			args = string(b)
		}
		c.incoming.lastCall = key
		c.onToolCall(key, id, name, "")
		a := &c.toolByKey[key].pending
		a.snapshot = fullerArguments(a.snapshot, args)
	case "message", "reasoning":
		field := "content"
		thought := item["type"] == "reasoning"
		if thought {
			c.carry.observe(key, item)
			field = "summary"
		}
		parts, _ := item[field].([]any)
		if thought && !slices.ContainsFunc(parts, func(v any) bool { p, _ := v.(map[string]any); s, _ := p["text"].(string); return s != "" }) {
			parts, _ = item["content"].([]any)
		}
		for idx, raw := range parts {
			part, _ := raw.(map[string]any)
			if thought && part["type"] != nil && part["type"] != "summary_text" && part["type"] != "reasoning_text" && part["type"] != "text" {
				continue
			}
			text, _ := part["text"].(string)
			if part["type"] == "refusal" {
				text, _ = part["refusal"].(string)
			}
			c.responseFragment(fmt.Sprintf("%s/%d", key, idx), text, thought, true)
		}
	}
}
func (c *irCollector) responseFinal(resp map[string]any) {
	if resp["status"] == "failed" || resp["error"] != nil {
		c.failEvent(resp)
		return
	}
	if resp["status"] == "cancelled" {
		c.cancelledResponse()
		return
	}
	if resp["status"] == "incomplete" || c.stopReason == "length" {
		c.stopReason = "length"
		if details, ok := resp["incomplete_details"].(map[string]any); ok && details["reason"] == "content_filter" {
			c.stopReason = "content_filter"
		}
	}
	if u, ok := resp["usage"].(map[string]any); ok {
		c.hasPublicUsage = true
		c.inputIncludesCache = true
		c.usage.InputTokens = jsonInt64(u["input_tokens"])
		c.usage.OutputTokens = jsonInt64(u["output_tokens"])
		in, _ := u["input_tokens_details"].(map[string]any)
		out, _ := u["output_tokens_details"].(map[string]any)
		c.usage.CacheReadTokens = jsonInt64(in["cached_tokens"])
		c.usage.CacheWriteTokens = jsonInt64(in["cache_write_tokens"])
		c.usage.ReasoningTokens = jsonInt64(out["reasoning_tokens"])
	}
	output, _ := resp["output"].([]any)
	for idx, raw := range output {
		item, _ := raw.(map[string]any)
		key := c.incoming.key(map[string]any{"output_index": idx}, item)
		c.responseSnapshot(key, item)
	}
	if v, ok := resp["output_text"].(string); ok && c.textBuf.Len() == 0 {
		c.onText(v)
	}
}

// Chat and Messages have no cancellation terminal. Never report a partial
// answer or tool call as complete when the upstream cancelled the response.
func (c *irCollector) cancelledResponse() {
	c.failEvent(map[string]any{"code": "upstream_cancelled", "message": "Upstream response was cancelled"})
}

func (c *irCollector) feedResponse(typ string, m map[string]any) {
	typ = responseEventKind(typ)
	item, _ := m["item"].(map[string]any)
	resp, _ := m["response"].(map[string]any)
	c.replyID(resp)
	if provider.ResponseTerminal(typ) && m["error"] != nil {
		// Decode the outer error even when a sibling response object exists.
		delete(m, "response")
		c.failEvent(m)
		return
	}
	switch typ {
	case "response.output_text.delta", "response.output_text.done", "response.refusal.delta", "response.refusal.done", "response.reasoning_summary_text.delta", "response.reasoning_summary_text.done", "response.reasoning_text.delta", "response.reasoning_text.done":
		thought := strings.HasPrefix(typ, "response.reasoning")
		index := "content_index"
		if strings.HasPrefix(typ, "response.reasoning_summary") {
			index = "summary_index"
		}
		key := fmt.Sprintf("%s/%d", c.incoming.key(m, nil), jsonInt64(m[index]))
		full := strings.HasSuffix(typ, ".done")
		field := "delta"
		if full {
			field = "text"
			if typ == "response.refusal.done" {
				field = "refusal"
			}
		}
		v, _ := m[field].(string)
		c.responseFragment(key, v, thought, full)
	case "response.output_item.added", "response.output_item.done":
		key := c.incoming.key(m, item)
		if item["type"] == "function_call" || typ == "response.output_item.done" {
			c.responseSnapshot(key, item)
		}
	case "response.function_call_arguments.delta", "response.function_call_arguments.done":
		key := c.incoming.key(m, nil)
		if m["output_index"] == nil && m["item_id"] == nil && m["call_id"] == nil && c.incoming.lastCall != "" {
			key = c.incoming.lastCall
		}
		if typ == "response.function_call_arguments.done" {
			c.responseSnapshot(key, map[string]any{"type": "function_call", "call_id": m["call_id"], "name": m["name"], "arguments": m["arguments"]})
		} else if d, ok := m["delta"].(string); ok && d != "" {
			if c.toolByKey[key] == nil {
				c.onToolCall(key, "", "", "")
			}
			a := &c.toolByKey[key].pending
			if a.closes(d) {
				a.held.WriteString(d)
			} else {
				c.onToolCall(key, "", "", a.held.String()+d)
				a.held.Reset()
			}
		}
	case "response.completed", "response.incomplete", "response.done":
		c.completed = true
		if typ == "response.incomplete" {
			c.stopReason = "length"
		}
		c.responseFinal(resp)
	case "response.failed", "error":
		c.failEvent(m)
	case "response.cancelled":
		c.cancelledResponse()
	}
}

// A final snapshot can extend an already closed JSON object. Keep the
// closing chunk until the done events have arrived. Track nesting per
// call so interleaved parallel arguments still stream in linear time.
type responseArguments struct {
	held                     strings.Builder
	snapshot                 string
	depth                    int
	quoted, escaped, started bool
}

func (a *responseArguments) closes(piece string) bool {
	for i := 0; i < len(piece); i++ {
		ch := piece[i]
		if a.quoted {
			if a.escaped {
				a.escaped = false
			} else if ch == '\\' {
				a.escaped = true
			} else if ch == '"' {
				a.quoted = false
			}
			continue
		}
		switch ch {
		case '"':
			a.quoted = true
		case '{', '[':
			a.depth++
			a.started = true
		case '}', ']':
			a.depth--
		}
	}
	return a.started && !a.quoted && a.depth == 0
}

func fullerArguments(a, b string) string {
	if b == "" {
		return a
	}
	if a == "" {
		return b
	}
	x, y := strings.TrimSpace(a), strings.TrimSpace(b)
	if !json.Valid([]byte(x)) || len(y) > len(x) && json.Valid([]byte(y)) {
		return b
	}
	return a
}

func (c *irCollector) finishArguments(acc *irToolCallAcc) {
	a := &acc.pending
	if a.held.Len() == 0 && a.snapshot == "" {
		return
	}
	prefix := acc.Args.String()
	rest := a.held.String()
	best := fullerArguments(prefix+rest, a.snapshot)
	if tail, ok := strings.CutPrefix(best, prefix); ok {
		rest = tail
	} else if !c.stream || c.from == provider.ProtocolMessages || !acc.emitted {
		// No bytes have reached the client, so replacing the whole value is safe.
		acc.Args.Reset()
		rest = best
	}
	acc.Args.WriteString(rest)
	if acc.emitted && rest != "" {
		c.sendToolDelta(acc, rest)
	}
}
