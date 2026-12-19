package gateway

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/apiary-dev/apiary/internal/provider"
)

// A Responses stream and its terminal JSON object share the same ordered items.
type responseItem struct {
	tool      responseTool
	index     int
	kind, id  string
	call      *irToolCallAcc
	text      strings.Builder
	signature strings.Builder
	encrypted string
	phase     string
	done      bool
}

// A message followed only by reasoning may still be the final answer.
// Keep its done event and any subsequent reasoning events in wire order
// until a tool, another message, or the terminal event settles its phase.
type responsePhases struct {
	message *responseItem
	events  []phaseEvent
}

type phaseEvent struct {
	typ    string
	fields map[string]any
}

func (c *irCollector) releaseMessage(phase string) {
	if c.phases.message == nil {
		return
	}
	c.phases.message.phase = phase
	if len(c.phases.events) > 0 {
		c.phases.events[0].fields["item"] = c.phases.message.object(true)
		for _, ev := range c.phases.events {
			c.writeSSE(ev.typ, ev.fields)
		}
	}
	c.phases = responsePhases{}
}

func (i *responseItem) part() map[string]any {
	if i.kind == "reasoning" {
		return map[string]any{"type": "summary_text", "text": i.text.String()}
	}
	return map[string]any{"type": "output_text", "text": i.text.String(), "annotations": []any{}, "logprobs": []any{}}
}
func (i *responseItem) object(done bool) map[string]any {
	obj := map[string]any{"type": i.kind, "id": i.id, "status": "in_progress"}
	if done {
		obj["status"] = "completed"
	}
	parts := []any{}
	if done && i.call == nil && i.text.Len() != 0 {
		parts = append(parts, i.part())
	}
	switch i.kind {
	case "message":
		obj["role"] = "assistant"
		obj["content"] = parts
		if i.phase != "" {
			obj["phase"] = i.phase
		}
	case "reasoning":
		obj["summary"] = parts
		if done && i.encrypted != "" {
			obj["encrypted_content"] = i.encrypted
		}
	case "function_call", "custom_tool_call", "tool_search_call":
		obj["call_id"] = i.call.ID
		if i.tool.namespace != "" {
			obj["namespace"] = i.tool.namespace
		}
		obj["name"] = i.tool.name
		switch i.kind {
		case "custom_tool_call":
			obj["input"] = ""
			if done {
				obj["input"] = customInput(i.call.Args.String())
			}
		case "tool_search_call":
			delete(obj, "name")
			obj["execution"] = "client"
			args := map[string]any{}
			if done {
				_ = decodeWire([]byte(i.call.Args.String()), &args)
			}
			obj["arguments"] = args
		default:
			obj["arguments"] = ""
			if done {
				obj["arguments"] = i.call.Args.String()
			}
		}
	}
	return obj
}
func (c *irCollector) emitItem(i *responseItem, typ string, fields map[string]any) {
	if !c.stream {
		return
	}
	fields["output_index"] = i.index
	if !strings.HasPrefix(typ, "response.output_item.") {
		fields["item_id"] = i.id
		switch i.kind {
		case "reasoning":
			fields["summary_index"] = 0
		case "message":
			fields["content_index"] = 0
		case "function_call":
			fields["call_id"] = i.call.ID
		}
	}
	if c.phases.message != nil {
		c.phases.events = append(c.phases.events, phaseEvent{typ, fields})
		if len(c.phases.events) >= 512 {
			c.releaseMessage("")
		}
		return
	}
	c.writeSSE(typ, fields)
}
func (c *irCollector) beginItem(kind string, call *irToolCallAcc) *responseItem {
	n := len(c.items)
	if n > 0 {
		last := c.items[n-1]
		if last.kind == kind && call == nil && !last.done {
			return last
		}
		if last.call == nil {
			c.endItem(last)
		}
	}
	if kind != "reasoning" {
		c.releaseMessage("commentary")
	}
	var tool responseTool
	prefix := "msg"
	if kind == "reasoning" {
		prefix = "rs"
	} else if call != nil {
		prefix = "fc"
		tool = c.tools[call.Name]
		if tool.name == "" {
			tool.name = call.Name
		}
		switch tool.kind {
		case "custom":
			kind, prefix = "custom_tool_call", "ctc"
		case "tool_search":
			kind, prefix = "tool_search_call", "tsc"
		}
	}
	i := &responseItem{tool: tool, kind: kind, call: call, index: n, id: fmt.Sprintf("%s_%s_%d", prefix, c.id, n)}
	c.items = append(c.items, i)
	if c.stream {
		c.emitItem(i, "response.output_item.added", map[string]any{"item": i.object(false)})
		if kind == "message" {
			c.emitItem(i, "response.content_part.added", map[string]any{"part": i.part()})
		}
	}
	return i
}
func (c *irCollector) responseText(kind, delta string) {
	c.ensureStarted()
	i := c.beginItem(kind, nil)
	if kind == "reasoning" && i.text.Len() == 0 {
		c.emitItem(i, "response.reasoning_summary_part.added", map[string]any{"part": i.part()})
	}
	i.text.WriteString(delta)
	if kind == "message" {
		c.emitItem(i, "response.output_text.delta", map[string]any{"delta": delta, "logprobs": []any{}})
	} else {
		c.emitItem(i, "response.reasoning_summary_text.delta", map[string]any{"delta": delta})
	}
}
func (c *irCollector) endItem(i *responseItem) {
	if i.done {
		return
	}
	i.done = true
	switch i.kind {
	case "message":
		c.emitItem(i, "response.output_text.done", map[string]any{"text": i.text.String(), "logprobs": []any{}})
		c.emitItem(i, "response.content_part.done", map[string]any{"part": i.part()})
		c.phases.message = i
	case "reasoning":
		if i.text.Len() > 0 {
			c.emitItem(i, "response.reasoning_summary_text.done", map[string]any{"text": i.text.String()})
			c.emitItem(i, "response.reasoning_summary_part.done", map[string]any{"part": i.part()})
		}
		if i.signature.Len() > 0 {
			i.encrypted = carryClaudeBlock(struct {
				Type      string `json:"type"`
				Thinking  string `json:"thinking"`
				Signature string `json:"signature"`
			}{"thinking", i.text.String(), i.signature.String()})
		}
	case "custom_tool_call":
		// JSON escapes can straddle upstream chunks. Only emit decoded input.
		input := customInput(i.call.Args.String())
		if input != "" {
			c.emitItem(i, "response.custom_tool_call_input.delta", map[string]any{"delta": input})
		}
		c.emitItem(i, "response.custom_tool_call_input.done", map[string]any{"input": input})
	case "function_call":
		if i.call.Args.Len() == 0 {
			i.call.Args.WriteString("{}")
			c.emitItem(i, "response.function_call_arguments.delta", map[string]any{"delta": "{}"})
		}
		fields := map[string]any{"arguments": i.call.Args.String(), "name": i.tool.name}
		if i.tool.namespace != "" {
			fields["namespace"] = i.tool.namespace
		}
		c.emitItem(i, "response.function_call_arguments.done", fields)
	}
	c.emitItem(i, "response.output_item.done", map[string]any{"item": i.object(true)})
}
func (c *irCollector) responseObject(status string, output []map[string]any) map[string]any {
	return map[string]any{
		"id": c.id, "object": "response", "created_at": c.created, "model": c.model,
		"status": status, "output": output, "parallel_tool_calls": true, "tool_choice": "auto", "tools": []any{},
	}
}

func (c *irCollector) buildResponsesObject() map[string]any {
	status, details := provider.ResponseStatus(c.stopReason)
	if status == "incomplete" {
		// Drop any open custom_tool_call whose JSON wrapper was truncated before closing (#10476).
		kept := c.items[:0]
		for _, i := range c.items {
			if !i.done && i.kind == "custom_tool_call" && i.call != nil {
				rawArgs := strings.TrimSpace(i.call.Args.String())
				if rawArgs == "" || !json.Valid([]byte(rawArgs)) {
					continue
				}
			}
			kept = append(kept, i)
		}
		c.items = kept
	}
	for _, i := range c.items {
		c.endItem(i)
	}
	if status == "completed" {
		c.releaseMessage("final_answer")
	} else {
		c.releaseMessage("")
	}
	output := make([]map[string]any, 0, len(c.items))
	for _, i := range c.items {
		output = append(output, i.object(true))
	}
	obj := c.responseObject(status, output)
	obj["output_text"], obj["usage"] = c.textBuf.String(), c.openAIUsage(true)
	obj["error"], obj["incomplete_details"] = nil, details
	return obj
}

// OpenAI includes cache hits and writes in its input count. Anthropic
// and Agy's private usage reports give the three counts separately.
func (c *irCollector) openAIUsage(responses bool) map[string]any {
	input := c.usage.InputTokens
	if !c.inputIncludesCache {
		input += c.usage.CacheReadTokens + c.usage.CacheWriteTokens
	}
	in, out := "prompt_tokens", "completion_tokens"
	if responses {
		in, out = "input_tokens", "output_tokens"
	}
	return map[string]any{in: input, out: c.usage.OutputTokens, "total_tokens": input + c.usage.OutputTokens, in + "_details": map[string]any{"cached_tokens": c.usage.CacheReadTokens, "cache_write_tokens": c.usage.CacheWriteTokens}, out + "_details": map[string]any{"reasoning_tokens": c.usage.ReasoningTokens}}
}
func (c *irCollector) newInputTokens() int64 {
	if c.inputIncludesCache {
		return max(0, c.usage.InputTokens-c.usage.CacheReadTokens-c.usage.CacheWriteTokens)
	}
	return c.usage.InputTokens
}
