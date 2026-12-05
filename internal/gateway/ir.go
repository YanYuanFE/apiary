package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/apiary-dev/apiary/internal/provider"
)

// IRPartKind identifies one content block inside a canonical turn.
type IRPartKind string

const (
	IRPartText       IRPartKind = "text"
	IRPartThinking   IRPartKind = "thinking"
	IRPartImage      IRPartKind = "image"
	IRPartToolCall   IRPartKind = "tool_call"
	IRPartToolResult IRPartKind = "tool_result"
)

// IRPart is a single protocol-neutral content block.
type IRPart struct {
	Kind      IRPartKind
	Text      string
	MediaType string
	Data      string // base64 payload (without data: prefix)
	URL       string // data: or https:// URL
	ID        string // tool_call id
	Name      string // tool_call name
	Args      string // tool_call JSON object string
	CallID    string // tool_result call_id
	IsError   bool
}

// IRMessage is a single conversation turn in canonical form.
type IRMessage struct {
	Role  string // "user" | "assistant" | "tool"
	Parts []IRPart
}

// IRTool is a function tool declaration in canonical form.
type IRTool struct {
	Name        string
	Description string
	Parameters  json.RawMessage
}

// IRToolChoice is the normalized tool selection directive.
type IRToolChoice struct {
	Mode string // "" | "auto" | "none" | "required" | "tool"
	Name string
}

// IRFormat captures structured output constraints (json_object or json_schema)
// translated across Chat response_format, Responses text.format, and Anthropic output_config.format.
type IRFormat struct {
	Type        string // "json_object" | "json_schema"
	Name        string
	Description string
	Schema      json.RawMessage
	Strict      *bool
}

// IRRequest is the canonical representation shared across /v1/messages,
// /v1/chat/completions, and /v1/responses (modeled after Magpie's gateway/ir.go).
type IRRequest struct {
	Model           string
	System          string
	Messages        []IRMessage
	Tools           []IRTool
	ToolChoice      IRToolChoice
	Format          *IRFormat
	Stream          bool
	MaxTokens       int
	Temperature     *float64
	TopP            *float64
	ReasoningEffort string // "low" | "medium" | "high" | "xhigh" | "max"
	PromptCacheKey  string
}

// IRUsage holds token counters reported by any upstream protocol.
type IRUsage struct {
	InputTokens      int64
	OutputTokens     int64
	CacheReadTokens  int64
	CacheWriteTokens int64
	ReasoningTokens  int64
}

// ParseIRRequest parses a JSON request body from proto into a canonical IRRequest.
func ParseIRRequest(proto provider.Protocol, body []byte) (*IRRequest, error) {
	switch proto {
	case provider.ProtocolMessages:
		return parseMessagesRequest(body)
	case provider.ProtocolChat:
		return parseChatRequest(body)
	case provider.ProtocolResponses:
		return parseResponsesRequest(body)
	default:
		return nil, fmt.Errorf("unsupported source protocol: %s", proto)
	}
}

// EncodeIRRequest serializes a canonical IRRequest into the target wire protocol.
func EncodeIRRequest(proto provider.Protocol, req *IRRequest) ([]byte, error) {
	switch proto {
	case provider.ProtocolMessages:
		return encodeMessagesRequest(req)
	case provider.ProtocolChat:
		return encodeChatRequest(req)
	case provider.ProtocolResponses:
		return encodeResponsesRequest(req)
	default:
		return nil, fmt.Errorf("unsupported target protocol: %s", proto)
	}
}

// --- Anthropic /v1/messages ---

func parseMessagesRequest(body []byte) (*IRRequest, error) {
	var raw struct {
		Model       string          `json:"model"`
		System      any             `json:"system"`
		Messages    []struct {
			Role    string `json:"role"`
			Content any    `json:"content"`
		} `json:"messages"`
		Tools []struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			InputSchema json.RawMessage `json:"input_schema"`
		} `json:"tools"`
		ToolChoice  any      `json:"tool_choice"`
		Stream      bool     `json:"stream"`
		MaxTokens   int      `json:"max_tokens"`
		Temperature *float64 `json:"temperature"`
		TopP        *float64 `json:"top_p"`
		Thinking    *struct {
			Type         string `json:"type"`
			BudgetTokens int    `json:"budget_tokens"`
		} `json:"thinking"`
		OutputConfig *struct {
			Effort string          `json:"effort"`
			Format json.RawMessage `json:"format"`
		} `json:"output_config"`
		Metadata *struct {
			UserID string `json:"user_id"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("parse messages request: %w", err)
	}

	req := &IRRequest{
		Model:       strings.TrimSpace(raw.Model),
		System:      extractTextFromAny(raw.System),
		Stream:      raw.Stream,
		MaxTokens:   raw.MaxTokens,
		Temperature: raw.Temperature,
		TopP:        raw.TopP,
	}
	if raw.Metadata != nil {
		req.PromptCacheKey = strings.TrimSpace(raw.Metadata.UserID)
	}
	if raw.OutputConfig != nil {
		if strings.TrimSpace(raw.OutputConfig.Effort) != "" {
			req.ReasoningEffort = strings.ToLower(strings.TrimSpace(raw.OutputConfig.Effort))
		}
		if len(bytes.TrimSpace(raw.OutputConfig.Format)) > 0 {
			req.Format = parseOpenAIFormat(raw.OutputConfig.Format)
		}
	} else if raw.Thinking != nil && raw.Thinking.Type == "enabled" {
		switch {
		case raw.Thinking.BudgetTokens >= 16000:
			req.ReasoningEffort = "high"
		case raw.Thinking.BudgetTokens >= 4000:
			req.ReasoningEffort = "medium"
		default:
			req.ReasoningEffort = "low"
		}
	}

	for _, t := range raw.Tools {
		if strings.TrimSpace(t.Name) == "" {
			continue
		}
		schema := t.InputSchema
		if len(bytes.TrimSpace(schema)) == 0 {
			schema = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		req.Tools = append(req.Tools, IRTool{
			Name:        strings.TrimSpace(t.Name),
			Description: t.Description,
			Parameters:  schema,
		})
	}
	req.ToolChoice = parseAnthropicToolChoice(raw.ToolChoice)

	for _, m := range raw.Messages {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		if role == "" {
			role = "user"
		}
		parts := parseAnthropicContent(m.Content)
		if len(parts) > 0 {
			req.Messages = append(req.Messages, IRMessage{Role: role, Parts: parts})
		}
	}
	return req, nil
}

func parseAnthropicToolChoice(v any) IRToolChoice {
	tm, ok := v.(map[string]any)
	if !ok {
		return IRToolChoice{}
	}
	typ, _ := tm["type"].(string)
	switch typ {
	case "none":
		return IRToolChoice{Mode: "none"}
	case "any":
		return IRToolChoice{Mode: "required"}
	case "auto":
		return IRToolChoice{Mode: "auto"}
	case "tool":
		name, _ := tm["name"].(string)
		return IRToolChoice{Mode: "tool", Name: strings.TrimSpace(name)}
	default:
		return IRToolChoice{}
	}
}

func parseAnthropicContent(v any) []IRPart {
	switch c := v.(type) {
	case string:
		if c == "" {
			return nil
		}
		return []IRPart{{Kind: IRPartText, Text: c}}
	case []any:
		var out []IRPart
		for _, item := range c {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			typ, _ := m["type"].(string)
			switch typ {
			case "text":
				if txt, _ := m["text"].(string); txt != "" {
					out = append(out, IRPart{Kind: IRPartText, Text: txt})
				}
			case "thinking":
				if txt, _ := m["thinking"].(string); txt != "" {
					out = append(out, IRPart{Kind: IRPartThinking, Text: txt})
				}
			case "image":
				if src, ok := m["source"].(map[string]any); ok {
					mt, _ := src["media_type"].(string)
					data, _ := src["data"].(string)
					u, _ := src["url"].(string)
					if data != "" || u != "" {
						out = append(out, IRPart{Kind: IRPartImage, MediaType: mt, Data: data, URL: u})
					}
				}
			case "tool_use":
				id, _ := m["id"].(string)
				name, _ := m["name"].(string)
				argsBytes, _ := json.Marshal(m["input"])
				if len(argsBytes) == 0 || string(argsBytes) == "null" {
					argsBytes = []byte("{}")
				}
				out = append(out, IRPart{Kind: IRPartToolCall, ID: id, Name: name, Args: string(argsBytes)})
			case "tool_result":
				cid, _ := m["tool_use_id"].(string)
				isErr, _ := m["is_error"].(bool)
				out = append(out, IRPart{
					Kind:    IRPartToolResult,
					CallID:  cid,
					Text:    extractTextFromAny(m["content"]),
					IsError: isErr,
				})
			}
		}
		return out
	}
	return nil
}

func encodeMessagesRequest(req *IRRequest) ([]byte, error) {
	maxTok := req.MaxTokens
	if maxTok <= 0 {
		maxTok = 8192
	}
	payload := map[string]any{
		"model":      req.Model,
		"max_tokens": maxTok,
		"stream":     req.Stream,
	}
	if req.System != "" {
		payload["system"] = req.System
	}
	if req.Temperature != nil {
		payload["temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		payload["top_p"] = *req.TopP
	}
	if req.ReasoningEffort != "" || (req.Format != nil && req.Format.Type == "json_schema") {
		oc := map[string]any{}
		if req.ReasoningEffort != "" {
			oc["effort"] = req.ReasoningEffort
		}
		if req.Format != nil && req.Format.Type == "json_schema" {
			oc["format"] = map[string]any{"type": "json_schema", "schema": req.Format.Schema}
		}
		payload["output_config"] = oc
	}

	var msgs []map[string]any
	for _, m := range req.Messages {
		role := m.Role
		if role == "tool" {
			role = "user"
		}
		var blocks []map[string]any
		for _, p := range m.Parts {
			switch p.Kind {
			case IRPartText:
				blocks = append(blocks, map[string]any{"type": "text", "text": p.Text})
			case IRPartThinking:
				blocks = append(blocks, map[string]any{"type": "thinking", "thinking": p.Text})
			case IRPartImage:
				if p.Data != "" {
					mt := p.MediaType
					if mt == "" {
						mt = "image/png"
					}
					blocks = append(blocks, map[string]any{
						"type": "image",
						"source": map[string]any{
							"type":       "base64",
							"media_type": mt,
							"data":       p.Data,
						},
					})
				} else if p.URL != "" {
					blocks = append(blocks, map[string]any{
						"type":   "image",
						"source": map[string]any{"type": "url", "url": p.URL},
					})
				}
			case IRPartToolCall:
				var inp any
				if json.Unmarshal([]byte(p.Args), &inp) != nil || inp == nil {
					inp = map[string]any{}
				}
				blocks = append(blocks, map[string]any{
					"type":  "tool_use",
					"id":    p.ID,
					"name":  p.Name,
					"input": inp,
				})
			case IRPartToolResult:
				blocks = append(blocks, map[string]any{
					"type":        "tool_result",
					"tool_use_id": p.CallID,
					"content":     p.Text,
					"is_error":    p.IsError,
				})
			}
		}
		if len(blocks) == 0 {
			continue
		}
		// Merge consecutive messages with the same role (Anthropic requires alternating user/assistant).
		if len(msgs) > 0 && msgs[len(msgs)-1]["role"] == role {
			prev := msgs[len(msgs)-1]["content"].([]map[string]any)
			msgs[len(msgs)-1]["content"] = append(prev, blocks...)
			continue
		}
		msgs = append(msgs, map[string]any{"role": role, "content": blocks})
	}
	payload["messages"] = msgs

	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			var schema any
			if json.Unmarshal(t.Parameters, &schema) != nil || schema == nil {
				schema = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			tools = append(tools, map[string]any{
				"name":         t.Name,
				"description":  t.Description,
				"input_schema": schema,
			})
		}
		payload["tools"] = tools
		switch req.ToolChoice.Mode {
		case "none":
			payload["tool_choice"] = map[string]any{"type": "none"}
		case "required":
			payload["tool_choice"] = map[string]any{"type": "any"}
		case "auto":
			payload["tool_choice"] = map[string]any{"type": "auto"}
		case "tool":
			payload["tool_choice"] = map[string]any{"type": "tool", "name": req.ToolChoice.Name}
		}
	}
	return json.Marshal(payload)
}

// --- OpenAI /v1/chat/completions ---

func parseChatRequest(body []byte) (*IRRequest, error) {
	var raw struct {
		Model    string `json:"model"`
		Messages []struct {
			Role             string `json:"role"`
			Content          any    `json:"content"`
			ReasoningContent string `json:"reasoning_content"`
			ToolCallID       string `json:"tool_call_id"`
			ToolCalls        []struct {
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"messages"`
		Tools []struct {
			Type     string `json:"type"`
			Function *struct {
				Name        string          `json:"name"`
				Description string          `json:"description"`
				Parameters  json.RawMessage `json:"parameters"`
			} `json:"function"`
		} `json:"tools"`
		ToolChoice          any             `json:"tool_choice"`
		ResponseFormat      json.RawMessage `json:"response_format"`
		Stream              bool            `json:"stream"`
		MaxTokens           int      `json:"max_tokens"`
		MaxCompletionTokens int      `json:"max_completion_tokens"`
		Temperature         *float64 `json:"temperature"`
		TopP                *float64 `json:"top_p"`
		ReasoningEffort     string   `json:"reasoning_effort"`
		PromptCacheKey      string   `json:"prompt_cache_key"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("parse chat request: %w", err)
	}

	maxTok := raw.MaxCompletionTokens
	if maxTok <= 0 {
		maxTok = raw.MaxTokens
	}
	req := &IRRequest{
		Model:           strings.TrimSpace(raw.Model),
		Stream:          raw.Stream,
		MaxTokens:       maxTok,
		Temperature:     raw.Temperature,
		TopP:            raw.TopP,
		ReasoningEffort: strings.ToLower(strings.TrimSpace(raw.ReasoningEffort)),
		PromptCacheKey:  strings.TrimSpace(raw.PromptCacheKey),
	}

	var sysParts []string
	for _, m := range raw.Messages {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		switch role {
		case "system", "developer":
			if txt := extractTextFromAny(m.Content); txt != "" {
				sysParts = append(sysParts, txt)
			}
		case "tool":
			req.Messages = append(req.Messages, IRMessage{
				Role: "tool",
				Parts: []IRPart{{
					Kind:   IRPartToolResult,
					CallID: strings.TrimSpace(m.ToolCallID),
					Text:   extractTextFromAny(m.Content),
				}},
			})
		default:
			var parts []IRPart
			if m.ReasoningContent != "" {
				parts = append(parts, IRPart{Kind: IRPartThinking, Text: m.ReasoningContent})
			}
			parts = append(parts, parseChatContent(m.Content)...)
			for _, tc := range m.ToolCalls {
				if strings.TrimSpace(tc.Function.Name) == "" {
					continue
				}
				args := strings.TrimSpace(tc.Function.Arguments)
				if args == "" {
					args = "{}"
				}
				parts = append(parts, IRPart{
					Kind: IRPartToolCall,
					ID:   tc.ID,
					Name: tc.Function.Name,
					Args: args,
				})
			}
			if len(parts) > 0 {
				if role == "" {
					role = "user"
				}
				req.Messages = append(req.Messages, IRMessage{Role: role, Parts: parts})
			}
		}
	}
	req.System = strings.Join(sysParts, "\n\n")

	for _, t := range raw.Tools {
		if t.Function == nil || strings.TrimSpace(t.Function.Name) == "" {
			continue
		}
		schema := t.Function.Parameters
		if len(bytes.TrimSpace(schema)) == 0 {
			schema = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		req.Tools = append(req.Tools, IRTool{
			Name:        strings.TrimSpace(t.Function.Name),
			Description: t.Function.Description,
			Parameters:  schema,
		})
	}
	req.ToolChoice = parseOpenAIToolChoice(raw.ToolChoice)
	if len(bytes.TrimSpace(raw.ResponseFormat)) > 0 {
		req.Format = parseOpenAIFormat(raw.ResponseFormat)
	}
	return req, nil
}

func parseChatContent(v any) []IRPart {
	switch c := v.(type) {
	case string:
		if c == "" {
			return nil
		}
		return []IRPart{{Kind: IRPartText, Text: c}}
	case []any:
		var out []IRPart
		for _, item := range c {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			typ, _ := m["type"].(string)
			switch typ {
			case "text":
				if txt, _ := m["text"].(string); txt != "" {
					out = append(out, IRPart{Kind: IRPartText, Text: txt})
				}
			case "image_url":
				if iu, ok := m["image_url"].(map[string]any); ok {
					if u, _ := iu["url"].(string); u != "" {
						out = append(out, imagePartFromURL(u))
					}
				}
			}
		}
		return out
	}
	return nil
}

func parseOpenAIToolChoice(v any) IRToolChoice {
	switch tc := v.(type) {
	case string:
		switch tc {
		case "none", "auto", "required":
			return IRToolChoice{Mode: tc}
		}
	case map[string]any:
		if fn, ok := tc["function"].(map[string]any); ok {
			if name, _ := fn["name"].(string); strings.TrimSpace(name) != "" {
				return IRToolChoice{Mode: "tool", Name: strings.TrimSpace(name)}
			}
		}
		if name, _ := tc["name"].(string); strings.TrimSpace(name) != "" {
			return IRToolChoice{Mode: "tool", Name: strings.TrimSpace(name)}
		}
	}
	return IRToolChoice{}
}

func encodeChatRequest(req *IRRequest) ([]byte, error) {
	payload := map[string]any{
		"model":  req.Model,
		"stream": req.Stream,
	}
	if req.MaxTokens > 0 {
		payload["max_tokens"] = req.MaxTokens
	}
	if req.Temperature != nil {
		payload["temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		payload["top_p"] = *req.TopP
	}
	if req.ReasoningEffort != "" {
		payload["reasoning_effort"] = req.ReasoningEffort
	}
	if req.PromptCacheKey != "" {
		payload["prompt_cache_key"] = req.PromptCacheKey
	}
	if req.Format != nil {
		payload["response_format"] = encodeChatFormat(req.Format)
	}

	var msgs []map[string]any
	if req.System != "" {
		msgs = append(msgs, map[string]any{"role": "system", "content": req.System})
	}
	for _, m := range req.Messages {
		var textParts []string
		var multiParts []map[string]any
		var toolCalls []map[string]any
		var toolResults []IRPart
		var reasoningParts []string
		hasMedia := false

		for _, p := range m.Parts {
			switch p.Kind {
			case IRPartText:
				textParts = append(textParts, p.Text)
				multiParts = append(multiParts, map[string]any{"type": "text", "text": p.Text})
			case IRPartThinking:
				reasoningParts = append(reasoningParts, p.Text)
			case IRPartImage:
				hasMedia = true
				u := p.URL
				if u == "" && p.Data != "" {
					mt := p.MediaType
					if mt == "" {
						mt = "image/png"
					}
					u = "data:" + mt + ";base64," + p.Data
				}
				if u != "" {
					multiParts = append(multiParts, map[string]any{
						"type":      "image_url",
						"image_url": map[string]any{"url": u},
					})
				}
			case IRPartToolCall:
				toolCalls = append(toolCalls, map[string]any{
					"id":   p.ID,
					"type": "function",
					"function": map[string]any{
						"name":      p.Name,
						"arguments": p.Args,
					},
				})
			case IRPartToolResult:
				toolResults = append(toolResults, p)
			}
		}

		for _, tr := range toolResults {
			msgs = append(msgs, map[string]any{
				"role":         "tool",
				"tool_call_id": tr.CallID,
				"content":      tr.Text,
			})
		}

		if len(textParts) > 0 || hasMedia || len(toolCalls) > 0 || len(reasoningParts) > 0 {
			role := m.Role
			if role == "tool" {
				role = "user"
			}
			msg := map[string]any{"role": role}
			if hasMedia {
				msg["content"] = multiParts
			} else if len(textParts) > 0 {
				msg["content"] = strings.Join(textParts, "\n")
			} else {
				msg["content"] = ""
			}
			if len(reasoningParts) > 0 {
				msg["reasoning_content"] = strings.Join(reasoningParts, "\n")
			}
			if len(toolCalls) > 0 {
				msg["tool_calls"] = toolCalls
			}
			msgs = append(msgs, msg)
		}
	}
	payload["messages"] = msgs

	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			var params any
			if json.Unmarshal(t.Parameters, &params) != nil || params == nil {
				params = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			tools = append(tools, map[string]any{
				"type": "function",
				"function": map[string]any{
					"name":        t.Name,
					"description": t.Description,
					"parameters":  params,
				},
			})
		}
		payload["tools"] = tools
		switch req.ToolChoice.Mode {
		case "none", "auto", "required":
			payload["tool_choice"] = req.ToolChoice.Mode
		case "tool":
			payload["tool_choice"] = map[string]any{
				"type":     "function",
				"function": map[string]any{"name": req.ToolChoice.Name},
			}
		}
	}
	return json.Marshal(payload)
}

// --- OpenAI /v1/responses ---

func parseResponsesRequest(body []byte) (*IRRequest, error) {
	var raw struct {
		Model           string   `json:"model"`
		Instructions    string   `json:"instructions"`
		Input           any      `json:"input"`
		Tools           []any    `json:"tools"`
		ToolChoice      any `json:"tool_choice"`
		Text            *struct {
			Format json.RawMessage `json:"format"`
		} `json:"text"`
		Stream          bool `json:"stream"`
		MaxOutputTokens int      `json:"max_output_tokens"`
		Temperature     *float64 `json:"temperature"`
		TopP            *float64 `json:"top_p"`
		Reasoning       *struct {
			Effort string `json:"effort"`
		} `json:"reasoning"`
		PromptCacheKey string `json:"prompt_cache_key"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("parse responses request: %w", err)
	}

	req := &IRRequest{
		Model:          strings.TrimSpace(raw.Model),
		System:         strings.TrimSpace(raw.Instructions),
		Stream:         raw.Stream,
		MaxTokens:      raw.MaxOutputTokens,
		Temperature:    raw.Temperature,
		TopP:           raw.TopP,
		PromptCacheKey: strings.TrimSpace(raw.PromptCacheKey),
	}
	if raw.Reasoning != nil {
		req.ReasoningEffort = strings.ToLower(strings.TrimSpace(raw.Reasoning.Effort))
	}
	if raw.Text != nil && len(bytes.TrimSpace(raw.Text.Format)) > 0 {
		req.Format = parseOpenAIFormat(raw.Text.Format)
	}

	switch inp := raw.Input.(type) {
	case string:
		if inp != "" {
			req.Messages = append(req.Messages, IRMessage{
				Role:  "user",
				Parts: []IRPart{{Kind: IRPartText, Text: inp}},
			})
		}
	case []any:
		var sysExtra []string
		for _, item := range inp {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			typ, _ := m["type"].(string)
			switch typ {
			case "function_call":
				cid, _ := m["call_id"].(string)
				if cid == "" {
					cid, _ = m["id"].(string)
				}
				name, _ := m["name"].(string)
				args, _ := m["arguments"].(string)
				if args == "" {
					args = "{}"
				}
				req.Messages = append(req.Messages, IRMessage{
					Role:  "assistant",
					Parts: []IRPart{{Kind: IRPartToolCall, ID: cid, Name: name, Args: args}},
				})
			case "function_call_output":
				cid, _ := m["call_id"].(string)
				req.Messages = append(req.Messages, IRMessage{
					Role:  "tool",
					Parts: []IRPart{{Kind: IRPartToolResult, CallID: cid, Text: extractTextFromAny(m["output"])}},
				})
			case "reasoning":
				if summary, ok := m["summary"].([]any); ok {
					var parts []string
					for _, s := range summary {
						if sm, ok := s.(map[string]any); ok {
							if txt, _ := sm["text"].(string); txt != "" {
								parts = append(parts, txt)
							}
						}
					}
					if len(parts) > 0 {
						req.Messages = append(req.Messages, IRMessage{
							Role:  "assistant",
							Parts: []IRPart{{Kind: IRPartThinking, Text: strings.Join(parts, "\n")}},
						})
					}
				}
			default:
				role, _ := m["role"].(string)
				role = strings.ToLower(strings.TrimSpace(role))
				if role == "system" || role == "developer" {
					if txt := extractTextFromAny(m["content"]); txt != "" {
						sysExtra = append(sysExtra, txt)
					}
					continue
				}
				if role == "" {
					role = "user"
				}
				parts := parseResponsesContent(m["content"])
				if len(parts) > 0 {
					req.Messages = append(req.Messages, IRMessage{Role: role, Parts: parts})
				}
			}
		}
		if len(sysExtra) > 0 {
			if req.System != "" {
				req.System += "\n\n" + strings.Join(sysExtra, "\n\n")
			} else {
				req.System = strings.Join(sysExtra, "\n\n")
			}
		}
	}

	for _, rawTool := range raw.Tools {
		tm, ok := rawTool.(map[string]any)
		if !ok {
			continue
		}
		if typ, _ := tm["type"].(string); typ != "function" {
			continue
		}
		name, _ := tm["name"].(string)
		desc, _ := tm["description"].(string)
		paramsRaw, _ := json.Marshal(tm["parameters"])
		if fn, ok := tm["function"].(map[string]any); ok && name == "" {
			name, _ = fn["name"].(string)
			desc, _ = fn["description"].(string)
			paramsRaw, _ = json.Marshal(fn["parameters"])
		}
		if strings.TrimSpace(name) == "" {
			continue
		}
		if len(bytes.TrimSpace(paramsRaw)) == 0 || string(paramsRaw) == "null" {
			paramsRaw = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		req.Tools = append(req.Tools, IRTool{
			Name:        strings.TrimSpace(name),
			Description: desc,
			Parameters:  paramsRaw,
		})
	}
	req.ToolChoice = parseOpenAIToolChoice(raw.ToolChoice)
	return req, nil
}

func parseResponsesContent(v any) []IRPart {
	switch c := v.(type) {
	case string:
		if c == "" {
			return nil
		}
		return []IRPart{{Kind: IRPartText, Text: c}}
	case []any:
		var out []IRPart
		for _, item := range c {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			typ, _ := m["type"].(string)
			switch typ {
			case "input_text", "output_text", "text":
				if txt, _ := m["text"].(string); txt != "" {
					out = append(out, IRPart{Kind: IRPartText, Text: txt})
				}
			case "input_image":
				if u, _ := m["image_url"].(string); u != "" {
					out = append(out, imagePartFromURL(u))
				}
			}
		}
		return out
	}
	return nil
}

func encodeResponsesRequest(req *IRRequest) ([]byte, error) {
	payload := map[string]any{
		"model":  req.Model,
		"stream": req.Stream,
		"store":  false,
	}
	if req.System != "" {
		payload["instructions"] = req.System
	}
	if req.MaxTokens > 0 {
		payload["max_output_tokens"] = req.MaxTokens
	}
	if req.Temperature != nil {
		payload["temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		payload["top_p"] = *req.TopP
	}
	if req.ReasoningEffort != "" {
		payload["reasoning"] = map[string]any{"effort": req.ReasoningEffort, "summary": "auto"}
	}
	if req.PromptCacheKey != "" {
		payload["prompt_cache_key"] = req.PromptCacheKey
	}
	if req.Format != nil {
		payload["text"] = map[string]any{"format": encodeResponsesFormat(req.Format)}
	}

	input := make([]any, 0, len(req.Messages))
	for _, m := range req.Messages {
		var content []map[string]any
		textType := "input_text"
		if m.Role == "assistant" {
			textType = "output_text"
		}
		flushContent := func() {
			if len(content) == 0 {
				return
			}
			role := m.Role
			if role == "tool" {
				role = "user"
			}
			input = append(input, map[string]any{
				"type":    "message",
				"role":    role,
				"content": content,
			})
			content = nil
		}

		for _, p := range m.Parts {
			switch p.Kind {
			case IRPartText:
				content = append(content, map[string]any{"type": textType, "text": p.Text})
			case IRPartImage:
				u := p.URL
				if u == "" && p.Data != "" {
					mt := p.MediaType
					if mt == "" {
						mt = "image/png"
					}
					u = "data:" + mt + ";base64," + p.Data
				}
				if u != "" {
					content = append(content, map[string]any{"type": "input_image", "image_url": u})
				}
			case IRPartToolCall:
				flushContent()
				input = append(input, map[string]any{
					"type":      "function_call",
					"call_id":   p.ID,
					"name":      p.Name,
					"arguments": p.Args,
				})
			case IRPartToolResult:
				flushContent()
				input = append(input, map[string]any{
					"type":    "function_call_output",
					"call_id": p.CallID,
					"output":  p.Text,
				})
			}
		}
		flushContent()
	}
	payload["input"] = input

	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			var params any
			if json.Unmarshal(t.Parameters, &params) != nil || params == nil {
				params = map[string]any{"type": "object", "properties": map[string]any{}}
			}
			tools = append(tools, map[string]any{
				"type":        "function",
				"name":        t.Name,
				"description": t.Description,
				"parameters":  params,
			})
		}
		payload["tools"] = tools
		switch req.ToolChoice.Mode {
		case "none", "auto", "required":
			payload["tool_choice"] = req.ToolChoice.Mode
		case "tool":
			payload["tool_choice"] = map[string]any{"type": "function", "name": req.ToolChoice.Name}
		}
	}
	return json.Marshal(payload)
}

func extractTextFromAny(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, item := range c {
			if m, ok := item.(map[string]any); ok {
				if txt, _ := m["text"].(string); txt != "" {
					parts = append(parts, txt)
				}
			} else if s, ok := item.(string); ok && s != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

func imagePartFromURL(u string) IRPart {
	if strings.HasPrefix(u, "data:") {
		if semi := strings.IndexByte(u, ';'); semi > 5 {
			mt := u[5:semi]
			if comma := strings.IndexByte(u[semi:], ','); comma >= 0 {
				return IRPart{Kind: IRPartImage, MediaType: mt, Data: u[semi+comma+1:], URL: u}
			}
		}
	}
	return IRPart{Kind: IRPartImage, URL: u}
}

func parseOpenAIFormat(raw json.RawMessage) *IRFormat {
	var f struct {
		Type        string          `json:"type"`
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Schema      json.RawMessage `json:"schema"`
		Strict      *bool           `json:"strict"`
		JSONSchema  *struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			Schema      json.RawMessage `json:"schema"`
			Strict      *bool           `json:"strict"`
		} `json:"json_schema"`
	}
	if json.Unmarshal(raw, &f) != nil {
		return nil
	}
	switch f.Type {
	case "json_object":
		return &IRFormat{Type: "json_object"}
	case "json_schema":
		if f.JSONSchema != nil {
			f.Name, f.Description, f.Schema, f.Strict = f.JSONSchema.Name, f.JSONSchema.Description, f.JSONSchema.Schema, f.JSONSchema.Strict
		}
		if len(bytes.TrimSpace(f.Schema)) == 0 {
			return &IRFormat{Type: "json_object"}
		}
		if f.Name == "" {
			f.Name = "response"
		}
		return &IRFormat{
			Type:        "json_schema",
			Name:        f.Name,
			Description: f.Description,
			Schema:      f.Schema,
			Strict:      f.Strict,
		}
	default:
		return nil
	}
}

func encodeChatFormat(f *IRFormat) map[string]any {
	if f.Type != "json_schema" {
		return map[string]any{"type": "json_object"}
	}
	js := map[string]any{"name": f.Name, "schema": f.Schema}
	if f.Description != "" {
		js["description"] = f.Description
	}
	if f.Strict != nil {
		js["strict"] = *f.Strict
	}
	return map[string]any{"type": "json_schema", "json_schema": js}
}

func encodeResponsesFormat(f *IRFormat) map[string]any {
	if f.Type != "json_schema" {
		return map[string]any{"type": "json_object"}
	}
	out := map[string]any{"type": "json_schema", "name": f.Name, "schema": f.Schema}
	if f.Description != "" {
		out["description"] = f.Description
	}
	if f.Strict != nil {
		out["strict"] = *f.Strict
	}
	return out
}
