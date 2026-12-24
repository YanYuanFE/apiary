package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/apiary-dev/apiary/internal/provider"
)

// Keep integer tool arguments intact even above JavaScript's safe integer range.
func decodeWire(data []byte, dst any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	if err := d.Decode(dst); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("trailing data after JSON value")
	}
	return nil
}

// IRPartKind identifies one content block inside a canonical turn.
type IRPartKind string

const (
	IRPartText       IRPartKind = "text"
	IRPartThinking   IRPartKind = "thinking"
	IRPartFile       IRPartKind = "file"
	IRPartImage      IRPartKind = "image"
	IRPartToolCall   IRPartKind = "tool_call"
	IRPartToolResult IRPartKind = "tool_result"
)

// IRPart is a single protocol-neutral content block.
type IRPart struct {
	claudeBlock map[string]any // signed or redacted reasoning from a Responses history
	Kind        IRPartKind
	Text        string
	Filename    string
	FileID      string
	MediaType   string
	Data        string // base64 payload (without data: prefix)
	URL         string // data: or https:// URL
	ID          string // tool_call id
	Name        string // tool_call name
	Args        string // tool_call JSON object string
	CallID      string // tool_result call_id
	IsError     bool
	Images      []IRPart // images returned by a tool
}

// IRMessage is a single conversation turn in canonical form.
type IRMessage struct {
	sealed []json.RawMessage // Responses reasoning preceding this assistant turn
	Role   string            // user, assistant, tool, or an in-turn system/developer instruction
	Parts  []IRPart
}

// IRTool is a function tool declaration in canonical form.
type IRTool struct {
	Name        string
	Description string
	Parameters  json.RawMessage
	Strict      *bool
}

func (t IRTool) declaration(proto provider.Protocol) map[string]any {
	schema := bytes.TrimSpace(t.Parameters)
	if len(schema) == 0 || bytes.Equal(schema, []byte("null")) {
		schema = []byte(`{"type":"object","properties":{}}`)
	}
	d := map[string]any{"name": t.Name, "description": t.Description}
	if t.Strict != nil {
		d["strict"] = *t.Strict
	} else if proto == provider.ProtocolResponses {
		// Without an explicit opt-out the Codex backend compiles even
		// non-strict tools against its restricted JSON Schema dialect.
		d["strict"] = false
	}
	if proto == provider.ProtocolMessages {
		d["input_schema"] = json.RawMessage(schema)
		return d
	}
	d["parameters"] = json.RawMessage(schema)
	if proto == provider.ProtocolChat {
		return map[string]any{"type": "function", "function": d}
	}
	d["type"] = "function"
	return d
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
	codexInstructions bool // Codex accepts instruction items in place
	agyTools          bool
	messagesThinking  bool // enabled or adaptive, even if the client supplied no effort
	includeSealed     bool
	responseTools     responseTools
	liveTools         bool
	WebSearch         bool
	WebAccess         *bool
	Model             string
	System            string
	Messages          []IRMessage
	Tools             []IRTool
	ToolChoice        IRToolChoice
	ParallelToolCalls *bool
	Format            *IRFormat
	Stream            bool
	MaxTokens         int
	Temperature       *float64
	TopP              *float64
	ReasoningEffort   string // "low" | "medium" | "high" | "xhigh" | "max" | "persistent" | "minimal"
	ThinkOff          bool   // explicit reasoning_effort="none" / reasoning.effort="none"
	PromptCacheKey    string
}

// Only the Codex Responses wire calls Persistent "disabled". Other
// protocols use their strongest level when translating such a turn.
// ThinkOff maps to "none" on OpenAI wire protocols and omits thinking effort on Messages.
func (req *IRRequest) effortFor(proto provider.Protocol) string {
	if req.ThinkOff {
		if proto == provider.ProtocolMessages {
			return ""
		}
		return "none"
	}
	if req.ReasoningEffort == "minimal" {
		if proto == provider.ProtocolMessages {
			return "low"
		}
		return "minimal"
	}
	if req.ReasoningEffort != "persistent" && req.ReasoningEffort != "disabled" {
		return req.ReasoningEffort
	}
	if prov, _ := provider.InferProvider(req.Model); proto == provider.ProtocolResponses && prov == provider.ProviderCodex {
		return "disabled"
	}
	return "max"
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
	if proto != provider.ProtocolResponses || !req.codexInstructions {
		req = req.withTurnReminders(proto == provider.ProtocolMessages)
	}
	if req.ToolChoice.Mode == "required" && len(req.Tools) == 0 && !req.WebSearch {
		return nil, fmt.Errorf("tool_choice requires a callable tool")
	}
	if req.ToolChoice.Mode == "tool" && !(req.WebSearch && req.ToolChoice.Name == "web_search") && !slices.ContainsFunc(req.Tools, func(t IRTool) bool { return t.Name == req.ToolChoice.Name }) {
		return nil, fmt.Errorf("tool_choice must name a declared callable tool")
	}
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
		Model    string `json:"model"`
		System   any    `json:"system"`
		Messages []struct {
			Role         string `json:"role"`
			Content      any    `json:"content"`
			OutputConfig *struct {
				Effort string `json:"effort"`
			} `json:"output_config"`
		} `json:"messages"`
		Tools []struct {
			Type        string          `json:"type"`
			Name        string          `json:"name"`
			Description string          `json:"description"`
			InputSchema json.RawMessage `json:"input_schema"`
			Strict      *bool           `json:"strict"`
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
	if err := decodeWire(body, &raw); err != nil {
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
	if raw.OutputConfig != nil && len(bytes.TrimSpace(raw.OutputConfig.Format)) > 0 {
		req.Format = parseOpenAIFormat(raw.OutputConfig.Format)
	}
	// Claude Code also sends output_config.effort on title requests.
	// Only an explicit thinking switch enables reasoning.
	if th := raw.Thinking; th != nil && (th.Type == "enabled" || th.Type == "adaptive") {
		req.messagesThinking = true
		if raw.OutputConfig != nil {
			req.ReasoningEffort = translatedEffort(raw.OutputConfig.Effort)
		}
		// A turn can carry its own selected effort alongside an approximate budget.
		for i := len(raw.Messages) - 1; req.ReasoningEffort == "" && i >= 0; i-- {
			if config := raw.Messages[i].OutputConfig; config != nil {
				req.ReasoningEffort = translatedEffort(config.Effort)
			}
		}
		if req.ReasoningEffort == "" && th.BudgetTokens > 0 {
			switch {
			case th.BudgetTokens <= 4096:
				req.ReasoningEffort = "low"
			case th.BudgetTokens <= 12000:
				req.ReasoningEffort = "medium"
			case th.BudgetTokens <= 24000:
				req.ReasoningEffort = "high"
			default:
				req.ReasoningEffort = "xhigh"
			}
		}
	}

	for _, t := range raw.Tools {
		if strings.HasPrefix(t.Type, "web_search") {
			req.WebSearch = true
			continue
		}
		if strings.TrimSpace(t.Name) == "" || (t.Type != "" && t.Type != "custom") {
			continue
		}
		schema := t.InputSchema
		if len(bytes.TrimSpace(schema)) == 0 {
			schema = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		req.Tools = append(req.Tools, IRTool{
			Name:        strings.TrimSpace(t.Name),
			Strict:      t.Strict,
			Description: t.Description,
			Parameters:  schema,
		})
	}
	req.ToolChoice = parseAnthropicToolChoice(raw.ToolChoice)
	if choice, ok := raw.ToolChoice.(map[string]any); ok {
		if disabled, ok := choice["disable_parallel_tool_use"].(bool); ok {
			parallel := !disabled
			req.ParallelToolCalls = &parallel
		}
	}

	replied := false
	for _, m := range raw.Messages {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		if role == "assistant" || role == "tool" {
			replied = true
		}
		if (role == "system" || role == "developer") && !replied {
			if txt := extractTextFromAny(m.Content); txt != "" {
				if req.System != "" {
					req.System += "\n\n"
				}
				req.System += txt
			}
			continue
		}
		if role == "" {
			role = "user"
		}
		parts := parseAnthropicContent(m.Content)
		replied = replied || slices.ContainsFunc(parts, func(p IRPart) bool {
			return p.Kind == IRPartToolResult || p.Kind == IRPartToolCall || p.Kind == IRPartThinking
		})
		if len(parts) > 0 {
			req.Messages = append(req.Messages, IRMessage{Role: role, Parts: parts})
		}
	}
	return req, nil
}

func translatedEffort(v string) string {
	switch e := strings.ToLower(strings.TrimSpace(v)); e {
	case "low", "medium", "high", "xhigh", "max", "persistent":
		return e
	case "minimal", "none", "light":
		return "low"
	case "extra_high":
		return "xhigh"
	case "ultra":
		return "max"
	}
	return ""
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
			case "document":
				src, _ := m["source"].(map[string]any)
				data, _ := src["data"].(string)
				if src["type"] == "text" {
					out = append(out, IRPart{Kind: IRPartText, Text: data})
					continue
				}
				mt, _ := src["media_type"].(string)
				url, _ := src["url"].(string)
				name, _ := m["title"].(string)
				out = append(out, IRPart{Kind: IRPartFile, MediaType: mt, Data: data, URL: url, Filename: name})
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
				out = append(out, IRPart{Kind: IRPartToolCall, ID: rawMessagesCallID(id), Name: name, Args: string(argsBytes)})
			case "tool_result":
				cid, _ := m["tool_use_id"].(string)
				isErr, _ := m["is_error"].(bool)
				out = append(out, IRPart{
					Kind:    IRPartToolResult,
					CallID:  rawMessagesCallID(cid),
					Text:    extractTextFromAny(m["content"]),
					Images:  toolImages(m["content"]),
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
	if req.ThinkOff {
		// Match Magpie anthropic.go:1161: explicit reasoning_effort="none" turns Claude thinking off.
		payload["thinking"] = map[string]any{"type": "disabled"}
	}
	eff := req.effortFor(provider.ProtocolMessages)
	if eff != "" || req.Format != nil {
		oc := map[string]any{}
		if eff != "" {
			oc["effort"] = eff
		}
		if req.Format != nil {
			schema := req.Format.Schema
			if req.Format.Type == "json_object" {
				schema = json.RawMessage(`{"type":"object"}`)
			}
			oc["format"] = map[string]any{"type": "json_schema", "schema": schema}
		}
		payload["output_config"] = oc
	}

	callID := func(id string) string {
		if req.liveTools {
			return id
		}
		return messagesCallID(id)
	}
	var msgs []map[string]any
	turns := messagesExchanges(req.Messages, req.liveTools)
	for i, m := range turns {
		role := m.Role
		if role == "tool" {
			role = "user"
		}
		var blocks []map[string]any
		for _, p := range m.Parts {
			p, err := p.portableImages(i == len(turns)-1)
			if err != nil {
				return nil, err
			}
			switch p.Kind {
			case IRPartText:
				blocks = append(blocks, map[string]any{"type": "text", "text": p.Text})
			case IRPartThinking:
				if p.claudeBlock != nil {
					blocks = append(blocks, p.claudeBlock)
				} else {
					blocks = append(blocks, map[string]any{"type": "thinking", "thinking": p.Text, "signature": ""})
				}
			case IRPartFile:
				if p.Data == "" || p.MediaType != "application/pdf" {
					return nil, fmt.Errorf("Messages requires inline PDF file_data")
				}
				blocks = append(blocks, map[string]any{"type": "document", "source": map[string]any{"type": "base64", "media_type": p.MediaType, "data": p.Data}})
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
				if decodeWire([]byte(p.Args), &inp) != nil || inp == nil {
					inp = map[string]any{}
				}
				blocks = append(blocks, map[string]any{
					"type":  "tool_use",
					"id":    callID(p.ID),
					"name":  p.Name,
					"input": inp,
				})
			case IRPartToolResult:
				blocks = append(blocks, map[string]any{
					"type":        "tool_result",
					"tool_use_id": callID(p.CallID),
					"content":     p.toolOutput(provider.ProtocolMessages),
					"is_error":    p.IsError,
				})
			}
		}
		if len(blocks) == 0 {
			continue
		}
		msgs = append(msgs, map[string]any{"role": role, "content": blocks})
	}
	payload["messages"] = msgs

	if len(req.Tools) > 0 || req.WebSearch {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			tools = append(tools, t.declaration(provider.ProtocolMessages))
		}
		if req.WebSearch && req.ToolChoice.Mode != "none" {
			if req.WebAccess != nil && !*req.WebAccess {
				return nil, fmt.Errorf("Claude WebSearch does not support cached-only search")
			}
			tools = append(tools, map[string]any{"type": "web_search_20250305", "name": "web_search", "max_uses": 5})
		}
		if len(tools) == 0 {
			return json.Marshal(payload)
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
		if req.ParallelToolCalls != nil && req.ToolChoice.Mode != "none" {
			choice, ok := payload["tool_choice"].(map[string]any)
			if !ok {
				choice = map[string]any{"type": "auto"}
				payload["tool_choice"] = choice
			}
			choice["disable_parallel_tool_use"] = !*req.ParallelToolCalls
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
				Strict      *bool           `json:"strict"`
			} `json:"function"`
		} `json:"tools"`
		WebSearchOptions    json.RawMessage `json:"web_search_options"`
		ToolChoice          any             `json:"tool_choice"`
		Parallel            *bool           `json:"parallel_tool_calls"`
		ResponseFormat      json.RawMessage `json:"response_format"`
		Stream              bool            `json:"stream"`
		MaxTokens           int             `json:"max_tokens"`
		MaxCompletionTokens int             `json:"max_completion_tokens"`
		Temperature         *float64        `json:"temperature"`
		TopP                *float64        `json:"top_p"`
		ReasoningEffort     string          `json:"reasoning_effort"`
		Reasoning           json.RawMessage `json:"reasoning"`
		OutputConfig        json.RawMessage `json:"output_config"`
		PromptCacheKey      string          `json:"prompt_cache_key"`
	}
	if err := decodeWire(body, &raw); err != nil {
		return nil, fmt.Errorf("parse chat request: %w", err)
	}

	// A non-empty top-level choice wins, even if it names no known
	// level. Nested settings fall through to the next recognized level.
	rawEffort := strings.ToLower(strings.TrimSpace(raw.ReasoningEffort))
	var effort string
	var thinkOff bool
	switch rawEffort {
	case "none":
		thinkOff = true
	case "minimal":
		effort = "minimal"
	case "":
		for _, field := range []json.RawMessage{raw.Reasoning, raw.OutputConfig} {
			var nested struct{ Effort string }
			if len(field) > 0 && json.Unmarshal(field, &nested) == nil {
				ne := strings.ToLower(strings.TrimSpace(nested.Effort))
				if ne == "none" {
					thinkOff = true
					break
				}
				if ne == "minimal" {
					effort = "minimal"
					break
				}
				if effort = translatedEffort(nested.Effort); effort != "" {
					break
				}
			}
		}
	default:
		effort = translatedEffort(raw.ReasoningEffort)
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
		ReasoningEffort: effort,
		ThinkOff:        thinkOff,
		PromptCacheKey:  strings.TrimSpace(raw.PromptCacheKey),
	}

	var sysParts []string
	replied := false
	for _, m := range raw.Messages {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		replied = replied || role == "assistant" || role == "tool"
		switch role {
		case "system", "developer":
			if txt := extractTextFromAny(m.Content); txt != "" {
				if replied {
					req.Messages = append(req.Messages, instructionTurn(role, txt))
				} else {
					sysParts = append(sysParts, txt)
				}
			}
		case "tool":
			req.Messages = append(req.Messages, IRMessage{
				Role: "tool",
				Parts: []IRPart{{
					Kind:   IRPartToolResult,
					CallID: strings.TrimSpace(m.ToolCallID),
					Text:   extractTextFromAny(m.Content),
					Images: toolImages(m.Content),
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

	req.WebSearch = len(raw.WebSearchOptions) > 0 && string(raw.WebSearchOptions) != "null"
	for _, t := range raw.Tools {
		if strings.HasPrefix(t.Type, "web_search") {
			req.WebSearch = true
			continue
		}
		if t.Function == nil || strings.TrimSpace(t.Function.Name) == "" {
			continue
		}
		schema := t.Function.Parameters
		if len(bytes.TrimSpace(schema)) == 0 {
			schema = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		req.Tools = append(req.Tools, IRTool{
			Name:        strings.TrimSpace(t.Function.Name),
			Strict:      t.Function.Strict,
			Description: t.Function.Description,
			Parameters:  schema,
		})
	}
	if err := req.applyOpenAIChoice(raw.ToolChoice); err != nil {
		return nil, err
	}
	req.ParallelToolCalls = raw.Parallel
	if len(bytes.TrimSpace(raw.ResponseFormat)) > 0 {
		req.Format = parseOpenAIFormat(raw.ResponseFormat)
		if req.Format != nil && req.Format.Type == "json_schema" && req.Format.Strict == nil {
			// Chat defaults response_format.json_schema.strict to false, while
			// Responses defaults text.format.strict to true. Preserve Chat's contract.
			strictFalse := false
			req.Format.Strict = &strictFalse
		}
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
			case "file":
				f, _ := m["file"].(map[string]any)
				out = append(out, filePart(f))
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

// Reduce an OpenAI allowlist to callable declarations when another wire
// protocol cannot represent the restriction directly.
func (req *IRRequest) applyOpenAIChoice(v any) error {
	obj, _ := v.(map[string]any)
	if obj["type"] != "allowed_tools" {
		req.ToolChoice = parseOpenAIToolChoice(v)
		return nil
	}
	if nested, ok := obj["allowed_tools"].(map[string]any); ok {
		obj = nested
	}
	mode, _ := obj["mode"].(string)
	if mode != "auto" && mode != "required" {
		return fmt.Errorf("invalid allowed_tools mode %q", mode)
	}
	web := false
	names := map[string]bool{}
	tools, _ := obj["tools"].([]any)
	for _, entry := range tools {
		ref, _ := entry.(map[string]any)
		if typ, _ := ref["type"].(string); strings.HasPrefix(typ, "web_search") {
			web = true
			continue
		}
		if ref["type"] != "function" && ref["type"] != "custom" {
			continue
		}
		if fn, ok := ref["function"].(map[string]any); ok {
			ref = fn
		}
		if name, _ := ref["name"].(string); name != "" {
			names[responseToolName(ref)] = true
		}
	}
	req.Tools = slices.DeleteFunc(req.Tools, func(t IRTool) bool { return !names[t.Name] })
	req.WebSearch = req.WebSearch && web
	for name := range req.responseTools {
		if !names[name] {
			delete(req.responseTools, name)
		}
	}
	req.ToolChoice = IRToolChoice{Mode: mode}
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
			return IRToolChoice{Mode: "tool", Name: responseToolName(tc)}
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
	if eff := req.effortFor(provider.ProtocolChat); eff != "" {
		payload["reasoning_effort"] = eff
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
	for i, m := range req.Messages {
		var textParts []string
		var multiParts []map[string]any
		var toolCalls []any
		var toolResults []IRPart
		var reasoningParts []string
		hasMedia := false

		for _, p := range m.Parts {
			p, err := p.portableImages(i == len(req.Messages)-1)
			if err != nil {
				return nil, err
			}
			switch p.Kind {
			case IRPartText:
				textParts = append(textParts, p.Text)
				multiParts = append(multiParts, map[string]any{"type": "text", "text": p.Text})
			case IRPartThinking:
				if p.Text != "" {
					reasoningParts = append(reasoningParts, p.Text)
				}
			case IRPartFile:
				if p.URL != "" {
					return nil, fmt.Errorf("Chat requires inline file_data or file_id")
				}
				hasMedia = true
				multiParts = append(multiParts, map[string]any{"type": "file", "file": p.fileObject()})
			case IRPartImage:
				hasMedia = true
				u := p.imageURL()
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
				if req.agyTools {
					continue
				}
				for _, img := range p.Images {
					hasMedia = true
					multiParts = append(multiParts, map[string]any{"type": "image_url", "image_url": map[string]any{"url": img.imageURL()}})
				}
			}
		}

		for _, tr := range toolResults {
			result := map[string]any{"role": "tool", "tool_call_id": tr.CallID, "content": tr.Text}
			if req.agyTools {
				if tr.IsError {
					result["is_error"] = true
				}
				if len(tr.Images) > 0 {
					parts := []map[string]any{}
					if tr.Text != "" {
						parts = append(parts, map[string]any{"type": "text", "text": tr.Text})
					}
					for _, img := range tr.Images {
						parts = append(parts, map[string]any{"type": "image_url", "image_url": map[string]any{"url": img.imageURL()}})
					}
					result["content"] = parts
				}
			}
			msgs = append(msgs, result)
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
	if !req.liveTools {
		msgs = pairChatMessages(msgs)
	}
	payload["messages"] = msgs
	if req.WebSearch && req.ToolChoice.Mode != "none" {
		if req.WebAccess != nil && !*req.WebAccess {
			return nil, fmt.Errorf("Chat web search does not support cached-only search")
		}
		payload["web_search_options"] = map[string]any{}
	}
	if len(req.Tools) > 0 {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			tools = append(tools, t.declaration(provider.ProtocolChat))
		}
		payload["tools"] = tools
		if req.ParallelToolCalls != nil {
			payload["parallel_tool_calls"] = *req.ParallelToolCalls
		}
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
		Model        string `json:"model"`
		Instructions string `json:"instructions"`
		Input        any    `json:"input"`
		Tools        []any  `json:"tools"`
		ToolChoice   any    `json:"tool_choice"`
		Parallel     *bool  `json:"parallel_tool_calls"`
		Text         *struct {
			Format json.RawMessage `json:"format"`
		} `json:"text"`
		Stream          bool     `json:"stream"`
		MaxOutputTokens int      `json:"max_output_tokens"`
		Temperature     *float64 `json:"temperature"`
		TopP            *float64 `json:"top_p"`
		Reasoning       *struct {
			Effort string `json:"effort"`
		} `json:"reasoning"`
		PromptCacheKey string `json:"prompt_cache_key"`
	}
	if err := decodeWire(body, &raw); err != nil {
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
		eff := strings.ToLower(strings.TrimSpace(raw.Reasoning.Effort))
		if eff == "ultra" {
			eff = "max"
		}
		if eff == "none" {
			req.ThinkOff = true
		} else {
			req.ReasoningEffort = eff
		}
	}
	if raw.Text != nil && len(bytes.TrimSpace(raw.Text.Format)) > 0 {
		req.Format = parseOpenAIFormat(raw.Text.Format)
	}

	req.responseTools = make(responseTools)
	if _, err := req.offerResponseTools(raw.Tools, ""); err != nil {
		return nil, err
	}
	if obj, ok := raw.Input.(map[string]any); ok {
		raw.Input = []any{obj}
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
		if err := req.offerAdditionalTools(inp, raw.ToolChoice); err != nil {
			return nil, err
		}
		// Keep notifications outside the call/result run. Chat requires all
		// parallel replies immediately after the assistant's calls.
		var notices []IRMessage
		flushNotices := func() { req.Messages = append(req.Messages, notices...); notices = nil }
		inCalls, answered, replied := false, false, false
		for _, item := range inp {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			typ, _ := m["type"].(string)
			role, _ := m["role"].(string)
			role = strings.ToLower(strings.TrimSpace(role))
			// Even a sealed reasoning item with no visible summary marks a reply.
			replied = replied || role == "assistant" || typ == "reasoning" || strings.HasPrefix(typ, "function_call") || strings.HasPrefix(typ, "custom_tool_call") || strings.HasPrefix(typ, "tool_search")
			if role == "system" || role == "developer" {
				if txt := extractTextFromAny(m["content"]); txt != "" {
					if !replied {
						sysExtra = append(sysExtra, txt)
					} else if inCalls {
						notices = append(notices, instructionTurn(role, txt))
					} else {
						req.Messages = append(req.Messages, instructionTurn(role, txt))
					}
				}
				continue
			}
			switch typ {
			case "additional_tools":
				continue
			case "configuration_update":
				// Codex leaves the original effort at the top of a thread
				// and changes it in-band after a model or effort switch.
				reasoning, _ := m["reasoning"].(map[string]any)
				if effort, _ := reasoning["effort"].(string); raw.Reasoning != nil && strings.TrimSpace(effort) != "" {
					eff := strings.ToLower(strings.TrimSpace(effort))
					if eff == "ultra" {
						eff = "max"
					}
					if eff == "none" {
						req.ReasoningEffort = ""
						req.ThinkOff = true
					} else {
						req.ReasoningEffort = eff
						req.ThinkOff = false
					}
				}
				continue
			case "function_call", "custom_tool_call", "tool_search_call":
				if answered {
					flushNotices()
				}
				inCalls, answered = true, false
			case "function_call_output", "custom_tool_call_output", "tool_search_output":
				cid, _ := m["call_id"].(string)
				if typ != "tool_search_output" && strings.TrimSpace(cid) == "" {
					msg := standaloneOutput(m["output"])
					if inCalls {
						notices = append(notices, msg)
					} else {
						req.Messages = append(req.Messages, msg)
					}
					continue
				}
				answered = true
			default:
				flushNotices()
				inCalls = false
			}
			switch typ {
			case "input_file", "input_image", "input_text":
				parts := parseResponsesContent([]any{m})
				if len(parts) > 0 {
					req.Messages = append(req.Messages, IRMessage{Role: "user", Parts: parts})
				}
			case "function_call", "custom_tool_call", "tool_search_call":
				cid, _ := m["call_id"].(string)
				if cid == "" {
					cid, _ = m["id"].(string)
				}
				name := responseToolName(m)
				if typ == "tool_search_call" {
					name = "tool_search"
				}
				args, _ := m["arguments"].(string)
				if typ == "custom_tool_call" {
					input, _ := m["input"].(string)
					b, _ := json.Marshal(map[string]string{"input": input})
					args = string(b)
				}
				if obj, ok := m["arguments"].(map[string]any); ok {
					b, _ := json.Marshal(obj)
					args = string(b)
				}
				if args == "" {
					args = "{}"
				}
				part := IRPart{Kind: IRPartToolCall, ID: cid, Name: name, Args: args}
				if n := len(req.Messages); n > 0 && req.Messages[n-1].Role == "assistant" {
					req.Messages[n-1].Parts = append(req.Messages[n-1].Parts, part)
				} else {
					req.Messages = append(req.Messages, IRMessage{Role: "assistant", Parts: []IRPart{part}})
				}
			case "function_call_output", "custom_tool_call_output", "tool_search_output":
				if typ == "tool_search_output" {
					found, _ := m["tools"].([]any)
					names, err := req.offerResponseTools(found, "")
					if err != nil {
						return nil, err
					}
					m["output"] = "No tools matched the search."
					if len(names) > 0 {
						m["output"] = "Available tools include " + strings.Join(names, ", ")
					}
				}
				cid, _ := m["call_id"].(string)
				req.Messages = append(req.Messages, IRMessage{
					Role:  "tool",
					Parts: []IRPart{{Kind: IRPartToolResult, CallID: cid, Text: extractTextFromAny(m["output"]), Images: toolImages(m["output"])}},
				})
			case "reasoning":
				if block := readClaudeBlock(m); block != nil {
					text, _ := block["thinking"].(string)
					req.Messages = append(req.Messages, IRMessage{
						Role:  "assistant",
						Parts: []IRPart{{Kind: IRPartThinking, Text: text, claudeBlock: block}},
					})
					continue
				}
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
				if role == "" {
					role = "user"
				}
				parts := parseResponsesContent(m["content"])
				if len(parts) > 0 {
					req.Messages = append(req.Messages, IRMessage{Role: role, Parts: parts})
				}
			}
		}
		flushNotices()
		if len(sysExtra) > 0 {
			if req.System != "" {
				req.System += "\n\n" + strings.Join(sysExtra, "\n\n")
			} else {
				req.System = strings.Join(sysExtra, "\n\n")
			}
		}
	}

	if err := req.applyOpenAIChoice(raw.ToolChoice); err != nil {
		return nil, err
	}
	req.ParallelToolCalls = raw.Parallel
	return req, nil
}

func standaloneOutput(output any) IRMessage {
	msg := IRMessage{Role: "user"}
	if text := extractTextFromAny(output); text != "" {
		msg.Parts = append(msg.Parts, IRPart{Kind: IRPartText, Text: text})
	}
	msg.Parts = append(msg.Parts, toolImages(output)...)
	if len(msg.Parts) == 0 {
		msg.Parts = []IRPart{{Kind: IRPartText, Text: "Tool result received."}}
	}
	return msg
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
			case "input_file":
				out = append(out, filePart(m))
			case "input_image":
				if u, _ := m["image_url"].(string); strings.TrimSpace(u) != "" {
					out = append(out, imagePartFromURL(u))
				} else {
					id, _ := m["file_id"].(string)
					out = append(out, IRPart{Kind: IRPartImage, FileID: id})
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
	if eff := req.effortFor(provider.ProtocolResponses); eff != "" {
		if eff == "none" {
			payload["reasoning"] = map[string]any{"effort": "none"}
		} else {
			payload["reasoning"] = map[string]any{"effort": eff, "summary": "auto"}
		}
	} else if req.messagesThinking && !req.ThinkOff {
		payload["reasoning"] = map[string]any{"summary": "auto"}
	}
	if req.includeSealed {
		payload["include"] = []string{"reasoning.encrypted_content"}
	}
	if req.PromptCacheKey != "" {
		payload["prompt_cache_key"] = req.PromptCacheKey
	}
	if req.Format != nil {
		payload["text"] = map[string]any{"format": encodeResponsesFormat(req.Format)}
	}

	input := make([]any, 0, len(req.Messages))
	for _, m := range req.Messages {
		for _, raw := range m.sealed {
			input = append(input, raw)
		}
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
			case IRPartFile:
				f := p.fileObject()
				f["type"] = "input_file"
				content = append(content, f)
			case IRPartImage:
				content = append(content, p.responseImage())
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
					"output":  p.toolOutput(provider.ProtocolResponses),
				})
			}
		}
		flushContent()
	}
	payload["input"] = input

	if req.ToolChoice.Mode == "none" {
		payload["tool_choice"] = "none"
	}
	if len(req.Tools) > 0 || req.WebSearch {
		tools := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			tools = append(tools, t.declaration(provider.ProtocolResponses))
		}
		if req.WebSearch && req.ToolChoice.Mode != "none" {
			search := map[string]any{"type": "web_search"}
			if req.WebAccess != nil {
				search["external_web_access"] = *req.WebAccess
			}
			tools = append(tools, search)
		}
		if len(tools) == 0 {
			return json.Marshal(payload)
		}
		payload["tools"] = tools
		if req.ParallelToolCalls != nil {
			payload["parallel_tool_calls"] = *req.ParallelToolCalls
		}
		switch req.ToolChoice.Mode {
		case "auto", "required":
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

// A Responses file_id only has meaning at the provider storing the file.
// A current user image must be readable. Past or tool-supplied images can
// be omitted explicitly while keeping the conversation and tool pairing.
func (p IRPart) portableImages(current bool) (IRPart, error) {
	const omitted = "[Image omitted because the original provider stores it.]"
	missing := func(img IRPart) bool { return img.Kind == IRPartImage && img.URL == "" && img.Data == "" }
	if missing(p) {
		if current {
			return IRPart{}, fmt.Errorf("input_image requires an image_url or inline data URL for this provider; file_id cannot be transferred")
		}
		return IRPart{Kind: IRPartText, Text: omitted}, nil
	}
	if slices.ContainsFunc(p.Images, missing) {
		p.Images = slices.DeleteFunc(slices.Clone(p.Images), missing)
		p.Text = strings.TrimSpace(p.Text + "\n" + omitted)
	}
	return p, nil
}

func (p IRPart) responseImage() map[string]any {
	if p.FileID != "" {
		return map[string]any{"type": "input_image", "file_id": p.FileID}
	}
	return map[string]any{"type": "input_image", "image_url": p.imageURL()}
}

func (p IRPart) imageURL() string {
	if p.URL != "" || p.Data == "" {
		return p.URL
	}
	mt := p.MediaType
	if mt == "" {
		mt = "image/png"
	}
	return "data:" + mt + ";base64," + p.Data
}

func toolImages(content any) []IRPart {
	var images []IRPart
	parts, _ := content.([]any)
	for _, part := range parts {
		m, _ := part.(map[string]any)
		switch m["type"] {
		case "image":
			images = append(images, parseAnthropicContent([]any{m})...)
		case "input_image":
			images = append(images, parseResponsesContent([]any{m})...)
		case "image_url":
			images = append(images, parseChatContent([]any{m})...)
		}
	}
	return images
}

func (p IRPart) toolOutput(proto provider.Protocol) any {
	if len(p.Images) == 0 {
		return p.Text
	}
	var content []map[string]any
	if p.Text != "" {
		typ := "text"
		if proto == provider.ProtocolResponses {
			typ = "input_text"
		}
		content = append(content, map[string]any{"type": typ, "text": p.Text})
	}
	for _, img := range p.Images {
		if proto == provider.ProtocolResponses {
			content = append(content, img.responseImage())
			continue
		}
		src := map[string]any{"type": "url", "url": img.URL}
		if img.Data != "" {
			src = map[string]any{"type": "base64", "media_type": img.MediaType, "data": img.Data}
		}
		content = append(content, map[string]any{"type": "image", "source": src})
	}
	return content
}

func filePart(m map[string]any) IRPart {
	p := IRPart{Kind: IRPartFile}
	p.Filename, _ = m["filename"].(string)
	p.FileID, _ = m["file_id"].(string)
	p.URL, _ = m["file_url"].(string)
	data, _ := m["file_data"].(string)
	if meta, b, ok := strings.Cut(data, ";base64,"); ok {
		p.MediaType = strings.TrimPrefix(meta, "data:")
		p.Data = b
	} else if data != "" {
		p.Data = data
		p.MediaType = "application/octet-stream"
		if strings.HasSuffix(strings.ToLower(p.Filename), ".pdf") {
			p.MediaType = "application/pdf"
		}
	}
	return p
}

func (p IRPart) fileObject() map[string]any {
	if p.FileID != "" {
		return map[string]any{"file_id": p.FileID}
	}
	if p.URL != "" {
		return map[string]any{"file_url": p.URL}
	}
	name := p.Filename
	if name == "" {
		name = "document"
		if p.MediaType == "application/pdf" {
			name += ".pdf"
		}
	}
	return map[string]any{"filename": name, "file_data": "data:" + p.MediaType + ";base64," + p.Data}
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

func sentRawJSON(v json.RawMessage) json.RawMessage {
	if t := strings.TrimSpace(string(v)); t == "" || t == "null" {
		return nil
	}
	return v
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
		if len(sentRawJSON(f.Schema)) == 0 {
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
