package claudebridge

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// EndpointKind identifies the wire protocol requested by the caller.
type EndpointKind string

const (
	EndpointMessages        EndpointKind = "messages"         // Anthropic /v1/messages
	EndpointChatCompletions EndpointKind = "chat_completions" // OpenAI /v1/chat/completions
	EndpointResponses       EndpointKind = "responses"        // OpenAI /v1/responses
)

func detectEndpointKind(path string) EndpointKind {
	switch {
	case strings.HasPrefix(path, "/v1/chat/completions"):
		return EndpointChatCompletions
	case strings.HasPrefix(path, "/v1/responses"):
		return EndpointResponses
	default:
		return EndpointMessages
	}
}

// ToolResultInput represents one tool_result returned by an external caller.
type ToolResultInput struct {
	ToolUseID string
	Payload   []byte
	IsError   bool
}

// ImageInput holds a normalized base64-encoded multimodal image block for Claude Code stream-json input.
type ImageInput struct {
	MediaType  string
	Base64Data string
}

// CanonicalTurn holds normalized request fields across Anthropic Messages, OpenAI Chat, and Responses.
type CanonicalTurn struct {
	Endpoint            EndpointKind
	Model               string
	Stream              bool
	System              string
	Prompt              string
	ReplayPrompt        string // full conversation + tool_use/tool_result history for stateless fallback when a parked TUI session expired or was evicted
	HasImage            bool
	Images              []ImageInput
	UnsupportedImageErr string
	Effort              string
	ThinkingDisabled    bool
	OutputSchema        json.RawMessage
	Tools               []mcpTool
	ToolResults         []ToolResultInput
}

// UsageMetrics holds normalized token counts.
type UsageMetrics struct {
	InputTokens         int `json:"input_tokens"`
	OutputTokens        int `json:"output_tokens"`
	CacheCreationTokens int `json:"cache_creation_input_tokens,omitempty"`
	CacheReadTokens     int `json:"cache_read_input_tokens,omitempty"`
}

// parseCanonicalTurn normalizes /v1/messages, /v1/chat/completions, and /v1/responses payloads,
// preserving system prompts, array content blocks, multi-turn context, and tool_result blocks.
func parseCanonicalTurn(endpointPath string, rawBody []byte) CanonicalTurn {
	var raw struct {
		Model           string          `json:"model"`
		Stream          bool            `json:"stream"`
		System          any             `json:"system"`
		Instructions    any             `json:"instructions"`
		Tools           []mcpTool       `json:"tools"`
		ReasoningEffort string          `json:"reasoning_effort"`
		Thinking        *struct {
			Type string `json:"type"`
		} `json:"thinking"`
		OutputConfig *struct {
			Effort string          `json:"effort"`
			Format json.RawMessage `json:"format"`
		} `json:"output_config"`
		ResponseFormat json.RawMessage `json:"response_format"`
		Messages       []struct {
			Role       string `json:"role"`
			Content    any    `json:"content"`
			ToolCallID string `json:"tool_call_id"`
			ToolCalls  []struct {
				ID       string `json:"id"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"messages"`
		Input any `json:"input"`
	}
	_ = json.Unmarshal(rawBody, &raw)

	turn := CanonicalTurn{
		Endpoint: detectEndpointKind(endpointPath),
		Model:    strings.TrimSpace(raw.Model),
		Stream:   raw.Stream,
		Tools:    raw.Tools,
	}
	if turn.Model == "" {
		turn.Model = "claude-sonnet-4-5"
	}
	if raw.Thinking != nil && strings.EqualFold(strings.TrimSpace(raw.Thinking.Type), "disabled") {
		turn.ThinkingDisabled = true
	}
	if raw.OutputConfig != nil && strings.TrimSpace(raw.OutputConfig.Effort) != "" {
		turn.Effort = strings.ToLower(strings.TrimSpace(raw.OutputConfig.Effort))
	} else if strings.TrimSpace(raw.ReasoningEffort) != "" {
		turn.Effort = strings.ToLower(strings.TrimSpace(raw.ReasoningEffort))
	}
	if raw.OutputConfig != nil && strings.TrimSpace(string(raw.OutputConfig.Format)) != "" {
		turn.OutputSchema = raw.OutputConfig.Format
	} else if strings.TrimSpace(string(raw.ResponseFormat)) != "" {
		turn.OutputSchema = raw.ResponseFormat
	}

	var sysParts []string
	if s := renderContentWithImages(raw.System, &turn); s != "" {
		sysParts = append(sysParts, s)
	}
	if s := renderContentWithImages(raw.Instructions, &turn); s != "" {
		sysParts = append(sysParts, s)
	}
	if len(turn.OutputSchema) > 0 && strings.Contains(string(turn.OutputSchema), "json") {
		sysParts = append(sysParts, "Respond strictly with valid JSON matching this schema/format specification (no markdown fences): "+strings.TrimSpace(string(turn.OutputSchema)))
	}

	var historyParts []string
	var lastUserPrompt string

	// Identify exact trailing tool results (ONLY after the last assistant message, never historical ones,
	// and never capped at 4 so arbitrary N parallel tool calls work cleanly).
	trailingToolStart := len(raw.Messages)
	for i := len(raw.Messages) - 1; i >= 0; i-- {
		r := strings.ToLower(strings.TrimSpace(raw.Messages[i].Role))
		if r == "tool" && strings.TrimSpace(raw.Messages[i].ToolCallID) != "" {
			trailingToolStart = i
			continue
		}
		break
	}

	for i, m := range raw.Messages {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		if role == "system" || role == "developer" {
			if s := renderContentWithImages(m.Content, &turn); s != "" {
				sysParts = append(sysParts, s)
			}
			continue
		}
		if role == "tool" && strings.TrimSpace(m.ToolCallID) != "" {
			text := renderAnyTextWithTurn(m.Content, &turn)
			callID := strings.TrimSpace(m.ToolCallID)
			historyParts = append(historyParts, fmt.Sprintf("[tool_result id=%s]\n%s", callID, text))
			if i >= trailingToolStart {
				payload, _ := json.Marshal(map[string]any{
					"content": []map[string]any{{"type": "text", "text": text}},
				})
				turn.ToolResults = append(turn.ToolResults, ToolResultInput{
					ToolUseID: callID,
					Payload:   payload,
				})
			}
			continue
		}
		if role == "user" && i == len(raw.Messages)-1 {
			trs := extractAnthropicToolResults(m.Content)
			turn.ToolResults = append(turn.ToolResults, trs...)
			lastUserPrompt = renderContentWithImages(m.Content, &turn)
			// Only place tool_result blocks from the final user message into <conversation_history>;
			// lastUserPrompt is emitted once after </conversation_history> so it is never duplicated.
			if len(trs) > 0 {
				if trOnly := renderToolBlocksOnly(m.Content); trOnly != "" {
					historyParts = append(historyParts, "[user]\n"+trOnly)
				}
			}
			continue
		}
		// Scan images in non-final messages as well.
		_ = renderContentWithImages(m.Content, &turn)
		if rText := renderReplayContent(role, m.Content, m.ToolCalls); rText != "" {
			historyParts = append(historyParts, fmt.Sprintf("[%s]\n%s", role, rText))
		}
	}

	// OpenAI /v1/responses `input` handling
	if len(raw.Messages) == 0 && raw.Input != nil {
		switch v := raw.Input.(type) {
		case string:
			lastUserPrompt = strings.TrimSpace(v)
		case []any:
			trailingOutStart := len(v)
			for i := len(v) - 1; i >= 0; i-- {
				em, ok := v[i].(map[string]any)
				if !ok {
					break
				}
				if typ, _ := em["type"].(string); typ == "function_call_output" {
					trailingOutStart = i
					continue
				}
				break
			}
			for i, item := range v {
				m, ok := item.(map[string]any)
				if !ok {
					if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
						if i == len(v)-1 {
							lastUserPrompt = strings.TrimSpace(s)
						} else {
							historyParts = append(historyParts, "[user]\n"+strings.TrimSpace(s))
						}
					}
					continue
				}
				typ, _ := m["type"].(string)
				if typ == "function_call" {
					callID, _ := m["call_id"].(string)
					name, _ := m["name"].(string)
					argsStr, _ := m["arguments"].(string)
					historyParts = append(historyParts, fmt.Sprintf("[assistant]\n[tool_use id=%s name=%s input=%s]", callID, name, argsStr))
					continue
				}
				if typ == "function_call_output" {
					callID := strings.TrimSpace(asString(m["call_id"]))
					outStr := renderAnyTextWithTurn(m["output"], &turn)
					if callID != "" {
						historyParts = append(historyParts, fmt.Sprintf("[tool_result id=%s]\n%s", callID, outStr))
						if i >= trailingOutStart {
							payload, _ := json.Marshal(map[string]any{
								"content": []map[string]any{{"type": "text", "text": outStr}},
							})
							turn.ToolResults = append(turn.ToolResults, ToolResultInput{
								ToolUseID: callID,
								Payload:   payload,
							})
						}
					}
					continue
				}
				if strings.EqualFold(typ, "input_image") {
					extractImageElement(m, &turn)
					continue
				}
				role := strings.ToLower(strings.TrimSpace(asString(m["role"])))
				if role == "" {
					role = "user"
				}
				if role == "system" || role == "developer" {
					if s := renderContentWithImages(m["content"], &turn); s != "" {
						sysParts = append(sysParts, s)
					}
					continue
				}
				text := renderContentWithImages(m["content"], &turn)
				if i == len(v)-1 && role == "user" {
					lastUserPrompt = text
				} else if text != "" {
					historyParts = append(historyParts, fmt.Sprintf("[%s]\n%s", role, text))
				}
			}
		}
	}

	turn.System = strings.Join(sysParts, "\n\n")

	var composed strings.Builder
	if turn.System != "" {
		composed.WriteString("<system_instructions>\n")
		composed.WriteString(turn.System)
		composed.WriteString("\n</system_instructions>\n\n")
	}
	if len(historyParts) > 0 {
		composed.WriteString("<conversation_history>\n")
		composed.WriteString(strings.Join(historyParts, "\n\n"))
		composed.WriteString("\n</conversation_history>\n\n")
	}
	if len(turn.ToolResults) > 0 && strings.TrimSpace(lastUserPrompt) == "" {
		composed.WriteString("Continue answering the user based on the tool results in <conversation_history>.")
	} else {
		composed.WriteString(lastUserPrompt)
	}
	fullText := strings.TrimSpace(composed.String())
	if len(historyParts) == 0 && turn.System == "" && len(turn.ToolResults) == 0 {
		turn.Prompt = lastUserPrompt
	} else {
		turn.Prompt = fullText
	}
	turn.ReplayPrompt = fullText
	return turn
}

func asString(v any) string {
	s, _ := v.(string)
	return s
}

func renderAnyText(raw any, hasImage *bool) string {
	if raw == nil {
		return ""
	}
	if s := renderContentText(raw, hasImage); s != "" {
		return s
	}
	if s, ok := raw.(string); ok {
		return strings.TrimSpace(s)
	}
	b, _ := json.Marshal(raw)
	return string(b)
}

func renderToolBlocksOnly(raw any) string {
	arr, ok := raw.([]any)
	if !ok {
		return ""
	}
	var parts []string
	for _, item := range arr {
		elem, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if typ, _ := elem["type"].(string); strings.EqualFold(typ, "tool_result") {
			id, _ := elem["tool_use_id"].(string)
			isErr, _ := elem["is_error"].(bool)
			cText := renderAnyText(elem["content"], nil)
			if isErr {
				parts = append(parts, fmt.Sprintf("[tool_result id=%s error=true]\n%s", id, cText))
			} else {
				parts = append(parts, fmt.Sprintf("[tool_result id=%s]\n%s", id, cText))
			}
		}
	}
	return strings.Join(parts, "\n\n")
}

func renderReplayContent(role string, raw any, openAIToolCalls []struct {
	ID       string `json:"id"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}) string {
	var parts []string
	switch v := raw.(type) {
	case string:
		if strings.TrimSpace(v) != "" {
			parts = append(parts, strings.TrimSpace(v))
		}
	case []any:
		for _, item := range v {
			switch elem := item.(type) {
			case string:
				if strings.TrimSpace(elem) != "" {
					parts = append(parts, strings.TrimSpace(elem))
				}
			case map[string]any:
				typ, _ := elem["type"].(string)
				switch strings.ToLower(typ) {
				case "", "text", "input_text", "output_text":
					if t, ok := elem["text"].(string); ok && strings.TrimSpace(t) != "" {
						parts = append(parts, strings.TrimSpace(t))
					}
				case "tool_use":
					id, _ := elem["id"].(string)
					name, _ := elem["name"].(string)
					inBytes, _ := json.Marshal(elem["input"])
					parts = append(parts, fmt.Sprintf("[tool_use id=%s name=%s input=%s]", id, name, string(inBytes)))
				case "tool_result":
					id, _ := elem["tool_use_id"].(string)
					isErr, _ := elem["is_error"].(bool)
					var cText string
					switch c := elem["content"].(type) {
					case string:
						cText = c
					case []any:
						cText = renderContentText(c, nil)
					default:
						b, _ := json.Marshal(c)
						cText = string(b)
					}
					if isErr {
						parts = append(parts, fmt.Sprintf("[tool_result id=%s error=true]\n%s", id, cText))
					} else {
						parts = append(parts, fmt.Sprintf("[tool_result id=%s]\n%s", id, cText))
					}
				}
			}
		}
	}
	if role == "assistant" {
		for _, tc := range openAIToolCalls {
			parts = append(parts, fmt.Sprintf("[tool_use id=%s name=%s input=%s]", tc.ID, tc.Function.Name, tc.Function.Arguments))
		}
	}
	return strings.Join(parts, "\n\n")
}

func renderAnyTextWithTurn(raw any, turn *CanonicalTurn) string {
	if raw == nil {
		return ""
	}
	if s := renderContentWithImages(raw, turn); s != "" {
		return s
	}
	if s, ok := raw.(string); ok {
		return strings.TrimSpace(s)
	}
	b, _ := json.Marshal(raw)
	return string(b)
}

func renderContentText(raw any, hasImage *bool) string {
	var t CanonicalTurn
	out := renderContentWithImages(raw, &t)
	if hasImage != nil && t.HasImage {
		*hasImage = true
	}
	return out
}

func renderContentWithImages(raw any, turn *CanonicalTurn) string {
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v)
	case []any:
		var parts []string
		for _, item := range v {
			switch elem := item.(type) {
			case string:
				if strings.TrimSpace(elem) != "" {
					parts = append(parts, strings.TrimSpace(elem))
				}
			case map[string]any:
				typ, _ := elem["type"].(string)
				switch strings.ToLower(typ) {
				case "", "text", "input_text", "output_text":
					if t, ok := elem["text"].(string); ok && strings.TrimSpace(t) != "" {
						parts = append(parts, strings.TrimSpace(t))
					}
				case "image", "image_url", "input_image":
					if turn != nil {
						extractImageElement(elem, turn)
					}
				case "document":
					if src, ok := elem["source"].(map[string]any); ok {
						srcType, _ := src["type"].(string)
						switch strings.ToLower(srcType) {
						case "text":
							if data, _ := src["data"].(string); strings.TrimSpace(data) != "" {
								parts = append(parts, strings.TrimSpace(data))
							}
						case "base64":
							mt, _ := src["media_type"].(string)
							data, _ := src["data"].(string)
							if strings.TrimSpace(data) != "" && turn != nil {
								turn.HasImage = true
								turn.Images = append(turn.Images, ImageInput{
									MediaType:  mt,
									Base64Data: strings.TrimSpace(data),
								})
							}
						}
					}
				}
			}
		}
		return strings.Join(parts, "\n\n")
	}
	return ""
}

func parseDataURIImage(uri string) (ImageInput, bool) {
	u := strings.TrimSpace(uri)
	if !strings.HasPrefix(strings.ToLower(u), "data:") {
		return ImageInput{}, false
	}
	rest := u[len("data:"):]
	meta, data, ok := strings.Cut(rest, ",")
	if !ok || strings.TrimSpace(data) == "" {
		return ImageInput{}, false
	}
	if !strings.Contains(strings.ToLower(meta), ";base64") {
		return ImageInput{}, false
	}
	mediaType, _, _ := strings.Cut(meta, ";")
	mediaType = strings.TrimSpace(mediaType)
	if mediaType == "" {
		mediaType = "image/png"
	}
	return ImageInput{
		MediaType:  mediaType,
		Base64Data: strings.TrimSpace(data),
	}, true
}

func extractImageElement(elem map[string]any, turn *CanonicalTurn) {
	turn.HasImage = true
	typ := strings.ToLower(strings.TrimSpace(asString(elem["type"])))
	switch typ {
	case "image":
		src, ok := elem["source"].(map[string]any)
		if !ok {
			turn.UnsupportedImageErr = "invalid image block: missing source object"
			return
		}
		srcType := strings.ToLower(strings.TrimSpace(asString(src["type"])))
		switch srcType {
		case "base64":
			mt := strings.TrimSpace(asString(src["media_type"]))
			if mt == "" {
				mt = "image/png"
			}
			data := strings.TrimSpace(asString(src["data"]))
			if data == "" {
				turn.UnsupportedImageErr = "invalid base64 image block: empty data"
				return
			}
			turn.Images = append(turn.Images, ImageInput{MediaType: mt, Base64Data: data})
		case "url":
			if img, ok := parseDataURIImage(asString(src["url"])); ok {
				turn.Images = append(turn.Images, img)
				return
			}
			turn.UnsupportedImageErr = "external image URLs are not supported in isolated Claude Code mode; please pass base64-encoded image data"
		default:
			turn.UnsupportedImageErr = "unsupported image source type: " + srcType
		}
	case "image_url":
		var rawURL string
		switch iv := elem["image_url"].(type) {
		case string:
			rawURL = iv
		case map[string]any:
			rawURL = asString(iv["url"])
		}
		if img, ok := parseDataURIImage(rawURL); ok {
			turn.Images = append(turn.Images, img)
			return
		}
		turn.UnsupportedImageErr = "external image_url is not supported in isolated Claude Code mode; please pass a data:image/...;base64,... URI"
	case "input_image":
		rawURL := asString(elem["image_url"])
		if rawURL != "" {
			if img, ok := parseDataURIImage(rawURL); ok {
				turn.Images = append(turn.Images, img)
				return
			}
			turn.UnsupportedImageErr = "external input_image URL is not supported in isolated Claude Code mode; please pass a data:image/...;base64,... URI"
			return
		}
		if b64 := strings.TrimSpace(asString(elem["image_data"])); b64 != "" {
			mt := strings.TrimSpace(asString(elem["media_type"]))
			if mt == "" {
				mt = "image/png"
			}
			turn.Images = append(turn.Images, ImageInput{MediaType: mt, Base64Data: b64})
			return
		}
		turn.UnsupportedImageErr = "invalid input_image block: missing base64 data"
	}
}

// BuildStreamJSONUserLine constructs the single-line `--input-format stream-json` user payload
// carrying normalized base64 image/document blocks and prompt text to official `claude -p`.
func BuildStreamJSONUserLine(turn CanonicalTurn) ([]byte, error) {
	content := make([]map[string]any, 0, len(turn.Images)+1)
	for _, img := range turn.Images {
		mt := strings.ToLower(strings.TrimSpace(img.MediaType))
		b64 := strings.TrimSpace(img.Base64Data)
		blockType := "image"
		if mt == "application/pdf" {
			blockType = "document"
		} else {
			if decoded, derr := base64.StdEncoding.DecodeString(b64); derr == nil {
				if mt == "" {
					mt = "image/png"
				}
				normBytes, normMT := normalizeClaudeImage(decoded, mt)
				mt = normMT
				b64 = base64.StdEncoding.EncodeToString(normBytes)
			}
		}
		content = append(content, map[string]any{
			"type": blockType,
			"source": map[string]any{
				"type":       "base64",
				"media_type": mt,
				"data":       b64,
			},
		})
	}
	promptText := turn.Prompt
	if promptText == "" {
		promptText = "Describe or answer based on the attached image(s)."
	}
	content = append(content, map[string]any{
		"type": "text",
		"text": promptText,
	})
	b, err := json.Marshal(map[string]any{
		"type": "user",
		"message": map[string]any{
			"role":    "user",
			"content": content,
		},
	})
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

func extractAnthropicToolResults(raw any) []ToolResultInput {
	arr, ok := raw.([]any)
	if !ok {
		return nil
	}
	var out []ToolResultInput
	for _, item := range arr {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		typ, _ := m["type"].(string)
		if !strings.EqualFold(typ, "tool_result") {
			continue
		}
		callID, _ := m["tool_use_id"].(string)
		if strings.TrimSpace(callID) == "" {
			continue
		}
		isErr, _ := m["is_error"].(bool)
		var text string
		switch c := m["content"].(type) {
		case string:
			text = c
		case []any:
			text = renderContentText(c, nil)
		default:
			b, _ := json.Marshal(c)
			text = string(b)
		}
		payload, _ := json.Marshal(map[string]any{
			"isError": isErr,
			"content": []map[string]any{{"type": "text", "text": text}},
		})
		out = append(out, ToolResultInput{
			ToolUseID: strings.TrimSpace(callID),
			Payload:   payload,
			IsError:   isErr,
		})
	}
	return out
}

// writeJSONTurnResponse formats a non-streaming TurnResult into Anthropic Messages,
// OpenAI Chat Completions, or OpenAI Responses format.
func writeJSONTurnResponse(w http.ResponseWriter, kind EndpointKind, model, sessionID string, res *TurnResult) {
	msgID := fmt.Sprintf("msg_%d", time.Now().UnixNano())
	if sessionID != "" {
		w.Header().Set("X-Apiary-Session-Id", sessionID)
	}
	if len(res.ToolCalls) > 0 {
		ids := make([]string, 0, len(res.ToolCalls))
		for _, tc := range res.ToolCalls {
			ids = append(ids, tc.CallID)
		}
		w.Header().Set("X-Apiary-Tool-Call-Id", strings.Join(ids, ","))
	}
	w.Header().Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=%d,cr=%d",
		res.Usage.InputTokens, res.Usage.OutputTokens, res.Usage.CacheCreationTokens, res.Usage.CacheReadTokens))
	if res.Quota != nil {
		if qb, err := json.Marshal(res.Quota); err == nil {
			w.Header().Set("X-Apiary-Quota", string(qb))
		}
	}
	w.Header().Set("Content-Type", "application/json")

	switch kind {
	case EndpointChatCompletions:
		finish := "stop"
		msg := map[string]any{"role": "assistant", "content": res.Text}
		if res.Thinking != "" {
			msg["reasoning_content"] = res.Thinking
		}
		if len(res.ToolCalls) > 0 {
			finish = "tool_calls"
			tcs := make([]map[string]any, 0, len(res.ToolCalls))
			for _, tc := range res.ToolCalls {
				tcs = append(tcs, map[string]any{
					"id":   tc.CallID,
					"type": "function",
					"function": map[string]any{
						"name":      tc.Name,
						"arguments": string(tc.Arguments),
					},
				})
			}
			msg["tool_calls"] = tcs
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":      "chatcmpl_" + msgID,
			"object":  "chat.completion",
			"created": time.Now().Unix(),
			"model":   model,
			"choices": []map[string]any{{
				"index":         0,
				"message":       msg,
				"finish_reason": finish,
			}},
			"usage": map[string]any{
				"prompt_tokens":     res.Usage.InputTokens,
				"completion_tokens": res.Usage.OutputTokens,
				"total_tokens":      res.Usage.InputTokens + res.Usage.OutputTokens,
			},
		})

	case EndpointResponses:
		var output []map[string]any
		if res.Text != "" || len(res.ToolCalls) == 0 {
			output = append(output, map[string]any{
				"type":   "message",
				"role":   "assistant",
				"status": "completed",
				"content": []map[string]any{{
					"type": "output_text",
					"text": res.Text,
				}},
			})
		}
		for _, tc := range res.ToolCalls {
			output = append(output, map[string]any{
				"type":      "function_call",
				"call_id":   tc.CallID,
				"name":      tc.Name,
				"arguments": string(tc.Arguments),
			})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":          "resp_" + msgID,
			"object":      "response",
			"created_at":  time.Now().Unix(),
			"status":      "completed",
			"model":       model,
			"output_text": res.Text,
			"output":      output,
			"usage": map[string]any{
				"input_tokens":  res.Usage.InputTokens,
				"output_tokens": res.Usage.OutputTokens,
				"total_tokens":  res.Usage.InputTokens + res.Usage.OutputTokens,
			},
		})

	default: // EndpointMessages (Anthropic /v1/messages)
		content := make([]map[string]any, 0, 2+len(res.RedactedThinking)+len(res.ToolCalls))
		if res.Thinking != "" {
			tb := map[string]any{"type": "thinking", "thinking": res.Thinking}
			if res.ThinkingSig != "" {
				tb["signature"] = res.ThinkingSig
			}
			content = append(content, tb)
		}
		for _, rd := range res.RedactedThinking {
			content = append(content, map[string]any{"type": "redacted_thinking", "data": rd})
		}
		if res.Text != "" || (len(res.ToolCalls) == 0 && res.Thinking == "" && len(res.RedactedThinking) == 0) {
			content = append(content, map[string]any{"type": "text", "text": res.Text})
		}
		for _, tc := range res.ToolCalls {
			args := tc.Arguments
			if len(args) == 0 {
				args = json.RawMessage(`{}`)
			}
			content = append(content, map[string]any{
				"type":  "tool_use",
				"id":    tc.CallID,
				"name":  tc.Name,
				"input": args,
			})
		}
		stopReason := res.StopReason
		if stopReason == "" {
			stopReason = "end_turn"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":          msgID,
			"type":        "message",
			"role":        "assistant",
			"model":       model,
			"stop_reason": stopReason,
			"content":     content,
			"usage":       res.Usage,
		})
	}
}

// sseWriter emits spec-compliant SSE streams for Anthropic Messages, OpenAI Chat Completions, or OpenAI Responses.
type sseWriter struct {
	w           http.ResponseWriter
	flusher     http.Flusher
	kind        EndpointKind
	model       string
	msgID       string
	started     bool
	thinkOpened bool
	sigEmitted  bool
	textOpened  bool
	blockIdx    int
}

func newSSEWriter(w http.ResponseWriter, kind EndpointKind, model, sessionID string) *sseWriter {
	if sessionID != "" {
		w.Header().Set("X-Apiary-Session-Id", sessionID)
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher, _ := w.(http.Flusher)
	return &sseWriter{
		w:       w,
		flusher: flusher,
		kind:    kind,
		model:   model,
		msgID:   fmt.Sprintf("msg_%d", time.Now().UnixNano()),
	}
}

func (s *sseWriter) ensureStarted() {
	if s.started {
		return
	}
	s.started = true
	switch s.kind {
	case EndpointMessages:
		s.writeEvent("message_start", map[string]any{
			"type": "message_start",
			"message": map[string]any{
				"id":      s.msgID,
				"type":    "message",
				"role":    "assistant",
				"model":   s.model,
				"content": []any{},
				"usage":   map[string]any{"input_tokens": 0, "output_tokens": 0},
			},
		})
	case EndpointResponses:
		s.writeEvent("response.created", map[string]any{
			"type": "response.created",
			"response": map[string]any{
				"id":     "resp_" + s.msgID,
				"object": "response",
				"status": "in_progress",
				"model":  s.model,
			},
		})
	}
}

func (s *sseWriter) WriteThinkingDelta(delta string) {
	if delta == "" {
		return
	}
	s.ensureStarted()
	switch s.kind {
	case EndpointChatCompletions:
		s.writeDataOnly(map[string]any{
			"id":      "chatcmpl_" + s.msgID,
			"object":  "chat.completion.chunk",
			"created": time.Now().Unix(),
			"model":   s.model,
			"choices": []map[string]any{{
				"index": 0,
				"delta": map[string]any{"reasoning_content": delta},
			}},
		})
	case EndpointResponses:
		s.writeEvent("response.reasoning_summary_text.delta", map[string]any{
			"type":  "response.reasoning_summary_text.delta",
			"delta": delta,
		})
	default:
		if !s.thinkOpened {
			s.thinkOpened = true
			s.writeEvent("content_block_start", map[string]any{
				"type":          "content_block_start",
				"index":         s.blockIdx,
				"content_block": map[string]any{"type": "thinking", "thinking": ""},
			})
		}
		s.writeEvent("content_block_delta", map[string]any{
			"type":  "content_block_delta",
			"index": s.blockIdx,
			"delta": map[string]any{"type": "thinking_delta", "thinking": delta},
		})
	}
}

func (s *sseWriter) WriteSignatureDelta(sig string) {
	if sig == "" || s.kind != EndpointMessages || !s.thinkOpened {
		return
	}
	s.sigEmitted = true
	s.writeEvent("content_block_delta", map[string]any{
		"type":  "content_block_delta",
		"index": s.blockIdx,
		"delta": map[string]any{"type": "signature_delta", "signature": sig},
	})
}

func (s *sseWriter) WriteTextDelta(delta string) {
	if delta == "" {
		return
	}
	s.ensureStarted()
	if s.thinkOpened && s.kind == EndpointMessages {
		s.writeEvent("content_block_stop", map[string]any{
			"type":  "content_block_stop",
			"index": s.blockIdx,
		})
		s.blockIdx++
		s.thinkOpened = false
	}
	switch s.kind {
	case EndpointChatCompletions:
		s.writeDataOnly(map[string]any{
			"id":      "chatcmpl_" + s.msgID,
			"object":  "chat.completion.chunk",
			"created": time.Now().Unix(),
			"model":   s.model,
			"choices": []map[string]any{{
				"index": 0,
				"delta": map[string]any{"content": delta},
			}},
		})
	case EndpointResponses:
		s.writeEvent("response.output_text.delta", map[string]any{
			"type":  "response.output_text.delta",
			"delta": delta,
		})
	default:
		if !s.textOpened {
			s.textOpened = true
			s.writeEvent("content_block_start", map[string]any{
				"type":          "content_block_start",
				"index":         s.blockIdx,
				"content_block": map[string]any{"type": "text", "text": ""},
			})
		}
		s.writeEvent("content_block_delta", map[string]any{
			"type":  "content_block_delta",
			"index": s.blockIdx,
			"delta": map[string]any{"type": "text_delta", "text": delta},
		})
	}
}

func (s *sseWriter) Finish(sessionID string, res *TurnResult) {
	s.ensureStarted()
	if s.thinkOpened && s.kind == EndpointMessages {
		if !s.sigEmitted && res.ThinkingSig != "" {
			s.writeEvent("content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": s.blockIdx,
				"delta": map[string]any{"type": "signature_delta", "signature": res.ThinkingSig},
			})
			s.sigEmitted = true
		}
		s.writeEvent("content_block_stop", map[string]any{
			"type":  "content_block_stop",
			"index": s.blockIdx,
		})
		s.blockIdx++
		s.thinkOpened = false
	}
	if s.textOpened && s.kind == EndpointMessages {
		s.writeEvent("content_block_stop", map[string]any{
			"type":  "content_block_stop",
			"index": s.blockIdx,
		})
		s.blockIdx++
		s.textOpened = false
	}
	if s.kind == EndpointMessages {
		for _, rd := range res.RedactedThinking {
			s.writeEvent("content_block_start", map[string]any{
				"type":          "content_block_start",
				"index":         s.blockIdx,
				"content_block": map[string]any{"type": "redacted_thinking", "data": rd},
			})
			s.writeEvent("content_block_stop", map[string]any{
				"type":  "content_block_stop",
				"index": s.blockIdx,
			})
			s.blockIdx++
		}
	}

	// Emit server-side SSE metadata comment BEFORE tool_use blocks so gateway worker_forward
	// registers parkedCallRoute (callID + sessionID) deterministically during streaming!
	for _, tc := range res.ToolCalls {
		_, _ = fmt.Fprintf(s.w, ": apiary-parked call_id=%s session_id=%s\n\n", tc.CallID, sessionID)
	}
	_, _ = fmt.Fprintf(s.w, ": apiary-usage in=%d out=%d cc=%d cr=%d\n\n",
		res.Usage.InputTokens, res.Usage.OutputTokens, res.Usage.CacheCreationTokens, res.Usage.CacheReadTokens)
	if res.Quota != nil {
		if qb, err := json.Marshal(res.Quota); err == nil {
			_, _ = fmt.Fprintf(s.w, ": apiary-quota %s\n\n", string(qb))
		}
	}

	switch s.kind {
	case EndpointChatCompletions:
		finish := "stop"
		if len(res.ToolCalls) > 0 {
			finish = "tool_calls"
			tcs := make([]map[string]any, 0, len(res.ToolCalls))
			for idx, tc := range res.ToolCalls {
				tcs = append(tcs, map[string]any{
					"index": idx,
					"id":    tc.CallID,
					"type":  "function",
					"function": map[string]any{
						"name":      tc.Name,
						"arguments": string(tc.Arguments),
					},
				})
			}
			s.writeDataOnly(map[string]any{
				"id":      "chatcmpl_" + s.msgID,
				"object":  "chat.completion.chunk",
				"created": time.Now().Unix(),
				"model":   s.model,
				"choices": []map[string]any{{
					"index": 0,
					"delta": map[string]any{"tool_calls": tcs},
				}},
			})
		}
		s.writeDataOnly(map[string]any{
			"id":      "chatcmpl_" + s.msgID,
			"object":  "chat.completion.chunk",
			"created": time.Now().Unix(),
			"model":   s.model,
			"choices": []map[string]any{{
				"index":         0,
				"delta":         map[string]any{},
				"finish_reason": finish,
			}},
		})
		_, _ = io.WriteString(s.w, "data: [DONE]\n\n")
		if s.flusher != nil {
			s.flusher.Flush()
		}

	case EndpointResponses:
		for _, tc := range res.ToolCalls {
			s.writeEvent("response.output_item.done", map[string]any{
				"type": "response.output_item.done",
				"item": map[string]any{
					"type":      "function_call",
					"call_id":   tc.CallID,
					"name":      tc.Name,
					"arguments": string(tc.Arguments),
				},
			})
		}
		s.writeEvent("response.completed", map[string]any{
			"type": "response.completed",
			"response": map[string]any{
				"id":          "resp_" + s.msgID,
				"object":      "response",
				"status":      "completed",
				"model":       s.model,
				"output_text": res.Text,
			},
		})

	default:
		for _, tc := range res.ToolCalls {
			args := tc.Arguments
			if len(args) == 0 {
				args = json.RawMessage(`{}`)
			}
			s.writeEvent("content_block_start", map[string]any{
				"type":  "content_block_start",
				"index": s.blockIdx,
				"content_block": map[string]any{
					"type":  "tool_use",
					"id":    tc.CallID,
					"name":  tc.Name,
					"input": map[string]any{},
				},
			})
			s.writeEvent("content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": s.blockIdx,
				"delta": map[string]any{
					"type":         "input_json_delta",
					"partial_json": string(args),
				},
			})
			s.writeEvent("content_block_stop", map[string]any{
				"type":  "content_block_stop",
				"index": s.blockIdx,
			})
			s.blockIdx++
		}
		stopReason := res.StopReason
		if stopReason == "" {
			stopReason = "end_turn"
		}
		s.writeEvent("message_delta", map[string]any{
			"type":  "message_delta",
			"delta": map[string]any{"stop_reason": stopReason, "stop_sequence": nil},
			"usage": map[string]any{"output_tokens": res.Usage.OutputTokens},
		})
		s.writeEvent("message_stop", map[string]any{"type": "message_stop"})
	}
}

func (s *sseWriter) writeEvent(event string, payload any) {
	b, _ := json.Marshal(payload)
	_, _ = fmt.Fprintf(s.w, "event: %s\ndata: %s\n\n", event, b)
	if s.flusher != nil {
		s.flusher.Flush()
	}
}

func (s *sseWriter) writeDataOnly(payload any) {
	b, _ := json.Marshal(payload)
	_, _ = fmt.Fprintf(s.w, "data: %s\n\n", b)
	if s.flusher != nil {
		s.flusher.Flush()
	}
}
