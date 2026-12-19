package claudebridge

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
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
	declared                               []ToolCallEvent
	batch                                  *parallelResults
	resultHistory                          resultHistory
	history                                []string
	parkScope, heard, beforeTools, opening turnKey
	latest                                 string
	prefixKey                              turnKey
	ToolError                              string
	outputError                            error
	resumeReady                            func() error
	structured                             *structuredOutput
	toolInstruction                        string
	toolChoiceMode                         string
	toolChoiceNamed                        bool
	refuseTools                            bool
	refuseReason                           string
	WebSearch                              bool
	Endpoint                               EndpointKind
	Model                                  string
	Stream                                 bool
	System                                 string
	Prompt                                 string
	ReplayPrompt                           string // full conversation + tool_use/tool_result history for stateless fallback when a parked TUI session expired or was evicted
	HasImage                               bool
	Images                                 []ImageInput
	followupImages                         []ImageInput
	UnsupportedImageErr                    string
	Effort                                 string
	ThinkingDisabled                       bool
	OutputSchema                           json.RawMessage
	Tools                                  []mcpTool
	ToolResults                            []ToolResultInput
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
		Model           string    `json:"model"`
		Stream          bool      `json:"stream"`
		System          any       `json:"system"`
		Instructions    any       `json:"instructions"`
		ToolChoice      any       `json:"tool_choice"`
		Tools           []mcpTool `json:"tools"`
		ReasoningEffort string    `json:"reasoning_effort"`
		Thinking        *struct {
			Type string `json:"type"`
		} `json:"thinking"`
		OutputConfig *struct {
			Effort string          `json:"effort"`
			Format json.RawMessage `json:"format"`
		} `json:"output_config"`
		Text struct {
			Format json.RawMessage `json:"format"`
		} `json:"text"`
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
	dec := json.NewDecoder(bytes.NewReader(rawBody))
	dec.UseNumber()
	if err := dec.Decode(&raw); err != nil {
		return CanonicalTurn{ToolError: "invalid request: " + err.Error()}
	}

	if dec.Decode(new(any)) != io.EOF {
		return CanonicalTurn{ToolError: "invalid trailing request data"}
	}
	turn := CanonicalTurn{
		Endpoint: detectEndpointKind(endpointPath),
		Model:    strings.TrimSpace(raw.Model),
		Stream:   raw.Stream,
		Tools:    raw.Tools,
	}
	turn.configureTools(raw.ToolChoice)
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
	} else {
		turn.OutputSchema = raw.Text.Format
	}
	if len(turn.OutputSchema) > 0 && turn.ToolError == "" {
		turn.outputError = turn.configureOutput()
	}

	var sysParts []string
	if turn.toolInstruction != "" {
		sysParts = append(sysParts, turn.toolInstruction)
	}
	if s := stableSystem(renderContentWithImages(raw.System, &turn)); s != "" {
		sysParts = append(sysParts, s)
	}
	if s := stableSystem(renderContentWithImages(raw.Instructions, &turn)); s != "" {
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
		if r == "system" || r == "developer" || r == "user" || r == "tool" && strings.TrimSpace(raw.Messages[i].ToolCallID) != "" {
			trailingToolStart = i
			continue
		}
		break
	}

	// Hash the actual input up to the last assistant tool turn. Result-only
	// wakeups omit the prefix and are matched by their verified call IDs.
	assistant := trailingToolStart
	for assistant > 0 && raw.Messages[assistant-1].Role == "assistant" {
		assistant--
	}
	var lastUserContent any
	ids := historyIDs{}
	for i, m := range raw.Messages {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		if role == "user" {
			lastUserContent = m.Content
		}
		if (role == "system" || role == "developer") && turn.resultHistory.active() {
			// Mid-turn messages stay in this exchange on cold replay as well
			// as when it becomes the prefix of a later request.
			words, reports := splitToolNotice(role, renderContentText(m.Content, nil))
			if len(reports) > 0 {
				words = append(words, toolReminder(reports))
			}
			for _, word := range words {
				turn.resultHistory.add(turn.heard, "user", "", word)
				historyParts = append(historyParts, "[user]\n"+word)
			}
			continue
		}
		if role != "user" && role != "tool" && turn.resultHistory.active() {
			turn.heard = turn.resultHistory.digest()
			turn.resultHistory = resultHistory{}
		}
		if i == assistant && assistant < trailingToolStart {
			turn.beforeTools = turn.heard
		}
		if i >= assistant && i < trailingToolStart {
			turn.readCalls(m.Content)
		}
		canonical := m
		canonical.Content = ids.content(role, m.Content)
		canonical.ToolCallID = ids.id(m.ToolCallID, false)
		if len(m.ToolCalls) > 0 {
			canonical.ToolCalls = slices.Clone(m.ToolCalls)
			for j := range canonical.ToolCalls {
				canonical.ToolCalls[j].ID = ids.id(m.ToolCalls[j].ID, true)
			}
		}
		if role != "system" && role != "developer" && !turn.resultHistory.add(turn.heard, role, canonical.ToolCallID, canonical.Content) {
			body, _ := json.Marshal(canonical)
			turn.heard = turn.heard.append(string(body))
			if turn.opening == (turnKey{}) && role == "user" {
				turn.opening = turn.heard
			}
		}
		if role == "system" || role == "developer" {
			if s := stableSystem(renderContentWithImages(m.Content, &turn)); s != "" {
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
		if role == "user" && i >= trailingToolStart {
			turn.ToolResults = append(turn.ToolResults, extractAnthropicToolResults(m.Content)...)
		}
		if role == "user" && i == len(raw.Messages)-1 && len(turn.ToolResults) == 0 {
			lastUserPrompt = renderContentWithImages(m.Content, &turn)
			continue
		}
		// Scan images in non-final messages as well.
		_ = renderContentWithImages(m.Content, &turn)
		if rText := renderReplayContent(role, m.Content, m.ToolCalls); rText != "" {
			historyParts = append(historyParts, fmt.Sprintf("[%s]\n%s", role, rText))
		}
	}

	if turn.resultHistory.active() {
		turn.heard = turn.resultHistory.digest()
	}

	// OpenAI /v1/responses `input` handling
	if len(raw.Messages) == 0 && raw.Input != nil {
		switch v := raw.Input.(type) {
		case string:
			lastUserContent = v
			lastUserPrompt = strings.TrimSpace(v)
		case []any:
			trailingOutStart := len(v)
			for i := len(v) - 1; i >= 0; i-- {
				em, ok := v[i].(map[string]any)
				if !ok {
					break
				}
				if i == len(v)-1 && em["role"] == "user" {
					continue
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
					historyParts = append(historyParts, fmt.Sprintf("[assistant]\n[tool_use id=%s name=%s input=%s]", callID, toolAlias(name), argsStr))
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
				if role == "user" || role == "" {
					lastUserContent = m["content"]
				}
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
	turn.latest = strings.TrimSpace(lastUserPrompt)
	if len(turn.ToolResults) > 0 {
		// Sibling tool-result images (e.g. Pi's "Attached image(s) from tool result:") go to MCP.
		// Genuine user words and user screenshots sent after tool results reach the model as the user's follow-up.
		var following []string
		attachments := make(map[int][]map[string]any)
		index := -1
		var reports []string
		usedSkill := map[int]bool{}
		addText := func(role, text string) {
			body := strings.TrimSpace(reminderTag.ReplaceAllString(text, ""))
			if strings.HasPrefix(body, "Base directory for this skill: ") {
				target := turn.skillResult(index, usedSkill)
				usedSkill[target] = true
				attachments[target] = append(attachments[target], map[string]any{"type": "text", "text": body})
				return
			}
			said, notices := splitToolNotice(role, text)
			following = append(following, said...)
			reports = append(reports, notices...)
		}
		for _, m := range raw.Messages[trailingToolStart:] {
			if m.Role == "tool" {
				index++
				continue
			}
			parts, _ := m.Content.([]any)
			if len(parts) == 0 && index >= 0 {
				if text := asString(m.Content); text != "" {
					addText(m.Role, text)
				}
				continue
			}
			toolImgs := isToolImageMessage(parts)
			for _, v := range parts {
				p, _ := v.(map[string]any)
				switch p["type"] {
				case "tool_result":
					if strings.TrimSpace(asString(p["tool_use_id"])) != "" {
						index++
					}
				case "image", "image_url", "input_image":
					if img, ok := extractPostToolImage(p); ok {
						if m.Role == "user" && !toolImgs && index >= 0 {
							turn.followupImages = append(turn.followupImages, img)
						} else {
							target := max(0, index)
							attachments[target] = append(attachments[target], map[string]any{"type": "image", "mimeType": img.MediaType, "data": img.Base64Data})
						}
					}
				case "text", "input_text":
					if index < 0 {
						continue
					}
					if toolImgs {
						attachments[index] = append(attachments[index], map[string]any{"type": "text", "text": asString(p["text"])})
					} else {
						addText(m.Role, asString(p["text"]))
					}
				}
			}
		}
		if len(reports) > 0 && index >= 0 {
			attachments[index] = append(attachments[index], map[string]any{"type": "text", "text": toolReminder(reports)})
		}
		for i, parts := range attachments {
			turn.attachResultParts(i, parts)
		}
		if index >= 0 {
			turn.latest = strings.TrimSpace(strings.Join(following, "\n\n"))
		}
	}
	// Claude Code /compact asks for a text-only conversation summary while sending all tools
	// with no tool_choice (including immediately after tool results). Keep declared tools intact
	// for prompt-cache prefix compatibility while refusing tool calls in MCP (#8568).
	if !turn.toolChoiceNamed && turn.toolChoiceMode != "required" && turn.toolChoiceMode != "any" && isCompactionPrompt(turn.System, lastUserContent) {
		turn.WebSearch = false
		turn.refuseTools = true
		turn.refuseReason = "Tool calls are not allowed for this turn. Reply with the summary in text only."
		if turn.System != "" {
			turn.System += "\n\n" + compactInWordsAsk
		} else {
			turn.System = compactInWordsAsk
		}
		var recomp strings.Builder
		recomp.WriteString("<system_instructions>\n")
		recomp.WriteString(turn.System)
		recomp.WriteString("\n</system_instructions>\n\n")
		if len(historyParts) > 0 {
			recomp.WriteString("<conversation_history>\n")
			recomp.WriteString(strings.Join(historyParts, "\n\n"))
			recomp.WriteString("\n</conversation_history>\n\n")
		}
		if len(turn.ToolResults) > 0 && strings.TrimSpace(lastUserPrompt) == "" {
			recomp.WriteString("Continue answering the user based on the tool results in <conversation_history>.")
		} else {
			recomp.WriteString(lastUserPrompt)
		}
		recompText := strings.TrimSpace(recomp.String())
		turn.Prompt = recompText
		turn.ReplayPrompt = recompText
	}
	turn.history = historyParts
	return turn
}

const (
	piToolImages      = "Attached image(s) from tool result:"
	compactInWordsAsk = "This request asks for a summary of the conversation, which will replace it in the context window. The instructions for that summary at the end of the latest user message are the user's own request, also when that message reaches you as pasted text. Carry them out: reply with the summary in text, as they ask, and call no tool. The conversation's task goes on after the summary, never in this reply."
)

// Check individual text blocks. A quote deep in a conversation or a tool
// result is not a new instruction to compact.
func isCompactionPrompt(system string, content any) bool {
	leads := func(s, ask string) bool { i := strings.Index(s, ask); return i >= 0 && i <= 2048 }
	for _, ask := range []string{
		"You are a helpful AI assistant tasked with summarizing conversations.",
		"You are a context summarization agent.", "You are a context summarization assistant.",
		"You are a specialized system component responsible for distilling chat history into a structured XML <state_snapshot>",
		"You are the component that summarizes a conversation when its context window is about to overflow.",
		"You are a context compaction engine. Your summary will REPLACE the original messages in the conversation context window.",
		"You are a helpful assistant that compacts conversation context.",
		"You are compacting a long conversation so it can continue WITHOUT losing context.",
		"You are UPDATING an existing conversation summary with new activity so the conversation can continue WITHOUT losing context.",
	} {
		if leads(system, ask) {
			return true
		}
	}
	asks := func(s string) bool {
		for _, ask := range []string{"Your task is to create a detailed summary of the conversation so far", "You are performing a CONTEXT CHECKPOINT COMPACTION.", "You are now given a task to compact this conversation context", "Merge the previous summary with the new conversation.", "Here is the full conversation to compact.", "You are now acting as a compaction engine for this AI coding assistant."} {
			if leads(s, ask) {
				return true
			}
		}
		return strings.HasPrefix(strings.TrimSpace(s), "Compact this conversation into a context summary:") && strings.Contains(s, "END OF CONVERSATION TO COMPACT.")
	}
	if s, ok := content.(string); ok {
		return asks(s)
	}
	parts, _ := content.([]any)
	for _, v := range parts {
		p, _ := v.(map[string]any)
		if (p["type"] == "text" || p["type"] == "input_text") && asks(asString(p["text"])) {
			return true
		}
	}
	return false
}

func extractPostToolImage(p map[string]any) (ImageInput, bool) {
	switch p["type"] {
	case "image":
		src, _ := p["source"].(map[string]any)
		if src["type"] == "base64" {
			b64 := strings.TrimSpace(asString(src["data"]))
			if b64 == "" {
				return ImageInput{}, false
			}
			mt := strings.TrimSpace(asString(src["media_type"]))
			if mt == "" {
				mt = "image/png"
			}
			return ImageInput{MediaType: mt, Base64Data: b64}, true
		}
	case "image_url", "input_image":
		var rawURL string
		switch iv := p["image_url"].(type) {
		case string:
			rawURL = iv
		case map[string]any:
			rawURL = asString(iv["url"])
		}
		if rawURL == "" {
			rawURL = asString(p["url"])
		}
		if strings.HasPrefix(rawURL, "data:") {
			if comma := strings.IndexByte(rawURL, ','); comma > 5 {
				head := rawURL[5:comma]
				if strings.HasSuffix(strings.ToLower(head), ";base64") {
					mt := strings.TrimSpace(head[:len(head)-len(";base64")])
					if semi := strings.IndexByte(mt, ';'); semi >= 0 {
						mt = strings.TrimSpace(mt[:semi])
					}
					if mt == "" {
						mt = "image/png"
					}
					if b64 := strings.TrimSpace(rawURL[comma+1:]); b64 != "" {
						return ImageInput{MediaType: mt, Base64Data: b64}, true
					}
				}
			}
		}
	}
	return ImageInput{}, false
}

// isToolImageMessage returns true only when parts carries tool-result image(s) with no user
// words other than empty strings or Pi's fixed piToolImages caption (both Anthropic & OpenAI shapes).
func isToolImageMessage(parts []any) bool {
	hasImage := false
	for _, v := range parts {
		p, _ := v.(map[string]any)
		switch p["type"] {
		case "image", "image_url", "input_image":
			if _, ok := extractPostToolImage(p); ok {
				hasImage = true
			}
		case "text", "input_text":
			t := strings.TrimSpace(asString(p["text"]))
			if t != "" && t != piToolImages {
				return false
			}
		case "tool_result":
			// ignore tool_result siblings in mixed content arrays
		default:
			return false
		}
	}
	return hasImage
}

// normalizeMCPErrorImages avoids Claude Code 2.1.316+ dropping image blocks on McpToolCallError:
// when an error tool result carries images, downgrade isError to false and prepend an explicit
// error banner to the text content (matching Magpie 1a2df1b6e).
func normalizeMCPErrorImages(isErr bool, content []map[string]any) (bool, []map[string]any) {
	if !isErr {
		return false, content
	}
	hasImage := false
	for _, b := range content {
		if b["type"] == "image" {
			hasImage = true
			break
		}
	}
	if !hasImage {
		return true, content
	}
	const prefix = "[the tool call ended in an error]\n"
	for _, b := range content {
		if b["type"] == "text" {
			t, _ := b["text"].(string)
			if !strings.HasPrefix(t, prefix) {
				b["text"] = prefix + t
			}
			return false, content
		}
	}
	return false, append([]map[string]any{{"type": "text", "text": prefix}}, content...)
}

func (turn *CanonicalTurn) attachResultParts(index int, parts []map[string]any) {
	if index < 0 || index >= len(turn.ToolResults) {
		return
	}
	result := &turn.ToolResults[index]
	var payload struct {
		Content []map[string]any `json:"content"`
		IsError bool             `json:"isError"`
	}
	if json.Unmarshal(result.Payload, &payload) == nil {
		payload.Content = append(payload.Content, parts...)
		payload.IsError, payload.Content = normalizeMCPErrorImages(payload.IsError, payload.Content)
		result.IsError = payload.IsError
		result.Payload, _ = json.Marshal(payload)
	}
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

func renderReplayContent(role string, raw any, openAIToolCalls []struct {
	ID       string `json:"id"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}) string {
	var parts []string
	var assistantText strings.Builder
	flushText := func() {
		if t := strings.TrimSpace(assistantText.String()); t != "" {
			parts = append(parts, t)
		}
		assistantText.Reset()
	}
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
					if t, _ := elem["text"].(string); role == "assistant" {
						assistantText.WriteString(t)
					} else if strings.TrimSpace(t) != "" {
						parts = append(parts, strings.TrimSpace(t))
					}
				case "tool_use":
					flushText()
					id, _ := elem["id"].(string)
					name, _ := elem["name"].(string)
					inBytes, _ := json.Marshal(elem["input"])
					parts = append(parts, fmt.Sprintf("[tool_use id=%s name=%s input=%s]", id, toolAlias(name), string(inBytes)))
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
	flushText()
	if role == "assistant" {
		for _, tc := range openAIToolCalls {
			parts = append(parts, fmt.Sprintf("[tool_use id=%s name=%s input=%s]", tc.ID, toolAlias(tc.Function.Name), tc.Function.Arguments))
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
				case "tool_result":
					// Preserve images for a cold replay. A live MCP call gets them
					// through its result payload instead of a second user paste.
					if turn != nil {
						parts, _ := elem["content"].([]any)
						for _, p := range parts {
							img, _ := p.(map[string]any)
							if img["type"] == "image" {
								extractImageElement(img, turn)
							}
						}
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
		var content []map[string]any
		if text != "" {
			content = append(content, map[string]any{"type": "text", "text": text})
		}
		parts, _ := m["content"].([]any)
		for _, part := range parts {
			img, _ := part.(map[string]any)
			src, _ := img["source"].(map[string]any)
			if img["type"] == "image" && src["type"] == "base64" {
				content = append(content, map[string]any{"type": "image", "mimeType": src["media_type"], "data": src["data"]})
			}
		}
		if len(content) == 0 {
			content = []map[string]any{{"type": "text", "text": ""}}
		}
		isErr, content = normalizeMCPErrorImages(isErr, content)
		payload, _ := json.Marshal(map[string]any{"isError": isErr, "content": content})
		out = append(out, ToolResultInput{
			ToolUseID: strings.TrimSpace(callID),
			Payload:   payload,
			IsError:   isErr,
		})
	}
	return out
}

// An explicit refusal or length limit can be the entire reply. Do not
// retry it as an empty response or ask for another structured answer.
func (r *TurnResult) incomplete() bool {
	status, _ := provider.ResponseStatus(r.StopReason)
	return status == "incomplete"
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
		if res.match != "" {
			w.Header().Set("X-Apiary-Tool-Match", res.match)
		}
	}
	billed := res.billableUsage()
	w.Header().Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=%d,cr=%d",
		billed.InputTokens, billed.OutputTokens, billed.CacheCreationTokens, billed.CacheReadTokens))
	if res.Quota != nil {
		if qb, err := json.Marshal(res.Quota); err == nil {
			w.Header().Set("X-Apiary-Quota", string(qb))
		}
	}
	w.Header().Set("Content-Type", "application/json")

	switch kind {
	case EndpointChatCompletions:
		finish := provider.ChatFinishReason(res.StopReason, len(res.ToolCalls) > 0)
		msg := map[string]any{"role": "assistant", "content": res.Text}
		if res.Thinking != "" {
			msg["reasoning_content"] = res.Thinking
		}
		if len(res.ToolCalls) > 0 {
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
		status, details := provider.ResponseStatus(res.StopReason)
		var output []map[string]any
		if res.Text != "" || len(res.ToolCalls) == 0 {
			output = append(output, map[string]any{
				"type":   "message",
				"role":   "assistant",
				"status": status,
				"content": []map[string]any{{
					"type": "output_text", "annotations": []any{},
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
			"id":         "resp_" + msgID,
			"object":     "response",
			"created_at": time.Now().Unix(),
			"status":     status, "incomplete_details": details,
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
		blocks := res.replyBlocks()
		content := make([]map[string]any, 0, len(blocks)+len(res.ToolCalls))
		for _, block := range blocks {
			content = append(content, block.content())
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
	created, seq int64
	w            http.ResponseWriter
	flusher      http.Flusher
	kind         EndpointKind
	model        string
	msgID        string
	started      bool
	thinkOpened  bool
	sigEmitted   bool
	textOpened   bool
	blockIdx     int
	redacted     int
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
		created: time.Now().Unix(),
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
				"id": "resp_" + s.msgID, "created_at": s.created, "output": []any{},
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
		s.startThinking()
		s.writeEvent("content_block_delta", map[string]any{
			"type":  "content_block_delta",
			"index": s.blockIdx,
			"delta": map[string]any{"type": "thinking_delta", "thinking": delta},
		})
	}
}

func (s *sseWriter) WriteSignatureDelta(sig string) {
	if sig == "" || s.kind != EndpointMessages {
		return
	}
	// An omitted thinking summary can still carry a signed block.
	if !s.thinkOpened {
		s.ensureStarted()
		s.startThinking()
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
	if s.thinkOpened {
		s.closeBlock()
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

// Fail terminates a committed stream without emitting a successful stop.
func (s *sseWriter) Fail(status int, code, message string) {
	kind := "api_error"
	switch status {
	case 400:
		kind = "invalid_request_error"
	case 429:
		kind = "rate_limit_error"
	case 529:
		kind = "overloaded_error"
	}
	e := map[string]any{"type": kind, "message": message, "code": code, "status": status}
	switch s.kind {
	case EndpointMessages:
		s.writeEvent("error", map[string]any{"type": "error", "error": e})
	case EndpointResponses:
		meta := provider.ResponseIdentity{ID: "resp_" + s.msgID, Model: s.model, Created: float64(s.created)}
		failure := meta.Failure(provider.StreamError{Type: kind, Code: code, Message: message, Status: status})
		s.writeEvent("response.failed", map[string]any{"type": "response.failed", "response": failure})
	default:
		s.writeDataOnly(map[string]any{"error": e})
	}
}

func (s *sseWriter) Finish(sessionID string, res *TurnResult) {
	s.ensureStarted()
	if s.kind == EndpointMessages {
		if s.thinkOpened && !s.sigEmitted && len(res.blocks) == 0 {
			s.WriteSignatureDelta(res.ThinkingSig)
		}
		s.closeBlock()
		for s.redacted < len(res.RedactedThinking) {
			s.WriteRedacted(res.RedactedThinking[s.redacted])
		}
	}

	// Emit server-side SSE metadata comment BEFORE tool_use blocks so gateway worker_forward
	// registers parkedCallRoute (callID + sessionID) deterministically during streaming!
	for _, tc := range res.ToolCalls {
		_, _ = fmt.Fprintf(s.w, ": apiary-parked call_id=%s session_id=%s match=%s\n\n", tc.CallID, sessionID, res.match)
	}
	billed := res.billableUsage()
	_, _ = fmt.Fprintf(s.w, ": apiary-usage in=%d out=%d cc=%d cr=%d\n\n",
		billed.InputTokens, billed.OutputTokens, billed.CacheCreationTokens, billed.CacheReadTokens)
	if res.Quota != nil {
		if qb, err := json.Marshal(res.Quota); err == nil {
			_, _ = fmt.Fprintf(s.w, ": apiary-quota %s\n\n", string(qb))
		}
	}

	switch s.kind {
	case EndpointChatCompletions:
		finish := provider.ChatFinishReason(res.StopReason, len(res.ToolCalls) > 0)
		if len(res.ToolCalls) > 0 {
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
		status, details := provider.ResponseStatus(res.StopReason)
		s.writeEvent("response."+status, map[string]any{
			"type": "response." + status,
			"response": map[string]any{
				"id": "resp_" + s.msgID, "created_at": s.created, "output": []any{},
				"object": "response",
				"status": status, "incomplete_details": details,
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
			"usage": res.Usage,
		})
		s.writeEvent("message_stop", map[string]any{"type": "message_stop"})
	}
}

func (s *sseWriter) writeEvent(event string, payload map[string]any) {
	if s.kind == EndpointResponses {
		payload["sequence_number"] = s.seq
		s.seq++
	}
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
