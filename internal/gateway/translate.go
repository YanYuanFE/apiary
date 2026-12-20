package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/google/uuid"
)

// QuotaCallback receives real-time passive quota updates reported by a worker
// (e.g. Codex x-codex-* headers or codex.rate_limits SSE events).
type QuotaCallback func(report *provider.UsageReport)

type quotaMetadataKey struct{}

func withQuotaCallback(ctx context.Context, fn QuotaCallback) context.Context {
	return context.WithValue(ctx, quotaMetadataKey{}, fn)
}

func getQuotaCallback(ctx context.Context) QuotaCallback {
	fn, _ := ctx.Value(quotaMetadataKey{}).(QuotaCallback)
	return fn
}

// TranslateRequestBody rewrites a client request body from protocol `from` into `to`.
// Native requests retain their extensions while malformed tool exchanges are repaired.
// Returns (outBody, clientWantsStream, error).
func TranslateRequestBody(from, to provider.Protocol, body []byte, strippedModel string) ([]byte, bool, error) {
	var t protocolTranslation
	return t.request(from, to, body, strippedModel)
}

type protocolTranslation struct {
	codexInstructions bool
	agyTools          bool
	tools             responseTools
	liveTools         bool
	carry             *reasoningAttempt
}

func (t *protocolTranslation) request(from, to provider.Protocol, body []byte, strippedModel string) ([]byte, bool, error) {
	var hdr struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	_ = json.Unmarshal(body, &hdr)

	if from == provider.ProtocolChat {
		body = repairChatBody(body, from == to && !t.liveTools)
	}
	if from == to {
		if from == provider.ProtocolResponses {
			body = stripClaudeBlocks(body)
		}
		if from == provider.ProtocolMessages && t.liveTools {
			body = restoreLiveMessagesIDs(body)
		}
		if strippedModel != "" && strippedModel != strings.TrimSpace(hdr.Model) {
			out, err := replaceJSONModel(body, strippedModel)
			if err != nil {
				return body, hdr.Stream, nil
			}
			return out, hdr.Stream, nil
		}
		return body, hdr.Stream, nil
	}

	if from == provider.ProtocolResponses {
		var statefulCheck struct {
			PreviousResponseID string `json:"previous_response_id"`
			Conversation       any    `json:"conversation"`
		}
		if json.Unmarshal(body, &statefulCheck) == nil {
			if strings.TrimSpace(statefulCheck.PreviousResponseID) != "" {
				return nil, hdr.Stream, fmt.Errorf("previous_response_id is not supported when translating to non-Responses providers; resend full conversation input")
			}
			if statefulCheck.Conversation != nil {
				if s, ok := statefulCheck.Conversation.(string); !ok || strings.TrimSpace(s) != "" {
					return nil, hdr.Stream, fmt.Errorf("stateful conversation is not supported when translating to non-Responses providers; resend full conversation input")
				}
			}
		}
	}

	ir, err := ParseIRRequest(from, body)
	if err != nil {
		return nil, hdr.Stream, err
	}
	t.tools = ir.responseTools
	ir.codexInstructions = t.codexInstructions
	ir.liveTools = t.liveTools
	ir.agyTools = t.agyTools
	clientStream := ir.Stream
	if strippedModel != "" {
		ir.Model = strippedModel
	}
	// Always stream upstream on cross-protocol translation (same as Magpie's translate()).
	ir.Stream = true
	restored := to == provider.ProtocolResponses && t.carry.restore(ir)
	encoded, err := EncodeIRRequest(to, ir)
	if restored && len(encoded) > guard.MaxInspectBytes {
		// A valid client request must not grow past the worker's size limit.
		t.carry.replayed = nil
		for i := range ir.Messages {
			ir.Messages[i].sealed = nil
		}
		encoded, err = EncodeIRRequest(to, ir)
	}
	if err != nil {
		return nil, clientStream, err
	}
	return encoded, clientStream, nil
}

func replaceJSONModel(body []byte, model string) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil || m == nil {
		return body, err
	}
	m["model"] = model
	return json.Marshal(m)
}

// irToolCallAcc tracks one tool call being streamed from upstream.
type irToolCallAcc struct {
	sealed     *reasoningEntry
	pending    responseArguments
	item       *responseItem
	emitted    bool
	wholeInput bool
	index      int
	ID         string
	Name       string
	Args       strings.Builder
}

// irCollector accumulates canonical events for non-streaming responses or emits live SSE for streaming.
type irCollector struct {
	carry    *reasoningAttempt
	tools    responseTools
	seq      int
	items    []*responseItem
	phases   responsePhases
	incoming responseInput

	from         provider.Protocol
	model        string
	stream       bool
	w            http.ResponseWriter
	flusher      http.Flusher
	id           string
	created      int64
	started      bool
	textBlockIdx int
	thinkOpen    bool
	textOpen     bool
	nextBlockIdx int

	textBuf            strings.Builder
	thinkBuf           strings.Builder
	toolCalls          []*irToolCallAcc
	toolByKey          map[string]*irToolCallAcc
	stopReason         string
	usage              IRUsage
	hasPublicUsage     bool
	inputIncludesCache bool
	choiceIndex        *int64
	completed          bool
	failedMsg          string
	failure            *provider.StreamError
	finished           bool
}

func newIRCollector(from provider.Protocol, model string, stream bool, w http.ResponseWriter) *irCollector {
	flusher, _ := w.(http.Flusher)
	now := time.Now().Unix()
	id := fmt.Sprintf("apiary_%d", time.Now().UnixNano())
	if from == provider.ProtocolResponses {
		id = "resp_" + id
	} else if from == provider.ProtocolMessages {
		id = "msg_" + id
	} else if from == provider.ProtocolChat {
		id = "chatcmpl-" + id
	}
	return &irCollector{
		from:         from,
		model:        model,
		stream:       stream,
		w:            w,
		flusher:      flusher,
		id:           id,
		created:      now,
		textBlockIdx: -1,
		toolByKey:    make(map[string]*irToolCallAcc),
	}
}

func (c *irCollector) replyID(m map[string]any) {
	if c.started {
		return
	}
	if id, _ := m["id"].(string); id != "" {
		switch c.from {
		case provider.ProtocolMessages:
			c.id = "msg_" + strings.TrimPrefix(strings.TrimPrefix(id, "chatcmpl-"), "msg_")
		case provider.ProtocolChat:
			c.id = "chatcmpl-" + strings.TrimPrefix(id, "chatcmpl-")
		case provider.ProtocolResponses:
			c.id = "resp_" + strings.TrimPrefix(id, "resp_")
		}
	}
}

func (c *irCollector) ensureStarted() {
	if c.started || !c.stream {
		return
	}
	c.started = true
	switch c.from {
	case provider.ProtocolMessages:
		c.writeSSE("message_start", map[string]any{
			"type": "message_start",
			"message": map[string]any{
				"id":            c.id,
				"type":          "message",
				"role":          "assistant",
				"model":         c.model,
				"content":       []any{},
				"stop_reason":   nil,
				"stop_sequence": nil,
				"usage":         c.messagesUsageObject(true),
			},
		})
	case provider.ProtocolResponses:
		obj := c.responseObject("in_progress", []map[string]any{})
		c.writeSSE("response.created", map[string]any{"response": obj})
		c.writeSSE("response.in_progress", map[string]any{"response": obj})
	}
}

func (c *irCollector) onThinking(delta string) {
	if delta == "" {
		return
	}
	c.thinkBuf.WriteString(delta)
	if c.from == provider.ProtocolResponses {
		c.responseText("reasoning", delta)
		return
	}
	if !c.stream {
		return
	}
	c.ensureStarted()
	switch c.from {
	case provider.ProtocolMessages:
		if !c.thinkOpen {
			c.closeTextBlock()
			idx := c.nextBlockIdx
			c.nextBlockIdx++
			c.thinkOpen = true
			c.textBlockIdx = idx
			c.writeSSE("content_block_start", map[string]any{
				"type":          "content_block_start",
				"index":         idx,
				"content_block": map[string]any{"type": "thinking", "thinking": "", "signature": ""},
			})
		}
		c.writeSSE("content_block_delta", map[string]any{
			"type":  "content_block_delta",
			"index": c.textBlockIdx,
			"delta": map[string]any{"type": "thinking_delta", "thinking": delta},
		})
	case provider.ProtocolChat:
		c.writeData(map[string]any{
			"id":      c.id,
			"object":  "chat.completion.chunk",
			"created": c.created,
			"model":   c.model,
			"choices": []map[string]any{{
				"index": 0,
				"delta": map[string]any{"role": "assistant", "reasoning_content": delta},
			}},
		})
	}
}

func (c *irCollector) onText(delta string) {
	if delta == "" {
		return
	}
	c.textBuf.WriteString(delta)
	if c.from == provider.ProtocolResponses {
		c.responseText("message", delta)
		return
	}
	if !c.stream {
		return
	}
	c.ensureStarted()
	switch c.from {
	case provider.ProtocolMessages:
		if !c.textOpen {
			c.closeThinkingBlock()
			idx := c.nextBlockIdx
			c.nextBlockIdx++
			c.textOpen = true
			c.textBlockIdx = idx
			c.writeSSE("content_block_start", map[string]any{
				"type":          "content_block_start",
				"index":         idx,
				"content_block": map[string]any{"type": "text", "text": ""},
			})
		}
		c.writeSSE("content_block_delta", map[string]any{
			"type":  "content_block_delta",
			"index": c.textBlockIdx,
			"delta": map[string]any{"type": "text_delta", "text": delta},
		})
	case provider.ProtocolChat:
		c.writeData(map[string]any{
			"id":      c.id,
			"object":  "chat.completion.chunk",
			"created": c.created,
			"model":   c.model,
			"choices": []map[string]any{{
				"index": 0,
				"delta": map[string]any{"role": "assistant", "content": delta},
			}},
		})
	}
}

func (c *irCollector) onToolCall(key, id, name, argsDelta string) {
	if key == "" {
		key = id
	}
	if key == "" {
		key = fmt.Sprintf("call_%d", len(c.toolCalls))
	}
	acc, exists := c.toolByKey[key]
	if !exists {
		acc = &irToolCallAcc{ID: id, Name: name, index: len(c.toolCalls), sealed: c.carry.take()}
		c.toolByKey[key] = acc
		c.toolCalls = append(c.toolCalls, acc)
	} else {
		if id != "" && acc.ID == "" {
			acc.ID = id
		}
		if name != "" && acc.Name == "" {
			acc.Name = name
		}
	}
	if argsDelta != "" {
		acc.Args.WriteString(argsDelta)
	}
	// A later parallel call must not take the earlier call's output index
	// while the earlier call still awaits an ID or name.
	if acc.Name == "" || acc.ID == "" || c.from == provider.ProtocolResponses && acc.index > 0 && !c.toolCalls[acc.index-1].emitted {
		return
	}
	c.sendToolDelta(acc, argsDelta)
}

func (c *irCollector) sendToolDelta(acc *irToolCallAcc, argsDelta string) {
	first := !acc.emitted
	if first {
		if acc.sealed != nil {
			acc.ID = acc.sealed.attach(acc.ID)
		}
		argsDelta = acc.Args.String()
		acc.emitted = true
	} else if argsDelta == "" {
		return
	}
	if c.from == provider.ProtocolResponses {
		c.ensureStarted()
		if first {
			acc.item = c.beginItem("function_call", acc)
		}
		if argsDelta != "" && acc.item.kind == "function_call" {
			c.emitItem(acc.item, "response.function_call_arguments.delta", map[string]any{"delta": argsDelta})
		}
		return
	}
	if !c.stream {
		return
	}
	c.ensureStarted()
	if c.from == provider.ProtocolChat {
		tcIdx := acc.index
		fn := map[string]any{}
		if first && acc.Name != "" {
			fn["name"] = acc.Name
		}
		if argsDelta != "" {
			fn["arguments"] = argsDelta
		}
		tc := map[string]any{"index": tcIdx, "function": fn}
		if first {
			tc["id"] = acc.ID
			tc["type"] = "function"
		}
		c.writeData(map[string]any{
			"id":      c.id,
			"object":  "chat.completion.chunk",
			"created": c.created,
			"model":   c.model,
			"choices": []map[string]any{{
				"index": 0,
				"delta": map[string]any{"role": "assistant", "tool_calls": []map[string]any{tc}},
			}},
		})
	}
}

func (c *irCollector) closeThinkingBlock() {
	if c.thinkOpen {
		c.writeSSE("content_block_stop", map[string]any{"type": "content_block_stop", "index": c.textBlockIdx})
		c.thinkOpen = false
	}
}

func (c *irCollector) closeTextBlock() {
	if c.textOpen {
		c.writeSSE("content_block_stop", map[string]any{"type": "content_block_stop", "index": c.textBlockIdx})
		c.textOpen = false
	}
}

func (c *irCollector) finishReason(stop string, messages bool) string {
	finish := provider.ChatFinishReason(stop, len(c.toolCalls) > 0)
	if !messages {
		return finish
	}
	switch finish {
	case "length":
		return "max_tokens"
	case "content_filter":
		return "refusal"
	case "tool_calls":
		return "tool_use"
	default:
		return "end_turn"
	}
}

func (c *irCollector) chatUsage(u map[string]any) {
	c.hasPublicUsage = true
	in, _ := u["prompt_tokens_details"].(map[string]any)
	out, _ := u["completion_tokens_details"].(map[string]any)
	read, write := jsonInt64(in["cached_tokens"]), jsonInt64(in["cache_write_tokens"])
	for _, name := range []string{"prompt_cache_hit_tokens", "cached_tokens", "num_cached_tokens"} {
		if read == 0 {
			read = jsonInt64(u[name])
		}
	}
	if n := jsonInt64(u["prompt_tokens"]); n > 0 {
		c.usage.InputTokens = n
		c.inputIncludesCache = true
		if read+write == 0 {
			read, write = jsonInt64(u["cache_read_input_tokens"]), jsonInt64(u["cache_creation_input_tokens"])
			c.inputIncludesCache = n >= read+write
		}
	}
	if read > 0 {
		c.usage.CacheReadTokens = read
	}
	if write > 0 {
		c.usage.CacheWriteTokens = write
	}
	if n := jsonInt64(u["completion_tokens"]); n > 0 {
		c.usage.OutputTokens = n
	}
	reasoning := jsonInt64(out["reasoning_tokens"])
	if reasoning == 0 {
		reasoning = jsonInt64(u["reasoning_tokens"])
	}
	if reasoning > 0 {
		c.usage.ReasoningTokens = reasoning
	}
}

// Messages and Responses carry one reply. Some Chat relays interleave
// several choices and send their indices either as numbers or strings.
func (c *irCollector) acceptChoice(v any) bool {
	if v == nil {
		return true
	}
	n, err := strconv.ParseFloat(fmt.Sprint(v), 64)
	i := int64(n)
	if err != nil || i < 0 || n != float64(i) {
		return true
	}
	if c.choiceIndex == nil {
		c.choiceIndex = &i
	}
	return i == *c.choiceIndex
}

func (c *irCollector) chatContent(msg map[string]any) {
	thought, _ := msg["reasoning_content"].(string)
	if thought == "" {
		thought, _ = msg["reasoning"].(string)
	}
	c.onThinking(thought)
	switch content := msg["content"].(type) {
	case string:
		c.onText(content)
	case []any:
		for _, part := range content {
			p, _ := part.(map[string]any)
			switch p["type"] {
			case "text":
				text, _ := p["text"].(string)
				c.onText(text)
			case "thinking":
				c.onThinking(extractTextFromAny(p["thinking"]))
			}
		}
	}
	if refusal, _ := msg["refusal"].(string); refusal != "" {
		c.onText(refusal)
	}
}

func (c *irCollector) messagesUsage(u map[string]any, isDelta bool) {
	c.hasPublicUsage = true
	inVal, hasInput := u["input_tokens"]
	named := hasInput && inVal != nil
	in := jsonInt64(inVal)
	cr := jsonInt64(u["cache_read_input_tokens"])
	split, _ := u["cache_creation"].(map[string]any)
	writes := jsonInt64(split["ephemeral_5m_input_tokens"]) + jsonInt64(split["ephemeral_1h_input_tokens"])
	cw := max(writes, jsonInt64(u["cache_creation_input_tokens"]))
	// A message_delta that explicitly counts the prompt (input_tokens present and total > 0)
	// replaces message_start's estimate, including when uncached input_tokens is 0 (plugins#2699).
	if isDelta && named && in+cr+cw > 0 {
		c.usage.InputTokens = in
		c.usage.CacheReadTokens = cr
		c.usage.CacheWriteTokens = cw
	} else {
		if in > 0 {
			c.usage.InputTokens = in
		}
		if cr > 0 {
			c.usage.CacheReadTokens = cr
		}
		if cw > 0 {
			c.usage.CacheWriteTokens = cw
		}
	}
	if n := jsonInt64(u["output_tokens"]); n > 0 {
		c.usage.OutputTokens = n
	}
	details, _ := u["output_tokens_details"].(map[string]any)
	if n := jsonInt64(details["thinking_tokens"]); n > 0 {
		c.usage.ReasoningTokens = n
	}
}

func (c *irCollector) messagesUsageObject(start bool) map[string]any {
	u := map[string]any{
		"input_tokens":                c.newInputTokens(),
		"output_tokens":               c.usage.OutputTokens,
		"cache_read_input_tokens":     c.usage.CacheReadTokens,
		"cache_creation_input_tokens": c.usage.CacheWriteTokens,
	}
	if start {
		u["output_tokens"] = 0
	} else if n := c.usage.ReasoningTokens; n > 0 {
		u["output_tokens_details"] = map[string]any{"thinking_tokens": n}
	}
	return u
}

func (c *irCollector) finish() {
	if c.finished {
		return
	}
	c.finished = true
	if c.failedMsg != "" {
		c.writeFailure(c.failedMsg)
		return
	}
	respStatus, _ := provider.ResponseStatus(c.stopReason)
	dropIncompleteCustom := c.from == provider.ProtocolResponses && respStatus == "incomplete"
	for _, acc := range c.toolCalls {
		c.finishArguments(acc)
		if acc.ID == "" {
			acc.ID = "call_" + uuid.NewString()
		}
		if acc.Name == "" {
			c.writeFailure("missing upstream tool name")
			return
		}
		if dropIncompleteCustom && !acc.emitted && c.tools[acc.Name].kind == "custom" {
			rawArgs := strings.TrimSpace(acc.Args.String())
			if rawArgs == "" || !json.Valid([]byte(rawArgs)) {
				continue
			}
		}
		if !acc.emitted {
			c.sendToolDelta(acc, "")
		}
		if c.stream && c.from == provider.ProtocolChat && acc.Args.Len() == 0 {
			c.sendToolDelta(acc, "{}")
		}
	}
	if c.stopReason != "length" && c.stopReason != "content_filter" {
		c.carry.commit()
	}
	stop := c.stopReason
	if stop == "" {
		if len(c.toolCalls) > 0 {
			stop = "tool_calls"
		} else {
			stop = "stop"
		}
	}

	if !c.stream {
		c.writeNonStreamingJSON(stop)
		return
	}

	c.ensureStarted()
	switch c.from {
	case provider.ProtocolMessages:
		c.closeThinkingBlock()
		c.closeTextBlock()
		// OpenAI can interleave calls. Messages needs consecutive tool blocks.
		for _, call := range c.toolCalls {
			idx := c.nextBlockIdx
			c.nextBlockIdx++
			c.writeSSE("content_block_start", map[string]any{"type": "content_block_start", "index": idx, "content_block": map[string]any{"type": "tool_use", "id": messagesCallID(call.ID), "name": call.Name, "input": map[string]any{}}})
			args := call.Args.String()
			if args == "" {
				args = "{}"
			}
			c.writeSSE("content_block_delta", map[string]any{"type": "content_block_delta", "index": idx, "delta": map[string]any{"type": "input_json_delta", "partial_json": args}})
			c.writeSSE("content_block_stop", map[string]any{"type": "content_block_stop", "index": idx})
		}
		anthStop := c.finishReason(stop, true)
		c.writeSSE("message_delta", map[string]any{
			"type":  "message_delta",
			"delta": map[string]any{"stop_reason": anthStop, "stop_sequence": nil},
			"usage": c.messagesUsageObject(false),
		})
		c.writeSSE("message_stop", map[string]any{"type": "message_stop"})

	case provider.ProtocolChat:
		chatStop := c.finishReason(stop, false)
		c.writeData(map[string]any{
			"id":      c.id,
			"object":  "chat.completion.chunk",
			"created": c.created,
			"model":   c.model,
			"choices": []map[string]any{{
				"index":         0,
				"delta":         map[string]any{},
				"finish_reason": chatStop,
			}},
			"usage": c.openAIUsage(false),
		})
		_, _ = c.w.Write([]byte("data: [DONE]\n\n"))
		if c.flusher != nil {
			c.flusher.Flush()
		}

	case provider.ProtocolResponses:
		result := c.buildResponsesObject()
		c.writeSSE("response."+result["status"].(string), map[string]any{"response": result})
	}
}

func (c *irCollector) writeNonStreamingJSON(stop string) {
	c.w.Header().Set("Content-Type", "application/json")
	c.w.WriteHeader(http.StatusOK)
	switch c.from {
	case provider.ProtocolMessages:
		content := []map[string]any{}
		if c.thinkBuf.Len() > 0 {
			content = append(content, map[string]any{"type": "thinking", "thinking": c.thinkBuf.String(), "signature": ""})
		}
		if c.textBuf.Len() > 0 {
			content = append(content, map[string]any{"type": "text", "text": c.textBuf.String()})
		}
		for _, tc := range c.toolCalls {
			var inp any
			if decodeWire([]byte(tc.Args.String()), &inp) != nil || inp == nil {
				inp = map[string]any{}
			}
			content = append(content, map[string]any{
				"type":  "tool_use",
				"id":    messagesCallID(tc.ID),
				"name":  tc.Name,
				"input": inp,
			})
		}
		anthStop := c.finishReason(stop, true)
		_ = json.NewEncoder(c.w).Encode(map[string]any{
			"id":            c.id,
			"type":          "message",
			"role":          "assistant",
			"model":         c.model,
			"content":       content,
			"stop_reason":   anthStop,
			"stop_sequence": nil,
			"usage":         c.messagesUsageObject(false),
		})

	case provider.ProtocolChat:
		msg := map[string]any{"role": "assistant", "content": c.textBuf.String()}
		if c.thinkBuf.Len() > 0 {
			msg["reasoning_content"] = c.thinkBuf.String()
		}
		if len(c.toolCalls) > 0 {
			tcs := make([]map[string]any, 0, len(c.toolCalls))
			for _, tc := range c.toolCalls {
				args := tc.Args.String()
				if strings.TrimSpace(args) == "" {
					args = "{}"
				}
				tcs = append(tcs, map[string]any{
					"id":   tc.ID,
					"type": "function",
					"function": map[string]any{
						"name":      tc.Name,
						"arguments": args,
					},
				})
			}
			msg["tool_calls"] = tcs
		}
		chatStop := c.finishReason(stop, false)
		_ = json.NewEncoder(c.w).Encode(map[string]any{
			"id":      c.id,
			"object":  "chat.completion",
			"created": c.created,
			"model":   c.model,
			"choices": []map[string]any{{
				"index":         0,
				"message":       msg,
				"finish_reason": chatStop,
			}},
			"usage": c.openAIUsage(false),
		})

	case provider.ProtocolResponses:
		_ = json.NewEncoder(c.w).Encode(c.buildResponsesObject())
	}
}

func (c *irCollector) failEvent(m map[string]any) {
	raw, _ := json.Marshal(m)
	e := provider.DecodeStreamError(raw)
	c.failure = &e
	c.failedMsg = e.Message
}

func (c *irCollector) writeFailure(msg string) {
	e := c.failure
	if e == nil {
		e = &provider.StreamError{Message: msg, Type: "api_error", Code: "upstream_stream_failed", Status: classifyStreamFailureStatus("", msg)}
	}
	if !c.stream {
		e.WriteHTTP(c.w)
		return
	}
	switch c.from {
	case provider.ProtocolMessages:
		c.writeSSE("error", map[string]any{"type": "error", "error": e})
	case provider.ProtocolResponses:
		c.releaseMessage("")
		meta := provider.ResponseIdentity{ID: c.id, Model: c.model, Created: float64(c.created)}
		c.writeSSE("response.failed", map[string]any{"response": meta.Failure(*e)})
	default:
		c.writeData(map[string]any{"error": e})
	}
}

func (c *irCollector) writeSSE(event string, payload map[string]any) {
	if c.from == provider.ProtocolResponses {
		payload["type"] = event
		payload["sequence_number"] = c.seq
		c.seq++
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(c.w, "event: %s\ndata: %s\n\n", event, string(b))
	if c.flusher != nil {
		c.flusher.Flush()
	}
}

func (c *irCollector) writeData(payload any) {
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(c.w, "data: %s\n\n", string(b))
	if c.flusher != nil {
		c.flusher.Flush()
	}
}

// TranslateUpstreamResponse streams or buffers an upstream worker response (in protocol `to`)
// and writes the translated response in protocol `from` to w.
func TranslateUpstreamResponse(
	ctx context.Context,
	from, to provider.Protocol,
	model string,
	clientStream bool,
	resp *http.Response,
	w http.ResponseWriter,
	onParked ParkedCallback,
	onUsage UsageCallback,
	onQuota QuotaCallback,
) {
	protocolTranslation{}.reply(ctx, from, to, model, clientStream, resp, w, onParked, onUsage, onQuota)
}

func (t protocolTranslation) reply(ctx context.Context, from, to provider.Protocol, model string, clientStream bool, resp *http.Response, w http.ResponseWriter, onParked ParkedCallback, onUsage UsageCallback, onQuota QuotaCallback) {
	c := newIRCollector(from, model, clientStream, w)
	c.tools = t.tools
	c.carry = t.carry
	if clientStream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(resp.StatusCode)
	}

	isSSE := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
	if !isSSE {
		// The streaming scanner handles cancellation in its select loop.
		stopClose := context.AfterFunc(ctx, func() { _ = resp.Body.Close() })
		defer stopClose()
	}

	// Participants in a shared turn see the same reply. Only one is billed.
	// A private report of zero is authoritative even if public usage follows.
	var billed *IRUsage
	workerUsage := func(in, out, cc, cr int64) {
		billed = &IRUsage{InputTokens: in, OutputTokens: out, CacheWriteTokens: cc, CacheReadTokens: cr}
	}
	if raw := resp.Header.Get("X-Apiary-Usage"); raw != "" {
		workerUsage(parseUsageFields(raw, ","))
	}

	if isSSE {
		c.readSSE(ctx, to, resp.Body, onParked, workerUsage, onQuota)
	} else {
		raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSSELineBuf+1))
		switch {
		case err != nil:
			c.failedMsg = "upstream connection failed: " + err.Error()
		case len(raw) > maxSSELineBuf:
			c.failedMsg = "upstream JSON response exceeds 32 MiB"
		default:
			feedJSONReply(to, raw, c)
		}
	}
	if ctx.Err() != nil {
		// A disconnected caller must not trigger a synthetic upstream failure.
		return
	}
	// A Chat upstream can send role, usage and [DONE] without ever
	// answering. An explicit stop (including a length limit) still counts.
	if to == provider.ProtocolChat && c.failedMsg == "" && c.stopReason == "" && c.textBuf.Len() == 0 && len(c.toolCalls) == 0 {
		c.failedMsg = "upstream returned an empty reply"
	}
	if billed != nil && !c.hasPublicUsage {
		// Agy speaks Chat but reports uncached SQLite input separately.
		c.inputIncludesCache = to == provider.ProtocolResponses
		c.usage = *billed
	}
	c.finish()
	if billed == nil && c.hasPublicUsage {
		billed = &c.usage
	}
	if billed != nil && onUsage != nil {
		onUsage(billed.InputTokens, billed.OutputTokens, billed.CacheWriteTokens, billed.CacheReadTokens)
	}
}

func (c *irCollector) readSSE(ctx context.Context, to provider.Protocol, body io.ReadCloser, onParked ParkedCallback, onUsage UsageCallback, onQuota QuotaCallback) {
	var curEvent string
	var curData strings.Builder
	flushEvent := func() {
		data := strings.TrimSpace(curData.String())
		ev := curEvent
		curEvent = ""
		curData.Reset()
		if data == "" {
			return
		}
		if data == "[DONE]" {
			if c.failedMsg == "" && to == provider.ProtocolChat {
				c.completed = true
			}
			return
		}
		feedSSEEvent(to, ev, []byte(data), c)
	}

	err := c.scanSSE(ctx, body, func(line string) bool {
		if line == "" {
			flushEvent()
			return c.failedMsg == ""
		}
		if strings.HasPrefix(line, ":") {
			inspectInternalSSEComment(line, onParked, onUsage, onQuota)
			return true
		}
		if after, ok := strings.CutPrefix(line, "event:"); ok {
			curEvent = strings.TrimSpace(after)
		} else if after, ok := strings.CutPrefix(line, "data:"); ok {
			if curData.Len()+len(after) > maxSSELineBuf {
				c.failedMsg = "upstream SSE event exceeds 32 MiB"
				return false
			}
			if curData.Len() > 0 {
				curData.WriteByte('\n')
			}
			curData.WriteString(strings.TrimSpace(after))
		}
		return true
	})
	if ctx.Err() != nil || c.failedMsg != "" {
		return
	}
	if err != nil {
		c.failedMsg = "upstream connection failed: " + err.Error()
		return
	}
	flushEvent()
	if c.failedMsg == "" && !c.completed {
		c.failedMsg = "upstream connection ended prematurely before completion"
	}
}

// Only the reader runs in the background. Heartbeats, callbacks and
// complete translated events all go through a single writer.
func (c *irCollector) scanSSE(ctx context.Context, body io.ReadCloser, consume func(string) bool) error {
	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 64<<10), maxSSELineBuf)
	lines := make(chan string, 1)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		defer close(lines)
		for sc.Scan() {
			select {
			case lines <- sc.Text():
			case <-stop:
				return
			}
		}
	}()
	var heartbeat <-chan time.Time
	if c.stream {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		heartbeat = ticker.C
	}
	quiet := time.NewTimer(streamQuietLimit)
	defer quiet.Stop()
	for {
		select {
		case <-ctx.Done():
			_ = body.Close()
			return ctx.Err()
		case <-quiet.C:
			c.failure = quietStreamError()
			c.failedMsg = c.failure.Message
			_ = body.Close()
			return nil
		case <-heartbeat:
			if _, err := io.WriteString(c.w, ": keepalive\n\n"); err != nil {
				_ = body.Close()
				return err
			}
			if c.flusher != nil {
				c.flusher.Flush()
			}
		case line, ok := <-lines:
			if !ok {
				return sc.Err()
			}
			quiet.Reset(streamQuietLimit)
			if !consume(line) {
				_ = body.Close()
				return nil
			}
		}
	}
}

func inspectInternalSSEComment(line string, onParked ParkedCallback, onUsage UsageCallback, onQuota QuotaCallback) {
	trimmed := strings.TrimSpace(line)
	if after, ok := strings.CutPrefix(trimmed, ": apiary-parked "); ok && onParked != nil {
		inspectParked(after, onParked)
		return
	}
	if after, ok := strings.CutPrefix(trimmed, ": apiary-usage "); ok && onUsage != nil {
		inTok, outTok, ccTok, crTok := parseUsageFields(after, "")
		onUsage(inTok, outTok, ccTok, crTok)
		return
	}
	if after, ok := strings.CutPrefix(trimmed, ": apiary-quota "); ok && onQuota != nil {
		var rep provider.UsageReport
		if json.Unmarshal([]byte(strings.TrimSpace(after)), &rep) == nil {
			onQuota(&rep)
		}
	}
}

func feedSSEEvent(proto provider.Protocol, eventName string, data []byte, c *irCollector) {
	var m map[string]any
	if decodeWire(data, &m) != nil || m == nil {
		return
	}
	typ, _ := m["type"].(string)
	if typ == "" {
		typ = eventName
	}

	switch proto {
	case provider.ProtocolResponses:
		c.feedResponse(typ, m)

	case provider.ProtocolChat:
		c.replyID(m)
		if typ == "error" || m["error"] != nil {
			c.failEvent(m)
			return
		}
		if u, ok := m["usage"].(map[string]any); ok {
			c.chatUsage(u)
		}
		choices, _ := m["choices"].([]any)
		for _, ch := range choices {
			cm, ok := ch.(map[string]any)
			if !ok || !c.acceptChoice(cm["index"]) {
				continue
			}
			if fr, _ := cm["finish_reason"].(string); fr != "" {
				if fr == "error" {
					c.failedMsg = "Upstream chat ended with an error"
					return
				}
				c.stopReason = fr
				c.completed = true
			}
			delta, _ := cm["delta"].(map[string]any)
			if delta == nil {
				continue
			}
			c.chatContent(delta)
			if tcs, ok := delta["tool_calls"].([]any); ok {
				for pos, tc := range tcs {
					tcm, ok := tc.(map[string]any)
					if !ok {
						continue
					}
					idx := pos
					if tcm["index"] != nil {
						if v, err := strconv.Atoi(fmt.Sprint(tcm["index"])); err == nil && v >= 0 {
							idx = v
						}
					}
					key := fmt.Sprintf("idx_%d", idx)
					id, _ := tcm["id"].(string)
					// Repeated IDs continue an existing call. A different
					// explicit ID can start another call in the same slot.
					if prev := c.toolByKey[key]; prev != nil && prev.ID != "" && id != "" && prev.ID != id {
						delete(c.toolByKey, key)
					}
					var name, args string
					if fn, ok := tcm["function"].(map[string]any); ok {
						name, _ = fn["name"].(string)
						args, _ = fn["arguments"].(string)
					}
					c.onToolCall(key, id, name, args)
				}
			}
		}

	case provider.ProtocolMessages:
		switch typ {
		case "message_start":
			if msg, ok := m["message"].(map[string]any); ok {
				c.replyID(msg)
				if u, ok := msg["usage"].(map[string]any); ok {
					c.messagesUsage(u, false)
				}
			}
		case "content_block_start":
			idx := int(jsonInt64(m["index"]))
			cb, _ := m["content_block"].(map[string]any)
			switch cb["type"] {
			case "text":
				v, _ := cb["text"].(string)
				c.onText(v)
			case "thinking", "redacted_thinking":
				c.messagesThinking(cb)
			case "tool_use":
				id, _ := cb["id"].(string)
				name, _ := cb["name"].(string)
				args := ""
				if input, ok := cb["input"].(map[string]any); ok && len(input) > 0 {
					b, _ := json.Marshal(input)
					args = string(b)
				}
				key := fmt.Sprintf("blk_%d", idx)
				c.onToolCall(key, id, name, args)
				c.toolByKey[key].wholeInput = args != ""
			}
		case "content_block_delta":
			idx := int(jsonInt64(m["index"]))
			if delta, ok := m["delta"].(map[string]any); ok {
				switch delta["type"] {
				case "text_delta":
					if txt, _ := delta["text"].(string); txt != "" {
						c.onText(txt)
					}
				case "thinking_delta":
					if txt, _ := delta["thinking"].(string); txt != "" {
						c.onThinking(txt)
					}
				case "signature_delta":
					c.messagesSignature(delta)
				case "input_json_delta":
					// A server_tool_use belongs to the upstream. Only forward
					// input for a client tool that didn't already arrive whole.
					key := fmt.Sprintf("blk_%d", idx)
					if call := c.toolByKey[key]; call != nil && !call.wholeInput {
						if pj, _ := delta["partial_json"].(string); pj != "" {
							c.onToolCall(key, "", "", pj)
						}
					}
				}
			}
		case "content_block_stop":
			key := fmt.Sprintf("blk_%d", jsonInt64(m["index"]))
			if a := c.toolByKey[key]; a != nil && a.item != nil {
				c.endItem(a.item)
			}
		case "message_delta":
			if delta, ok := m["delta"].(map[string]any); ok {
				if sr, _ := delta["stop_reason"].(string); sr != "" {
					c.stopReason = sr
				}
			}
			if u, ok := m["usage"].(map[string]any); ok {
				c.messagesUsage(u, true)
			}
		case "message_stop":
			c.completed = true
		case "error":
			c.failEvent(m)
		}
	}
}

func feedJSONReply(proto provider.Protocol, raw []byte, c *irCollector) {
	var m map[string]any
	if decodeWire(raw, &m) != nil || m == nil {
		c.failedMsg = "invalid upstream JSON response"
		return
	}
	if m["type"] == "error" || m["error"] != nil {
		c.failEvent(m)
		return
	}
	c.replyID(m)
	switch proto {
	case provider.ProtocolResponses:
		c.responseFinal(m)

	case provider.ProtocolChat:
		if choices, ok := m["choices"].([]any); ok && len(choices) > 0 {
			if cm, ok := choices[0].(map[string]any); ok {
				if fr, _ := cm["finish_reason"].(string); fr != "" {
					if fr == "error" {
						c.failedMsg = "Upstream chat ended with an error"
						return
					}
					c.stopReason = fr
				}
				if msg, ok := cm["message"].(map[string]any); ok {
					c.chatContent(msg)
					if tcs, ok := msg["tool_calls"].([]any); ok {
						for i, tc := range tcs {
							if tcm, ok := tc.(map[string]any); ok {
								id, _ := tcm["id"].(string)
								var name, args string
								if fn, ok := tcm["function"].(map[string]any); ok {
									name, _ = fn["name"].(string)
									args, _ = fn["arguments"].(string)
								}
								c.onToolCall(fmt.Sprintf("tc_%d", i), id, name, args)
							}
						}
					}
				}
			}
		}
		if u, ok := m["usage"].(map[string]any); ok {
			c.chatUsage(u)
		}

	case provider.ProtocolMessages:
		if sr, _ := m["stop_reason"].(string); sr != "" {
			c.stopReason = sr
		}
		if content, ok := m["content"].([]any); ok {
			for i, blk := range content {
				bm, ok := blk.(map[string]any)
				if !ok {
					continue
				}
				switch bm["type"] {
				case "thinking", "redacted_thinking":
					c.messagesThinking(bm)
				case "text":
					if txt, _ := bm["text"].(string); txt != "" {
						c.onText(txt)
					}
				case "tool_use":
					id, _ := bm["id"].(string)
					name, _ := bm["name"].(string)
					argsBytes, _ := json.Marshal(bm["input"])
					c.onToolCall(fmt.Sprintf("tu_%d", i), id, name, string(argsBytes))
				}
			}
		}
		if u, ok := m["usage"].(map[string]any); ok {
			c.messagesUsage(u, false)
		}
	}
}

func jsonInt64(v any) int64 {
	switch n := v.(type) {
	case float64:
		return int64(n)
	case int64:
		return n
	case int:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	default:
		return 0
	}
}
