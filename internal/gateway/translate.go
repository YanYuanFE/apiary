package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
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
// When from == to it preserves all native fields and only normalizes `model` when strippedModel differs.
// Returns (outBody, clientWantsStream, error).
func TranslateRequestBody(from, to provider.Protocol, body []byte, strippedModel string) ([]byte, bool, error) {
	var hdr struct {
		Model  string `json:"model"`
		Stream bool   `json:"stream"`
	}
	_ = json.Unmarshal(body, &hdr)

	if from == to {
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
	clientStream := ir.Stream
	if strippedModel != "" {
		ir.Model = strippedModel
	}
	// Always stream upstream on cross-protocol translation (same as Magpie's translate()).
	ir.Stream = true
	encoded, err := EncodeIRRequest(to, ir)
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
	ID   string
	Name string
	Args strings.Builder
}

// irCollector accumulates canonical events for non-streaming responses or emits live SSE for streaming.
type irCollector struct {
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

	textBuf    strings.Builder
	thinkBuf   strings.Builder
	toolCalls  []*irToolCallAcc
	toolByKey  map[string]*irToolCallAcc
	toolBlock  map[string]int // call key -> anthropic content block index
	stopReason string
	usage      IRUsage
	completed  bool
	failedMsg  string
	finished   bool
}

func newIRCollector(from provider.Protocol, model string, stream bool, w http.ResponseWriter) *irCollector {
	flusher, _ := w.(http.Flusher)
	now := time.Now().Unix()
	return &irCollector{
		from:         from,
		model:        model,
		stream:       stream,
		w:            w,
		flusher:      flusher,
		id:           fmt.Sprintf("apiary_%d", time.Now().UnixNano()),
		created:      now,
		textBlockIdx: -1,
		toolByKey:    make(map[string]*irToolCallAcc),
		toolBlock:    make(map[string]int),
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
				"id":      c.id,
				"type":    "message",
				"role":    "assistant",
				"model":   c.model,
				"content": []any{},
				"usage": map[string]any{
					"input_tokens":  c.usage.InputTokens,
					"output_tokens": 0,
				},
			},
		})
	case provider.ProtocolResponses:
		c.writeSSE("response.created", map[string]any{
			"type": "response.created",
			"response": map[string]any{
				"id":     c.id,
				"object": "response",
				"status": "in_progress",
				"model":  c.model,
				"output": []any{},
			},
		})
	}
}

func (c *irCollector) onThinking(delta string) {
	if delta == "" {
		return
	}
	c.thinkBuf.WriteString(delta)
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
				"content_block": map[string]any{"type": "thinking", "thinking": ""},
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
	case provider.ProtocolResponses:
		c.writeSSE("response.reasoning_summary_text.delta", map[string]any{
			"type":  "response.reasoning_summary_text.delta",
			"delta": delta,
		})
	}
}

func (c *irCollector) onText(delta string) {
	if delta == "" {
		return
	}
	c.textBuf.WriteString(delta)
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
	case provider.ProtocolResponses:
		c.writeSSE("response.output_text.delta", map[string]any{
			"type":  "response.output_text.delta",
			"delta": delta,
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
		if id == "" {
			id = fmt.Sprintf("call_%d", len(c.toolCalls)+1)
		}
		acc = &irToolCallAcc{ID: id, Name: name}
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
	if !c.stream {
		return
	}
	c.ensureStarted()
	switch c.from {
	case provider.ProtocolMessages:
		blockIdx, opened := c.toolBlock[key]
		if !opened {
			c.closeThinkingBlock()
			c.closeTextBlock()
			blockIdx = c.nextBlockIdx
			c.nextBlockIdx++
			c.toolBlock[key] = blockIdx
			c.writeSSE("content_block_start", map[string]any{
				"type":  "content_block_start",
				"index": blockIdx,
				"content_block": map[string]any{
					"type":  "tool_use",
					"id":    acc.ID,
					"name":  acc.Name,
					"input": map[string]any{},
				},
			})
		}
		if argsDelta != "" {
			c.writeSSE("content_block_delta", map[string]any{
				"type":  "content_block_delta",
				"index": blockIdx,
				"delta": map[string]any{"type": "input_json_delta", "partial_json": argsDelta},
			})
		}
	case provider.ProtocolChat:
		tcIdx := 0
		for i, t := range c.toolCalls {
			if t == acc {
				tcIdx = i
				break
			}
		}
		fn := map[string]any{}
		if !exists && acc.Name != "" {
			fn["name"] = acc.Name
		}
		if argsDelta != "" {
			fn["arguments"] = argsDelta
		}
		tc := map[string]any{"index": tcIdx, "function": fn}
		if !exists {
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
	case provider.ProtocolResponses:
		if !exists {
			c.writeSSE("response.output_item.added", map[string]any{
				"type": "response.output_item.added",
				"item": map[string]any{
					"type":      "function_call",
					"id":        acc.ID,
					"call_id":   acc.ID,
					"name":      acc.Name,
					"arguments": "",
				},
			})
		}
		if argsDelta != "" {
			c.writeSSE("response.function_call_arguments.delta", map[string]any{
				"type":    "response.function_call_arguments.delta",
				"item_id": acc.ID,
				"delta":   argsDelta,
			})
		}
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

func (c *irCollector) finish() {
	if c.finished {
		return
	}
	c.finished = true
	if c.failedMsg != "" {
		c.writeFailure(c.failedMsg)
		return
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
		for _, idx := range c.toolBlock {
			c.writeSSE("content_block_stop", map[string]any{"type": "content_block_stop", "index": idx})
		}
		anthStop := "end_turn"
		if stop == "tool_calls" || stop == "tool_use" || len(c.toolCalls) > 0 {
			anthStop = "tool_use"
		} else if stop == "length" || stop == "max_tokens" {
			anthStop = "max_tokens"
		}
		c.writeSSE("message_delta", map[string]any{
			"type":  "message_delta",
			"delta": map[string]any{"stop_reason": anthStop, "stop_sequence": nil},
			"usage": map[string]any{
				"input_tokens":               c.usage.InputTokens,
				"output_tokens":              c.usage.OutputTokens,
				"cache_read_input_tokens":    c.usage.CacheReadTokens,
				"cache_creation_input_tokens": c.usage.CacheWriteTokens,
			},
		})
		c.writeSSE("message_stop", map[string]any{"type": "message_stop"})

	case provider.ProtocolChat:
		chatStop := "stop"
		if stop == "tool_calls" || stop == "tool_use" || len(c.toolCalls) > 0 {
			chatStop = "tool_calls"
		} else if stop == "length" || stop == "max_tokens" {
			chatStop = "length"
		}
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
			"usage": map[string]any{
				"prompt_tokens":     c.usage.InputTokens,
				"completion_tokens": c.usage.OutputTokens,
				"total_tokens":      c.usage.InputTokens + c.usage.OutputTokens,
			},
		})
		_, _ = c.w.Write([]byte("data: [DONE]\n\n"))
		if c.flusher != nil {
			c.flusher.Flush()
		}

	case provider.ProtocolResponses:
		c.writeSSE("response.completed", map[string]any{
			"type":     "response.completed",
			"response": c.buildResponsesObject(),
		})
	}
}

func (c *irCollector) writeNonStreamingJSON(stop string) {
	c.w.Header().Set("Content-Type", "application/json")
	c.w.WriteHeader(http.StatusOK)
	switch c.from {
	case provider.ProtocolMessages:
		var content []map[string]any
		if c.thinkBuf.Len() > 0 {
			content = append(content, map[string]any{"type": "thinking", "thinking": c.thinkBuf.String()})
		}
		if c.textBuf.Len() > 0 {
			content = append(content, map[string]any{"type": "text", "text": c.textBuf.String()})
		}
		for _, tc := range c.toolCalls {
			var inp any
			if json.Unmarshal([]byte(tc.Args.String()), &inp) != nil || inp == nil {
				inp = map[string]any{}
			}
			content = append(content, map[string]any{
				"type":  "tool_use",
				"id":    tc.ID,
				"name":  tc.Name,
				"input": inp,
			})
		}
		anthStop := "end_turn"
		if stop == "tool_calls" || stop == "tool_use" || len(c.toolCalls) > 0 {
			anthStop = "tool_use"
		} else if stop == "length" || stop == "max_tokens" {
			anthStop = "max_tokens"
		}
		_ = json.NewEncoder(c.w).Encode(map[string]any{
			"id":          c.id,
			"type":        "message",
			"role":        "assistant",
			"model":       c.model,
			"content":     content,
			"stop_reason": anthStop,
			"usage": map[string]any{
				"input_tokens":                c.usage.InputTokens,
				"output_tokens":               c.usage.OutputTokens,
				"cache_read_input_tokens":     c.usage.CacheReadTokens,
				"cache_creation_input_tokens": c.usage.CacheWriteTokens,
			},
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
		chatStop := "stop"
		if stop == "tool_calls" || stop == "tool_use" || len(c.toolCalls) > 0 {
			chatStop = "tool_calls"
		} else if stop == "length" || stop == "max_tokens" {
			chatStop = "length"
		}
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
			"usage": map[string]any{
				"prompt_tokens":     c.usage.InputTokens,
				"completion_tokens": c.usage.OutputTokens,
				"total_tokens":      c.usage.InputTokens + c.usage.OutputTokens,
			},
		})

	case provider.ProtocolResponses:
		_ = json.NewEncoder(c.w).Encode(c.buildResponsesObject())
	}
}

func (c *irCollector) buildResponsesObject() map[string]any {
	var output []map[string]any
	if c.thinkBuf.Len() > 0 {
		output = append(output, map[string]any{
			"type":    "reasoning",
			"id":      c.id + "_rs",
			"summary": []map[string]any{{"type": "summary_text", "text": c.thinkBuf.String()}},
		})
	}
	if c.textBuf.Len() > 0 {
		output = append(output, map[string]any{
			"type":   "message",
			"id":     c.id + "_msg",
			"role":   "assistant",
			"status": "completed",
			"content": []map[string]any{{
				"type": "output_text",
				"text": c.textBuf.String(),
			}},
		})
	}
	for _, tc := range c.toolCalls {
		args := tc.Args.String()
		if strings.TrimSpace(args) == "" {
			args = "{}"
		}
		output = append(output, map[string]any{
			"type":      "function_call",
			"id":        tc.ID,
			"call_id":   tc.ID,
			"name":      tc.Name,
			"arguments": args,
		})
	}
	return map[string]any{
		"id":          c.id,
		"object":      "response",
		"status":      "completed",
		"model":       c.model,
		"output":      output,
		"output_text": c.textBuf.String(),
		"usage": map[string]any{
			"input_tokens":  c.usage.InputTokens,
			"output_tokens": c.usage.OutputTokens,
			"total_tokens":  c.usage.InputTokens + c.usage.OutputTokens,
		},
	}
}

func (c *irCollector) writeFailure(msg string) {
	if !c.stream {
		st := classifyStreamFailureStatus("", msg)
		errType := "api_error"
		errCode := "upstream_stream_failed"
		if st == http.StatusBadRequest {
			errType = "invalid_request_error"
			errCode = "invalid_request_error"
		} else if st == 529 {
			errType = "overloaded_error"
			errCode = "server_is_overloaded"
		}
		writeErr(c.w, st, errType, errCode, msg)
		return
	}
	switch c.from {
	case provider.ProtocolMessages:
		c.writeSSE("error", map[string]any{
			"type": "error",
			"error": map[string]any{
				"type":    "api_error",
				"message": msg,
			},
		})
	case provider.ProtocolResponses:
		c.writeSSE("response.failed", map[string]any{
			"type": "response.failed",
			"response": map[string]any{
				"id":     c.id,
				"object": "response",
				"status": "failed",
				"model":  c.model,
				"error": map[string]any{
					"code":    "upstream_stream_failed",
					"message": msg,
				},
			},
		})
	default:
		c.writeData(map[string]any{
			"error": map[string]any{
				"type":    "api_error",
				"code":    "upstream_stream_failed",
				"message": msg,
			},
		})
	}
}

func (c *irCollector) writeSSE(event string, payload any) {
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
	c := newIRCollector(from, model, clientStream, w)
	if clientStream {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(resp.StatusCode)
	}

	stopClose := context.AfterFunc(ctx, func() { _ = resp.Body.Close() })
	defer stopClose()

	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if !strings.Contains(ct, "text/event-stream") {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
		feedJSONReply(to, raw, c)
		c.finish()
		if onUsage != nil && (c.usage.InputTokens > 0 || c.usage.OutputTokens > 0) {
			onUsage(c.usage.InputTokens, c.usage.OutputTokens, c.usage.CacheWriteTokens, c.usage.CacheReadTokens)
		}
		return
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 4<<20)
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
			if c.failedMsg == "" {
				c.completed = true
			}
			return
		}
		feedSSEEvent(to, ev, []byte(data), c)
	}

	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			flushEvent()
			continue
		}
		if strings.HasPrefix(line, ":") {
			inspectInternalSSEComment(line, onParked, onUsage, onQuota)
			continue
		}
		if after, ok := strings.CutPrefix(line, "event:"); ok {
			curEvent = strings.TrimSpace(after)
		} else if after, ok := strings.CutPrefix(line, "data:"); ok {
			if curData.Len() > 0 {
				curData.WriteByte('\n')
			}
			curData.WriteString(strings.TrimSpace(after))
		}
	}
	flushEvent()
	if ctx.Err() != nil {
		// Caller disconnected/cancelled: do not synthesize a 502 upstream failure or penalize healthy accounts.
		return
	}
	if err := scanner.Err(); err != nil && c.failedMsg == "" {
		c.failedMsg = "upstream stream severed: " + err.Error()
	}
	if c.failedMsg == "" && !c.completed {
		c.failedMsg = "upstream stream ended prematurely before completion"
	}
	c.finish()
	if onUsage != nil && (c.usage.InputTokens > 0 || c.usage.OutputTokens > 0) {
		onUsage(c.usage.InputTokens, c.usage.OutputTokens, c.usage.CacheWriteTokens, c.usage.CacheReadTokens)
	}
}

func inspectInternalSSEComment(line string, onParked ParkedCallback, onUsage UsageCallback, onQuota QuotaCallback) {
	trimmed := strings.TrimSpace(line)
	if after, ok := strings.CutPrefix(trimmed, ": apiary-parked "); ok && onParked != nil {
		var cid, sid string
		for _, part := range strings.Fields(after) {
			if v, ok := strings.CutPrefix(part, "call_id="); ok {
				cid = v
			} else if v, ok := strings.CutPrefix(part, "session_id="); ok {
				sid = v
			}
		}
		if cid != "" {
			for _, single := range strings.Split(cid, ",") {
				if single = strings.TrimSpace(single); single != "" {
					onParked(single, sid)
				}
			}
		}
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
	if json.Unmarshal(data, &m) != nil || m == nil {
		return
	}
	typ, _ := m["type"].(string)
	if typ == "" {
		typ = eventName
	}

	switch proto {
	case provider.ProtocolResponses:
		switch typ {
		case "response.output_text.delta":
			if d, _ := m["delta"].(string); d != "" {
				c.onText(d)
			}
		case "response.reasoning_summary_text.delta", "response.reasoning_text.delta":
			if d, _ := m["delta"].(string); d != "" {
				c.onThinking(d)
			}
		case "response.output_item.added":
			if item, ok := m["item"].(map[string]any); ok && item["type"] == "function_call" {
				key, _ := item["id"].(string)
				cid, _ := item["call_id"].(string)
				if key == "" {
					key = cid
				}
				if cid == "" {
					cid = key
				}
				name, _ := item["name"].(string)
				args, _ := item["arguments"].(string)
				c.onToolCall(key, cid, name, args)
			}
		case "response.function_call_arguments.delta":
			key, _ := m["item_id"].(string)
			d, _ := m["delta"].(string)
			if key != "" && d != "" {
				c.onToolCall(key, "", "", d)
			}
		case "response.completed":
			c.completed = true
			if resp, ok := m["response"].(map[string]any); ok {
				if st, _ := resp["status"].(string); st == "failed" {
					c.completed = false
					c.failedMsg = extractNestedErrMsg(resp["error"], "upstream response failed")
				}
				if u, ok := resp["usage"].(map[string]any); ok {
					c.usage.InputTokens = jsonInt64(u["input_tokens"])
					c.usage.OutputTokens = jsonInt64(u["output_tokens"])
					if det, ok := u["input_tokens_details"].(map[string]any); ok {
						c.usage.CacheReadTokens = jsonInt64(det["cached_tokens"])
					}
				}
			}
		case "response.incomplete":
			c.completed = true
			c.stopReason = "length"
		case "response.failed", "error":
			msg := extractNestedErrMsg(m["error"], "")
			if msg == "" {
				if resp, ok := m["response"].(map[string]any); ok {
					msg = extractNestedErrMsg(resp["error"], "")
				}
			}
			if msg == "" {
				msg = "upstream response failed"
			}
			c.failedMsg = msg
		}

	case provider.ProtocolChat:
		if errObj, hasErr := m["error"]; hasErr && errObj != nil {
			c.failedMsg = extractNestedErrMsg(errObj, "upstream chat stream failed")
			return
		}
		if u, ok := m["usage"].(map[string]any); ok {
			c.usage.InputTokens = jsonInt64(u["prompt_tokens"])
			c.usage.OutputTokens = jsonInt64(u["completion_tokens"])
			if det, ok := u["prompt_tokens_details"].(map[string]any); ok {
				c.usage.CacheReadTokens = jsonInt64(det["cached_tokens"])
			}
		}
		choices, _ := m["choices"].([]any)
		for _, ch := range choices {
			cm, ok := ch.(map[string]any)
			if !ok {
				continue
			}
			if fr, _ := cm["finish_reason"].(string); fr != "" {
				c.stopReason = fr
				c.completed = true
			}
			delta, _ := cm["delta"].(map[string]any)
			if delta == nil {
				continue
			}
			if rc, _ := delta["reasoning_content"].(string); rc != "" {
				c.onThinking(rc)
			}
			if txt, _ := delta["content"].(string); txt != "" {
				c.onText(txt)
			}
			if tcs, ok := delta["tool_calls"].([]any); ok {
				for _, tc := range tcs {
					tcm, ok := tc.(map[string]any)
					if !ok {
						continue
					}
					idx := int(jsonInt64(tcm["index"]))
					key := fmt.Sprintf("idx_%d", idx)
					id, _ := tcm["id"].(string)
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
				if u, ok := msg["usage"].(map[string]any); ok {
					c.usage.InputTokens = jsonInt64(u["input_tokens"])
					c.usage.CacheReadTokens = jsonInt64(u["cache_read_input_tokens"])
					c.usage.CacheWriteTokens = jsonInt64(u["cache_creation_input_tokens"])
				}
			}
		case "content_block_start":
			idx := int(jsonInt64(m["index"]))
			if cb, ok := m["content_block"].(map[string]any); ok && cb["type"] == "tool_use" {
				id, _ := cb["id"].(string)
				name, _ := cb["name"].(string)
				c.onToolCall(fmt.Sprintf("blk_%d", idx), id, name, "")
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
				case "input_json_delta":
					if pj, _ := delta["partial_json"].(string); pj != "" {
						c.onToolCall(fmt.Sprintf("blk_%d", idx), "", "", pj)
					}
				}
			}
		case "message_delta":
			if delta, ok := m["delta"].(map[string]any); ok {
				if sr, _ := delta["stop_reason"].(string); sr != "" {
					c.stopReason = sr
				}
			}
			if u, ok := m["usage"].(map[string]any); ok {
				if out := jsonInt64(u["output_tokens"]); out > 0 {
					c.usage.OutputTokens = out
				}
			}
		case "message_stop":
			c.completed = true
		case "error":
			c.failedMsg = extractNestedErrMsg(m["error"], "upstream anthropic stream failed")
		}
	}
}

func extractNestedErrMsg(v any, fallback string) string {
	switch e := v.(type) {
	case string:
		if strings.TrimSpace(e) != "" {
			return strings.TrimSpace(e)
		}
	case map[string]any:
		if msg, _ := e["message"].(string); strings.TrimSpace(msg) != "" {
			return strings.TrimSpace(msg)
		}
	}
	return fallback
}

func feedJSONReply(proto provider.Protocol, raw []byte, c *irCollector) {
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil || m == nil {
		return
	}
	switch proto {
	case provider.ProtocolResponses:
		if out, ok := m["output"].([]any); ok {
			for _, item := range out {
				im, ok := item.(map[string]any)
				if !ok {
					continue
				}
				switch im["type"] {
				case "reasoning":
					if sum, ok := im["summary"].([]any); ok {
						for _, s := range sum {
							if sm, ok := s.(map[string]any); ok {
								if txt, _ := sm["text"].(string); txt != "" {
									c.onThinking(txt)
								}
							}
						}
					}
				case "message":
					if parts, ok := im["content"].([]any); ok {
						for _, p := range parts {
							if pm, ok := p.(map[string]any); ok {
								if txt, _ := pm["text"].(string); txt != "" {
									c.onText(txt)
								}
							}
						}
					}
				case "function_call":
					cid, _ := im["call_id"].(string)
					if cid == "" {
						cid, _ = im["id"].(string)
					}
					name, _ := im["name"].(string)
					args, _ := im["arguments"].(string)
					c.onToolCall(cid, cid, name, args)
				}
			}
		}
		if u, ok := m["usage"].(map[string]any); ok {
			c.usage.InputTokens = jsonInt64(u["input_tokens"])
			c.usage.OutputTokens = jsonInt64(u["output_tokens"])
		}

	case provider.ProtocolChat:
		if choices, ok := m["choices"].([]any); ok && len(choices) > 0 {
			if cm, ok := choices[0].(map[string]any); ok {
				if fr, _ := cm["finish_reason"].(string); fr != "" {
					c.stopReason = fr
				}
				if msg, ok := cm["message"].(map[string]any); ok {
					if rc, _ := msg["reasoning_content"].(string); rc != "" {
						c.onThinking(rc)
					}
					if txt, _ := msg["content"].(string); txt != "" {
						c.onText(txt)
					}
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
			c.usage.InputTokens = jsonInt64(u["prompt_tokens"])
			c.usage.OutputTokens = jsonInt64(u["completion_tokens"])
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
				case "thinking":
					if txt, _ := bm["thinking"].(string); txt != "" {
						c.onThinking(txt)
					}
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
			c.usage.InputTokens = jsonInt64(u["input_tokens"])
			c.usage.OutputTokens = jsonInt64(u["output_tokens"])
			c.usage.CacheReadTokens = jsonInt64(u["cache_read_input_tokens"])
			c.usage.CacheWriteTokens = jsonInt64(u["cache_creation_input_tokens"])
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
