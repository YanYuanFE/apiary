package provider

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// EmptyCompletion requires explicit empty output and zero usage. Missing
// usage and incomplete replies are both valid, as is restored streamed text.
func EmptyCompletion(raw []byte) bool {
	var r struct {
		Status string
		Text   string `json:"output_text"`
		Output json.RawMessage
		Usage  map[string]json.RawMessage
	}
	if json.Unmarshal(raw, &r) != nil || r.Status == "incomplete" || r.Text != "" || r.Usage == nil || len(r.Output) == 0 {
		return false
	}
	var items []json.RawMessage
	if json.Unmarshal(r.Output, &items) != nil || len(items) > 0 {
		return false
	}
	for _, k := range []string{"input_tokens", "output_tokens", "total_tokens", "cached_tokens", "reasoning_tokens"} {
		if v := r.Usage[k]; len(v) > 0 && string(v) != "0" && string(v) != "null" {
			return false
		}
	}
	return true
}

// AnnotateResponse accepts a whole reply or an event carrying a message
// or content part. Preserve tool payloads, numeric precision and citations.
func AnnotateResponse(raw []byte) []byte {
	if !bytes.Contains(raw, []byte(`"output_text"`)) {
		return raw
	}
	var m map[string]any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if d.Decode(&m) != nil {
		return raw
	}
	changed := false
	part := func(v any) {
		p, _ := v.(map[string]any)
		if p["type"] == "output_text" {
			if _, ok := p["annotations"].([]any); !ok {
				p["annotations"] = []any{}
				changed = true
			}
		}
	}
	item := func(v any) {
		i, _ := v.(map[string]any)
		if i["type"] != "message" {
			return
		}
		parts, _ := i["content"].([]any)
		for _, p := range parts {
			part(p)
		}
	}
	item(m["item"])
	part(m["part"])
	r, ok := m["response"].(map[string]any)
	if !ok {
		r = m
	}
	items, _ := r["output"].([]any)
	for _, i := range items {
		item(i)
	}
	if changed {
		if b, err := json.Marshal(m); err == nil {
			return b
		}
	}
	return raw
}

// ChatFinishReason maps Messages and Chat stop reasons into the OpenAI
// vocabulary. Truncation and refusal take precedence over partial tool calls.
func ChatFinishReason(stop string, tools bool) string {
	switch stop {
	case "max_tokens", "model_context_window_exceeded", "length":
		return "length"
	case "refusal", "content_filter", "sensitive":
		return "content_filter"
	case "tool_use", "tool_calls", "function_call":
		return "tool_calls"
	}
	if tools {
		return "tool_calls"
	}
	return "stop"
}

// ResponseStatus supplies the same terminal status and details for both
// buffered Responses objects and their final streaming event.
func ResponseStatus(stop string) (string, map[string]string) {
	switch ChatFinishReason(stop, false) {
	case "length":
		return "incomplete", map[string]string{"reason": "max_output_tokens"}
	case "content_filter":
		return "incomplete", map[string]string{"reason": "content_filter"}
	}
	return "completed", nil
}

// ResponseTerminal is shared by both ends of a Responses stream. In particular
// a cancellation ends a turn without a subsequent failure or completion.
func ResponseTerminal(kind string) bool {
	switch kind {
	case "response.completed", "response.incomplete", "response.cancelled", "response.failed", "response.done", "error":
		return true
	}
	return false
}

// StreamFailed accepts both a top-level error and an error embedded in a
// terminal response, even when its event name claims success.
func StreamFailed(kind string, top json.RawMessage, status string, nested json.RawMessage) bool {
	return kind == "response.failed" || kind == "error" || status == "failed" ||
		len(top) > 0 && string(top) != "null" || len(nested) > 0 && string(nested) != "null"
}

// ResponseIdentity is the common metadata on Responses events.
type ResponseIdentity struct {
	ID      string  `json:"id"`
	Model   string  `json:"model"`
	Created float64 `json:"created_at"`
}

// ResponseTail remembers the next sequence number for a synthetic terminal.
type ResponseTail struct {
	ResponseIdentity
	Next int64
}

func (t *ResponseTail) Observe(seq *int64, meta ResponseIdentity) {
	if seq != nil {
		t.Next = max(t.Next, *seq+1)
	}
	if meta.ID != "" {
		t.ID = meta.ID
	}
	if meta.Model != "" {
		t.Model = meta.Model
	}
	if meta.Created > 0 {
		t.Created = meta.Created
	}
}

func (t ResponseIdentity) Failure(err StreamError) map[string]any {
	if (err.inferredCode || err.Code == "") && !IsPolicyRefusal(err.Code, err.Type, err.Message) {
		err.Code = responsesCodeFor(err.Status, err.Message)
		if err.Type == "api_error" && err.Status == 400 {
			err.Type = "invalid_request_error"
		}
		if err.Type == "api_error" && err.Status == 429 {
			err.Type = "rate_limit_error"
		}
	}
	if t.ID == "" {
		t.ID = "resp_" + uuid.NewString()
	}
	if t.Created <= 0 {
		t.Created = float64(time.Now().Unix())
	}
	return map[string]any{
		"id": t.ID, "object": "response", "created_at": t.Created, "model": t.Model,
		"output": []any{}, "parallel_tool_calls": true, "tool_choice": "auto", "tools": []any{},
		"status": "failed", "error": err,
	}
}

func (t ResponseTail) Cut() []byte {
	return t.FailureEvent(StreamError{Type: "api_error", Code: "upstream_stream_incomplete", Message: "upstream stream ended before sending a terminal event"})
}

func (t ResponseTail) FailureEvent(err StreamError) []byte {
	data, _ := json.Marshal(map[string]any{"type": "response.failed", "sequence_number": t.Next, "response": t.Failure(err)})
	return data
}

// ReplayResponse emits a whole Responses JSON reply in wire order. Keep
// output items as raw JSON to preserve tool arguments and numeric precision.
// Invalid or truncated bodies emit nothing so the caller can report a cut.
func ReplayResponse(raw []byte, emit func(kind string, data []byte) bool) {
	var reply struct {
		Object, ID, Type string
		Status, Error    json.RawMessage
		Output           []json.RawMessage
	}
	if json.Unmarshal(raw, &reply) != nil {
		return
	}
	if reply.Object != "response" || reply.ID == "" || reply.Type == "error" || reply.Type == "response.failed" {
		// An error body can also arrive under HTTP 200. In particular a
		// policy refusal must never become a retryable transport error.
		if e := WholeResponseError(raw); e != nil {
			// Preserve evidence of output or billable tokens on an error
			// without an id. A replay decision must see the same progress.
			e.NoRetry = e.NoRetry || ResponseStarted(raw)
			var fields struct {
				Output, Usage json.RawMessage
				Text          json.RawMessage `json:"output_text"`
				Response      struct{ Usage json.RawMessage }
			}
			_ = json.Unmarshal(raw, &fields)
			if len(fields.Response.Usage) > 0 {
				fields.Usage = fields.Response.Usage
			}
			event := map[string]any{"type": "error", "error": e}
			for name, v := range map[string]json.RawMessage{"usage": fields.Usage, "output_text": fields.Text, "output": fields.Output} {
				if len(v) > 0 {
					event[name] = v
				}
			}
			data, _ := json.Marshal(event)
			emit("error", data)
		}
		return
	}
	var status string
	_ = json.Unmarshal(reply.Status, &status)
	kind := "response.completed"
	switch {
	case StreamFailed("", nil, status, reply.Error):
		kind = "response.failed"
	case status == "incomplete", status == "cancelled":
		kind = "response." + status
	case status != "" && status != "completed":
		return
	}
	event := func(name string, seq int) bool {
		data, _ := json.Marshal(map[string]any{"type": name, "sequence_number": seq, "response": json.RawMessage(raw)})
		return emit(name, data)
	}
	if !event("response.created", 0) {
		return
	}
	for i, item := range reply.Output {
		const name = "response.output_item.done"
		data, _ := json.Marshal(map[string]any{"type": name, "sequence_number": i + 1, "output_index": i, "item": item})
		if !emit(name, data) {
			return
		}
	}
	event(kind, len(reply.Output)+1)
}

// ResponseUsage returns the inclusive OpenAI input count. The gateway
// separates read and write tokens exactly once before recording the turn.
func ResponseUsage(data []byte) (input, output, write, read int64) {
	type usage struct {
		Input   int64 `json:"input_tokens"`
		Output  int64 `json:"output_tokens"`
		Details struct {
			Read  int64 `json:"cached_tokens"`
			Write int64 `json:"cache_write_tokens"`
		} `json:"input_tokens_details"`
	}
	var env struct {
		Usage    usage
		Response struct{ Usage usage }
	}
	if json.Unmarshal(data, &env) != nil {
		return
	}
	u := env.Response.Usage
	if u == (usage{}) {
		u = env.Usage
	}
	return u.Input, u.Output, u.Details.Write, u.Details.Read
}
