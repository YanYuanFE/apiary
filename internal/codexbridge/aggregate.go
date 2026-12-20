package codexbridge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/google/uuid"
)

// Codex may omit streamed items from the terminal response. Indices, not
// arrival order, define the order of parallel tool calls.
type streamedOutput struct {
	items map[int]json.RawMessage
	text  strings.Builder
}

type responseEvent struct {
	Sequence           *int64 `json:"sequence_number"`
	name, data         string
	failed, incomplete bool
	Type               string
	Error              json.RawMessage
	Response           json.RawMessage
	Item               json.RawMessage
	OutputIndex        *int `json:"output_index"`
	Delta              string
	Text               string
	Refusal            string
	Part               provider.ResponsePart
}

// Errors and EOF can arrive after progress, with no usage of their own.
// Keep cumulative counts (never sum snapshots) until the turn is finished.
type responseProgress struct {
	started         bool
	in, out, cc, cr int64
}

func (p *responseProgress) observeEnvelope(raw []byte) {
	p.started = p.started || provider.ResponseStarted(raw)
	if !bytes.Contains(raw, []byte(`"usage"`)) {
		return
	}
	var event struct{ Response json.RawMessage }
	_ = json.Unmarshal(raw, &event)
	in, out, cc, cr := provider.ResponseUsage(event.Response)
	if in == 0 && out == 0 && cc == 0 && cr == 0 {
		in, out, cc, cr = provider.ResponseUsage(raw)
	}
	p.in, p.out, p.cc, p.cr = max(p.in, in), max(p.out, out), max(p.cc, cc), max(p.cr, cr)
}

func (p *responseProgress) observe(e responseEvent) {
	if e.failed || len(e.Response) > 0 || strings.Contains(e.data, `"usage"`) {
		p.observeEnvelope([]byte(e.data))
	}
	if p.started {
		return
	}
	switch e.Type {
	case "response.output_text.delta":
		p.started = strings.TrimSpace(e.Delta) != ""
	case "response.refusal.delta":
		p.started = e.Delta != ""
	case "response.output_text.done":
		p.started = strings.TrimSpace(e.Text) != "" || e.Refusal != ""
	case "response.refusal.done":
		p.started = e.Text != "" || e.Refusal != ""
	case "response.content_part.added", "response.content_part.done":
		p.started = e.Part.HasOutput()
	case "response.function_call_arguments.delta", "response.function_call_arguments.done",
		"response.custom_tool_call_input.delta", "response.custom_tool_call_input.done":
		p.started = true
	case "response.output_item.added", "response.output_item.done":
		var item provider.ResponseOutputItem
		p.started = json.Unmarshal(e.Item, &item) != nil || item.HasOutput()
	}
}

func (p responseProgress) writeUsageComment(w http.ResponseWriter) {
	if p.in > 0 || p.out > 0 || p.cc > 0 || p.cr > 0 {
		_, _ = fmt.Fprintf(w, ": apiary-usage in=%d out=%d cc=%d cr=%d\n\n", p.in, p.out, p.cc, p.cr)
	}
}

func (p responseProgress) writeHeaders(w http.ResponseWriter) {
	if p.started {
		w.Header().Set("X-Apiary-No-Retry", "1")
	}
	if p.in > 0 || p.out > 0 || p.cc > 0 || p.cr > 0 {
		w.Header().Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=%d,cr=%d", p.in, p.out, p.cc, p.cr))
	}
}

// Both unary compaction and generation consume the entire upstream stream.
func collectTerminal(ctx context.Context, body io.Reader, w http.ResponseWriter, prepared ...*preparedResponses) responseEvent {
	var terminal responseEvent
	var progress responseProgress
	readResponseEvents(ctx, body, &provider.ResponseTail{}, func(e responseEvent) bool {
		e.observeModel(prepared)
		e.restoreToolNames(prepared)
		progress.observe(e)
		if e.Type == "codex.rate_limits" {
			if q := ParseCodexRateLimitEvent([]byte(e.data), time.Now().UTC()); q != nil {
				if qb, err := json.Marshal(q); err == nil {
					w.Header().Set("X-Apiary-Quota", string(qb))
				}
			}
		}
		if e.failed || provider.ResponseTerminal(e.Type) {
			terminal = e
			return false
		}
		return true
	})
	progress.writeHeaders(w)
	return terminal
}

// A rejected reasoning item can surface as a failed event under HTTP 200,
// even after response.created. Only inspect a bounded prelude. Hand every
// byte back to the ordinary decoder unless we retry the request.
func rejectedHistoryPrelude(ctx context.Context, resp *http.Response) bool {
	const maxPrelude = 1 << 20
	var prefix bytes.Buffer
	var rejected bool
	r := io.TeeReader(io.LimitReader(resp.Body, maxPrelude+1), &prefix)
	readResponseEvents(ctx, r, &provider.ResponseTail{}, func(e responseEvent) bool {
		if provider.ResponseStarted([]byte(e.data)) {
			return false
		}
		if e.failed {
			rejected = provider.RejectedHistory(provider.DecodeStreamError([]byte(e.data)))
			return false
		}
		switch e.Type {
		case "codex.response.metadata", "codex.rate_limits", "response.metadata", "keepalive", "response.created", "response.in_progress", "response.queued":
			return true
		case "response.output_item.added", "response.output_item.done":
			var item provider.ResponseOutputItem
			return json.Unmarshal(e.Item, &item) == nil && item.BlankMessage() &&
				(e.Type == "response.output_item.added" || len(item.Content) > 0)
		case "response.output_text.delta":
			return strings.TrimSpace(e.Delta) == ""
		case "response.output_text.done":
			return strings.TrimSpace(e.Text) == "" && e.Refusal == ""
		case "response.content_part.added", "response.content_part.done":
			return (e.Part.Type == "output_text" || e.Part.Type == "text") && !e.Part.HasOutput()
		default:
			return false
		}
	})
	resp.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(&prefix, resp.Body), resp.Body}
	return rejected && prefix.Len() <= maxPrelude && ctx.Err() == nil
}

// Decode the same wire events for streaming and buffered callers. Restore
// omitted output before caching a reply, preserving unrelated envelope fields.
func readResponseEvents(ctx context.Context, r io.Reader, tail *provider.ResponseTail, visit func(responseEvent) bool) {
	var output streamedOutput
	deliver := func(name, data string) bool {
		if ctx.Err() != nil {
			return false
		}
		ev := responseEvent{name: name, data: data}
		ev.decode(&output, tail)
		if ev.Type == "" {
			return true
		}
		return visit(ev) && !ev.failed && !provider.ResponseTerminal(ev.Type)
	}

	// Some upstream HTTP routes return a whole response despite stream:true.
	// Inspect the first non-space byte, including on mislabelled responses.
	br := bufio.NewReader(r)
	for {
		b, err := br.ReadByte()
		if err != nil || ctx.Err() != nil {
			return
		}
		if b == ' ' || b == '\r' || b == '\n' || b == '\t' {
			continue
		}
		_ = br.UnreadByte()
		if b == '{' {
			const limit = 32 << 20
			raw, err := io.ReadAll(io.LimitReader(br, limit+1))
			if err == nil && len(raw) <= limit {
				provider.ReplayResponse(raw, func(kind string, data []byte) bool { return deliver(kind, string(data)) })
			}
			return
		}
		break
	}
	scanner := bufio.NewScanner(br)
	scanner.Buffer(make([]byte, 64<<10), 16<<20)
	var name string
	var buf strings.Builder
	flush := func() bool {
		data := strings.TrimSpace(buf.String())
		event := name
		buf.Reset()
		name = ""
		if data == "" || ctx.Err() != nil {
			return ctx.Err() == nil
		}
		return deliver(event, data)
	}
	for scanner.Scan() {
		if ctx.Err() != nil {
			return
		}
		line := scanner.Text()
		if line == "" {
			if !flush() {
				return
			}
		} else if event, ok := strings.CutPrefix(line, "event:"); ok {
			name = strings.TrimSpace(event)
		} else if part, ok := strings.CutPrefix(line, "data:"); ok {
			if buf.Len() > 0 {
				buf.WriteByte('\n')
			}
			buf.WriteString(strings.TrimSpace(part))
		}
	}
	if scanner.Err() == nil {
		flush()
	}
}

func (e *responseEvent) decode(output *streamedOutput, tail *provider.ResponseTail) {
	if strings.Contains(e.data, `"output_text"`) {
		e.data = string(provider.AnnotateResponse([]byte(e.data)))
	}
	if json.Unmarshal([]byte(e.data), e) != nil && !json.Valid([]byte(e.data)) {
		e.Type = ""
		return
	}
	if e.Type == "" {
		e.Type = e.name
	}
	if provider.StreamFailed(e.Type, e.Error, "", nil) {
		e.failed = true
		if e.Type != "response.failed" {
			e.relabel("error")
		}
		return
	}
	var meta struct {
		provider.ResponseIdentity
		Status string
		Error  json.RawMessage
	}
	valid := len(e.Response) > 0 && e.Response[0] == '{' && json.Unmarshal(e.Response, &meta) == nil
	if !provider.ResponseTerminal(e.Type) {
		if strings.HasPrefix(e.Type, "response.") {
			tail.Observe(e.Sequence, meta.ResponseIdentity)
		}
		output.collect(*e)
		return
	}
	if !valid {
		e.Response = nil
		return
	}
	// A provider may label every terminal frame "completed". The embedded
	// response is authoritative for failures and partial output.
	switch {
	case provider.StreamFailed(e.Type, nil, meta.Status, meta.Error):
		e.failed = true
		e.relabel("response.failed")
		return
	case e.Type == "response.cancelled" || meta.Status == "cancelled":
		e.relabel("response.cancelled")
		return
	case e.Type == "response.incomplete" || meta.Status == "incomplete":
		e.incomplete = true
		e.relabel("response.incomplete")
	}
	restored := output.complete(e.Response, e.incomplete)
	if !e.incomplete && provider.EmptyCompletion(restored) {
		e.Type, e.name, e.failed = "response.failed", "response.failed", true
		// Replace the empty completion at its original sequence number.
		tail.Observe(nil, meta.ResponseIdentity)
		if e.Sequence != nil {
			tail.Next = max(tail.Next, *e.Sequence)
		}
		e.data = string(tail.FailureEvent(provider.StreamError{Code: "empty_response", Message: "Upstream completed without output or tokens"}))
		e.Response = nil
		return
	}
	if bytes.Equal(restored, e.Response) {
		return
	}
	var envelope map[string]json.RawMessage
	if json.Unmarshal([]byte(e.data), &envelope) != nil {
		return
	}
	envelope["response"] = restored
	patched, _ := json.Marshal(envelope)
	e.data = string(patched)
	e.Response = restored
}

func (e *responseEvent) relabel(kind string) {
	if e.Type == kind {
		return
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal([]byte(e.data), &fields) != nil || fields == nil {
		return
	}
	fields["type"], _ = json.Marshal(kind)
	raw, _ := json.Marshal(fields)
	e.name, e.Type, e.data = kind, kind, string(raw)
}

func (o *streamedOutput) collect(e responseEvent) {
	switch e.Type {
	case "response.output_item.done":
		if len(e.Item) > 0 && e.Item[0] == '{' {
			if o.items == nil {
				o.items = make(map[int]json.RawMessage)
			}
			i := len(o.items)
			if e.OutputIndex != nil {
				i = *e.OutputIndex
			}
			o.items[i] = e.Item
		}
	case "response.output_text.delta":
		o.text.WriteString(e.Delta)
	case "response.output_text.done":
		if o.text.Len() == 0 {
			o.text.WriteString(e.Text)
		}
	}
}

func (o *streamedOutput) ordered() []json.RawMessage {
	var items []json.RawMessage
	for _, i := range slices.Sorted(maps.Keys(o.items)) {
		items = append(items, o.items[i])
	}
	return items
}

// Keep authoritative terminal output when present, including non-text items.
func (o *streamedOutput) complete(raw json.RawMessage, incomplete bool) json.RawMessage {
	if !incomplete && len(o.items) == 0 && o.text.Len() == 0 {
		return raw
	}
	var resp map[string]json.RawMessage
	if json.Unmarshal(raw, &resp) != nil || resp == nil {
		return raw
	}
	status := "completed"
	if incomplete {
		status = "incomplete"
		resp["status"] = json.RawMessage(`"incomplete"`)
	}
	var output []json.RawMessage
	if json.Unmarshal(resp["output"], &output) == nil && len(output) > 0 || len(o.items) == 0 && o.text.Len() == 0 {
		if !incomplete {
			return raw
		}
		b, _ := json.Marshal(resp)
		return b
	}
	output = o.ordered()
	if len(output) == 0 {
		msg, _ := json.Marshal(map[string]any{"type": "message", "role": "assistant", "id": "msg_" + uuid.NewString(), "status": status, "content": []any{map[string]any{"type": "output_text", "text": o.text.String(), "annotations": []any{}}}})
		output = append(output, msg)
	}
	resp["output"], _ = json.Marshal(output)
	b, _ := json.Marshal(resp)
	return b
}
