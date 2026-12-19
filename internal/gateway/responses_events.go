package gateway

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/apiary-dev/apiary/internal/provider"
)

// The JSON type wins. Some workers only send it on the SSE event line.
func decodeSSEPayload(data []byte, name string, dst any, kind *string) (ok, fromEvent bool) {
	if json.Unmarshal(data, dst) != nil {
		return false, false
	}
	if *kind == "" && name != "" {
		*kind = name
		return true, true
	}
	return true, false
}

func codexClient(h http.Header) bool {
	for _, key := range []string{"User-Agent", "Originator"} {
		v := strings.ToLower(strings.TrimSpace(h.Get(key)))
		if strings.HasPrefix(v, "codex") || strings.HasPrefix(v, "acp-extension-codex") || strings.HasPrefix(v, "vscode_agent_host") {
			return true
		}
	}
	return false
}

// OpenResponses uses the shorter spellings. Normalize before filtering,
// conversion, prelude inspection and latency accounting.
func responseEventKind(kind string) string {
	switch kind {
	case "response.reasoning.delta":
		return "response.reasoning_text.delta"
	case "response.reasoning.done":
		return "response.reasoning_text.done"
	case "response.reasoning_summary.delta":
		return "response.reasoning_summary_text.delta"
	case "response.reasoning_summary.done":
		return "response.reasoning_summary_text.done"
	}
	return kind
}

// Typed clients reject unknown event variants. Keep the public Responses
// event vocabulary plus the cancellation and done terminals we support.
func publicResponseEvent(name string) bool {
	switch responseEventKind(name) {
	case "", "response.cancelled", "response.done",
		"response.created", "response.in_progress",
		"response.completed", "response.failed",
		"response.incomplete", "response.output_item.added",
		"response.output_item.done", "response.content_part.added",
		"response.content_part.done", "response.output_text.delta",
		"response.output_text.done", "response.audio.delta",
		"response.audio.done", "response.audio.transcript.delta",
		"response.audio.transcript.done", "response.refusal.delta",
		"response.refusal.done", "response.function_call_arguments.delta",
		"response.function_call_arguments.done", "response.file_search_call.in_progress",
		"response.file_search_call.searching", "response.file_search_call.completed",
		"response.web_search_call.in_progress", "response.web_search_call.searching",
		"response.web_search_call.completed", "response.reasoning_summary_part.added",
		"response.reasoning_summary_part.done", "response.reasoning_summary_text.delta",
		"response.reasoning_summary_text.done", "response.reasoning_text.delta",
		"response.reasoning_text.done", "response.image_generation_call.completed",
		"response.image_generation_call.generating", "response.image_generation_call.in_progress",
		"response.image_generation_call.partial_image", "response.mcp_call_arguments.delta",
		"response.mcp_call_arguments.done", "response.mcp_call.completed",
		"response.mcp_call.failed", "response.mcp_call.in_progress",
		"response.mcp_list_tools.completed", "response.mcp_list_tools.failed",
		"response.mcp_list_tools.in_progress", "response.code_interpreter_call.in_progress",
		"response.code_interpreter_call.interpreting", "response.code_interpreter_call.completed",
		"response.code_interpreter_call_code.delta", "response.code_interpreter_call_code.done",
		"response.output_text.annotation.added", "response.queued",
		"response.custom_tool_call_input.delta", "response.custom_tool_call_input.done",
		"error":
		return true
	}
	return false
}

// Filter after the worker's private quota and usage callbacks and before
// the HTTP/WS split. Preserve original framing, including multiline data.
type publicResponsesWriter struct {
	*telemetryResponseWriter
	native, allowExtra bool
	event              []byte
	line               int
	waiting            [][]byte
	waitBytes          int
	message            map[string]any
}

func (w *publicResponsesWriter) WriteHeader(status int) {
	if status >= 200 && status < 300 && (w.native || !w.allowExtra && strings.Contains(w.Header().Get("Content-Type"), "text/event-stream")) {
		w.Header().Del("Content-Length")
	}
	w.telemetryResponseWriter.WriteHeader(status)
}

func (w *publicResponsesWriter) Write(p []byte) (int, error) {
	w.detectSSE(p)
	if w.statusCode >= 300 || !w.native && (w.allowExtra || !w.isSSE) {
		return w.telemetryResponseWriter.Write(p)
	}
	if w.statusCode == 0 {
		w.Header().Del("Content-Length")
	}
	if !w.isSSE {
		if len(w.event)+len(p) <= maxSSELineBuf {
			w.event = append(w.event, p...)
			return len(p), nil
		}
		// Oversized JSON replies stay a passthrough with bounded buffering.
		w.native = false
		if _, err := w.telemetryResponseWriter.Write(w.event); err != nil {
			return 0, err
		}
		w.event = nil
		return w.telemetryResponseWriter.Write(p)
	}
	n := len(p)
	for len(p) > 0 {
		piece, rest, ok := bytes.Cut(p, []byte{'\n'})
		if len(w.event)+len(piece) > maxSSELineBuf {
			return n - len(p), io.ErrShortBuffer
		}
		w.event = append(w.event, piece...)
		if !ok {
			break
		}
		blank := len(bytes.TrimSuffix(w.event[w.line:], []byte{'\r'})) == 0
		w.event = append(w.event, '\n')
		w.line = len(w.event)
		if blank {
			if err := w.frame(); err != nil {
				return n - len(p), err
			}
		}
		p = rest
	}
	return n, nil
}

func (w *publicResponsesWriter) finish() error {
	if !w.isSSE && len(w.event) > 0 {
		body := w.event
		w.event = nil
		var reply map[string]any
		if decodeWire(body, &reply) == nil && reply["object"] == "response" && phaseOutput(reply, reply["status"] == "completed") {
			body, _ = json.Marshal(reply)
		}
		_, err := w.telemetryResponseWriter.Write(provider.AnnotateResponse(body))
		return err
	}
	if err := w.frame(); err != nil {
		return err
	}
	return w.release("")
}

func (w *publicResponsesWriter) endQuietStream() {
	_ = w.finish()
	w.telemetryResponseWriter.endQuietStream()
}

func (w *publicResponsesWriter) frame() error {
	ev := w.event
	w.line, w.event = 0, nil
	if len(ev) == 0 {
		return nil
	}
	var name string
	var data []byte
	var multi bytes.Buffer
	for line := range bytes.SplitSeq(ev, []byte{'\n'}) {
		if value, ok := bytes.CutPrefix(line, []byte("event:")); ok {
			name = string(bytes.TrimSpace(value))
		} else if value, ok := bytes.CutPrefix(line, []byte("data:")); ok {
			if data == nil {
				data = bytes.TrimSpace(value)
			} else {
				if multi.Len() == 0 {
					multi.Write(data)
				}
				multi.WriteByte('\n')
				multi.Write(bytes.TrimSpace(value))
				data = multi.Bytes()
			}
		}
	}
	eventName := name
	if len(data) > 0 {
		var frame struct{ Type string }
		if ok, _ := decodeSSEPayload(data, name, &frame, &frame.Type); ok {
			name = frame.Type
		}
	}
	if canonical := responseEventKind(name); canonical != name {
		var m map[string]json.RawMessage
		if json.Unmarshal(data, &m) == nil && m != nil {
			name = canonical
			m["type"], _ = json.Marshal(name)
			data, _ = json.Marshal(m)
			ev = replaceEventPayload(ev, data)
		}
	}
	// SSE event and JSON type are independent. Either can already be canonical.
	if responseEventKind(eventName) != eventName {
		var frame bytes.Buffer
		for line := range bytes.SplitAfterSeq(ev, []byte{'\n'}) {
			if raw, ok := bytes.CutPrefix(line, []byte("event:")); ok {
				frame.WriteString("event: " + responseEventKind(string(bytes.TrimSpace(raw))))
				frame.Write(line[len(bytes.TrimRight(line, "\r\n")):])
			} else {
				frame.Write(line)
			}
		}
		ev = frame.Bytes()
	}
	if name == "keepalive" && !w.allowExtra {
		ev = []byte(": keepalive\n\n")
	} else if !w.allowExtra && !publicResponseEvent(name) {
		return nil
	}
	if w.native && name != "keepalive" && len(data) > 0 {
		return w.nativeEvent(name, ev, data)
	}
	_, err := w.telemetryResponseWriter.Write(ev)
	return err
}

func needsPhase(item map[string]any) bool {
	phase, _ := item["phase"].(string)
	return item["type"] == "message" && (item["role"] == nil || item["role"] == "assistant") && phase == ""
}

func phaseOutput(reply map[string]any, completed bool) bool {
	items, _ := reply["output"].([]any)
	changed, last := false, true
	for i := len(items) - 1; i >= 0; i-- {
		item, _ := items[i].(map[string]any)
		if item == nil || item["type"] == "reasoning" {
			continue
		}
		if needsPhase(item) && (!last || completed) {
			item["phase"] = "commentary"
			if last {
				item["phase"] = "final_answer"
			}
			changed = true
		}
		last = false
	}
	return changed
}

// Keep SSE metadata and line endings when only the JSON payload changed.
func replaceEventPayload(ev, data []byte) []byte {
	var buf bytes.Buffer
	for line := range bytes.SplitAfterSeq(ev, []byte{'\n'}) {
		if !bytes.HasPrefix(line, []byte("data:")) {
			buf.Write(line)
		} else if data != nil {
			buf.WriteString("data: ")
			buf.Write(data)
			buf.Write(line[len(bytes.TrimRight(line, "\r\n")):])
			data = nil
		}
	}
	return buf.Bytes()
}

func (w *publicResponsesWriter) release(phase string) error {
	if w.message != nil && phase != "" {
		item := w.message["item"].(map[string]any)
		item["phase"] = phase
		data, _ := json.Marshal(w.message)
		w.waiting[0] = replaceEventPayload(w.waiting[0], data)
	}
	pending := w.waiting
	w.waiting, w.message, w.waitBytes = nil, nil, 0
	for _, frame := range pending {
		if _, err := w.telemetryResponseWriter.Write(frame); err != nil {
			return err
		}
	}
	return nil
}

func (w *publicResponsesWriter) nativeEvent(name string, ev, data []byte) error {
	terminal := provider.ResponseTerminal(name)
	if terminal || name == "response.output_item.done" || name == "response.output_item.added" || name == "response.content_part.added" || name == "response.content_part.done" {
		if annotated := provider.AnnotateResponse(data); !bytes.Equal(annotated, data) {
			ev, data = replaceEventPayload(ev, annotated), annotated
		}
		var frame map[string]any
		_ = decodeWire(data, &frame)
		item, _ := frame["item"].(map[string]any)
		if terminal {
			reply, _ := frame["response"].(map[string]any)
			complete := (name == "response.completed" || name == "response.done") && (reply["status"] == nil || reply["status"] == "completed") && reply["error"] == nil && frame["error"] == nil
			phase := ""
			if complete {
				phase = "final_answer"
			}
			if err := w.release(phase); err != nil {
				return err
			}
			if phaseOutput(reply, complete) {
				body, _ := json.Marshal(frame)
				ev = replaceEventPayload(ev, body)
			}
		} else if (name == "response.output_item.added" || name == "response.output_item.done") && item["type"] != "reasoning" {
			if err := w.release("commentary"); err != nil {
				return err
			}
			if name == "response.output_item.done" && needsPhase(item) {
				w.message = frame
			}
		}
	}
	if w.message != nil {
		w.waiting = append(w.waiting, ev)
		w.waitBytes += len(ev)
		if len(w.waiting) >= 512 || w.waitBytes >= maxSSELineBuf {
			return w.release("")
		}
		return nil
	}
	_, err := w.telemetryResponseWriter.Write(ev)
	return err
}
