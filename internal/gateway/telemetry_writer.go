package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

// Terminal Responses frames can contain the entire output. A split frame
// must not be classified as a cut merely because the first chunk was small.
const maxSSELineBuf = 32 << 20

type telemetryResponseWriter struct {
	protocol provider.Protocol
	tail     provider.ResponseTail
	http.ResponseWriter
	startedAt                                               time.Time
	statusCode                                              int
	gotFirst                                                bool
	firstText, firstReasoning, lastContent, reasoningTokens int64
	ttftMs                                                  int64
	isSSE                                                   bool
	checkedSSE                                              bool
	errBuf                                                  bytes.Buffer
	sseLineBuf                                              []byte
	sseEvent                                                string
	sseData                                                 []byte
	terminal                                                string
	sseStatus                                               int
	sseErrCode                                              string
	sseErrMsg                                               string
}

func (w *telemetryResponseWriter) WriteHeader(code int) {
	if w.statusCode == 0 {
		w.statusCode = code
	}
	w.detectSSE(nil)
	w.ResponseWriter.WriteHeader(code)
}

func (w *telemetryResponseWriter) detectSSE(firstChunk []byte) {
	if w.checkedSSE {
		return
	}
	ct := strings.ToLower(w.Header().Get("Content-Type"))
	if strings.Contains(ct, "text/event-stream") {
		w.isSSE = true
		w.checkedSSE = true
		return
	}
	if ct != "" {
		w.checkedSSE = true
		return
	}
	if len(firstChunk) > 0 {
		trimmed := bytes.TrimSpace(firstChunk)
		if bytes.HasPrefix(trimmed, []byte("event:")) || bytes.HasPrefix(trimmed, []byte("data:")) {
			w.isSSE = true
		}
		w.checkedSSE = true
	}
}

func (w *telemetryResponseWriter) Write(p []byte) (int, error) {
	if w.statusCode == 0 {
		w.statusCode = http.StatusOK
	}
	w.detectSSE(p)
	if w.statusCode >= 400 {
		if w.errBuf.Len() < 4096 {
			rem := 4096 - w.errBuf.Len()
			if len(p) > rem {
				w.errBuf.Write(p[:rem])
			} else {
				w.errBuf.Write(p)
			}
		}
	} else if w.isSSE {
		if len(p) > 0 {
			w.feedSSE(p)
		}
	}
	return w.ResponseWriter.Write(p)
}

func (w *telemetryResponseWriter) recordContent(reasoning bool) {
	at := max(int64(1), time.Since(w.startedAt).Milliseconds())
	if !w.gotFirst {
		w.gotFirst = true
		w.ttftMs = at
	}
	if reasoning {
		if w.firstReasoning == 0 {
			w.firstReasoning = at
		}
	} else {
		if w.firstText == 0 {
			w.firstText = at
		}
		w.lastContent = at
	}
}

func (w *telemetryResponseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *telemetryResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *telemetryResponseWriter) feedSSE(chunk []byte) {
	for len(chunk) > 0 {
		nl := bytes.IndexByte(chunk, '\n')
		if nl < 0 {
			if len(w.sseLineBuf) < maxSSELineBuf {
				rem := maxSSELineBuf - len(w.sseLineBuf)
				if len(chunk) > rem {
					w.sseLineBuf = append(w.sseLineBuf, chunk[:rem]...)
				} else {
					w.sseLineBuf = append(w.sseLineBuf, chunk...)
				}
			}
			return
		}
		var line []byte
		if len(w.sseLineBuf) > 0 {
			rem := maxSSELineBuf - len(w.sseLineBuf)
			part := chunk[:nl]
			if len(part) > rem {
				part = part[:rem]
			}
			w.sseLineBuf = append(w.sseLineBuf, part...)
			line = w.sseLineBuf
			w.sseLineBuf = nil
		} else {
			line = chunk[:nl]
		}
		w.inspectSSELine(line)
		chunk = chunk[nl+1:]
	}
}

func (w *telemetryResponseWriter) inspectSSELine(line []byte) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 {
		if len(w.sseData) > 0 {
			w.inspectEvent(w.sseData)
		}
		w.sseEvent = ""
		w.sseData = nil
		return
	}
	if name, ok := bytes.CutPrefix(line, []byte("event:")); ok {
		w.sseEvent = string(bytes.TrimSpace(name))
		return
	}
	data, ok := bytes.CutPrefix(line, []byte("data:"))
	if !ok || w.sseErrCode != "" || w.terminal != "" && w.protocol != provider.ProtocolChat {
		return
	}
	payload := bytes.TrimSpace(data)
	if w.protocol == provider.ProtocolChat && bytes.Equal(payload, []byte("[DONE]")) {
		w.terminal = "[DONE]"
		return
	}
	if len(w.sseData) > 0 {
		if len(w.sseData)+len(payload) < maxSSELineBuf {
			w.sseData = append(w.sseData, '\n')
			w.sseData = append(w.sseData, payload...)
		}
		return
	}
	if len(payload) == 0 || payload[0] != '{' {
		return
	}
	// Single-line events can be timed immediately. Multi-line JSON is
	// assembled until its blank separator or EOF.
	if !w.inspectEvent(payload) && len(payload) <= maxSSELineBuf {
		w.sseData = append([]byte(nil), payload...)
	}
}

func (w *telemetryResponseWriter) inspectEvent(payload []byte) bool {
	type usage struct {
		Output struct {
			Reasoning int64 `json:"reasoning_tokens"`
		} `json:"output_tokens_details"`
		Completion struct {
			Reasoning int64 `json:"reasoning_tokens"`
		} `json:"completion_tokens_details"`
	}
	var ev struct {
		Sequence *int64 `json:"sequence_number"`
		Usage    usage
		Type     string
		Error    json.RawMessage
		Delta    json.RawMessage
		Response struct {
			provider.ResponseIdentity
			Status string
			Error  json.RawMessage
			Usage  usage
		}
		Item    struct{ Type string }
		Block   struct{ Type, Text, Thinking string } `json:"content_block"`
		Choices []struct {
			Finish string `json:"finish_reason"`
			Delta  struct {
				Content, Reasoning string
				ReasoningContent   string            `json:"reasoning_content"`
				Tools              []json.RawMessage `json:"tool_calls"`
			}
		}
	}
	if ok, _ := decodeSSEPayload(payload, w.sseEvent, &ev, &ev.Type); !ok {
		return false
	}
	if strings.HasPrefix(ev.Type, "response.") {
		w.tail.Observe(ev.Sequence, ev.Response.ResponseIdentity)
	}
	if provider.ResponseTerminal(ev.Type) || ev.Type == "message_stop" && w.protocol == provider.ProtocolMessages {
		w.terminal = ev.Type
	}
	if provider.StreamFailed(ev.Type, ev.Error, ev.Response.Status, ev.Response.Error) {
		e := provider.DecodeStreamError(payload)
		w.sseStatus, w.sseErrCode, w.sseErrMsg = e.Status, e.Code, e.Message
		return true
	}
	w.reasoningTokens = max(w.reasoningTokens, ev.Response.Usage.Output.Reasoning, ev.Usage.Completion.Reasoning)
	for _, ch := range ev.Choices {
		if ch.Finish != "" && w.protocol == provider.ProtocolChat {
			w.terminal = "finish_reason"
		}
		if ch.Finish == "error" {
			w.sseStatus, w.sseErrCode, w.sseErrMsg = 502, "upstream_stream_failed", "Upstream chat ended with an error"
			return true
		}
	}
	// Do not time headers, role-only chunks, metadata, or buffered JSON.
	switch responseEventKind(ev.Type) {
	case "response.output_text.delta", "response.reasoning_summary_text.delta", "response.reasoning_text.delta", "response.function_call_arguments.delta", "response.custom_tool_call_input.delta", "response.refusal.delta":
		if len(ev.Delta) > 2 && ev.Delta[0] == '"' {
			w.recordContent(strings.HasPrefix(ev.Type, "response.reasoning"))
		}
	case "response.output_item.added":
		if ev.Item.Type == "function_call" || ev.Item.Type == "custom_tool_call" || ev.Item.Type == "tool_search_call" {
			w.recordContent(false)
		}
	case "content_block_start":
		if ev.Block.Type == "tool_use" || ev.Block.Text != "" || ev.Block.Thinking != "" {
			w.recordContent(ev.Block.Thinking != "")
		}
	case "content_block_delta":
		var delta struct {
			Text, Thinking string
			Input          string `json:"partial_json"`
		}
		if json.Unmarshal(ev.Delta, &delta) == nil && (delta.Text != "" || delta.Thinking != "" || delta.Input != "") {
			w.recordContent(delta.Thinking != "")
		}
	default:
		for _, choice := range ev.Choices {
			d := choice.Delta
			if d.Content != "" || d.Reasoning != "" || d.ReasoningContent != "" || len(d.Tools) > 0 {
				w.recordContent(d.Content == "" && len(d.Tools) == 0)
				break
			}
		}
	}
	return true
}

func (w *telemetryResponseWriter) extractError(finalCode int) (string, string) {
	if w.isSSE && w.sseErrCode == "" && len(w.sseLineBuf) > 0 {
		w.inspectSSELine(w.sseLineBuf)
		w.sseLineBuf = nil
	}
	if len(w.sseData) > 0 {
		w.inspectSSELine(nil)
	}
	if w.sseErrCode != "" || w.sseErrMsg != "" {
		return w.sseErrCode, w.sseErrMsg
	}
	if finalCode < 400 {
		return "", ""
	}
	raw := bytes.TrimSpace(w.errBuf.Bytes())
	if len(raw) > 0 && raw[0] == '{' {
		var parsed struct {
			Error any `json:"error"`
		}
		if json.Unmarshal(raw, &parsed) == nil && parsed.Error != nil {
			switch v := parsed.Error.(type) {
			case string:
				return http.StatusText(finalCode), truncateRunesGW(strings.TrimSpace(v), 300)
			case map[string]any:
				code, _ := v["code"].(string)
				typ, _ := v["type"].(string)
				msg, _ := v["message"].(string)
				return firstErrField(code, typ, http.StatusText(finalCode)), truncateRunesGW(strings.TrimSpace(msg), 300)
			}
		}
	}
	return http.StatusText(finalCode), truncateRunesGW(strings.TrimSpace(string(raw)), 300)
}

func truncateRunesGW(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}

func firstErrField(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

const streamQuietLimit = 30 * time.Minute

func quietStreamError() *provider.StreamError {
	return &provider.StreamError{Type: "api_error", Code: "upstream_timeout", Status: http.StatusGatewayTimeout, Message: "The upstream sent no events for 30 minutes"}
}

// The stream is already committed. Finish it in its own protocol, retaining
// the response identity and the last sequence number observed on the wire.
func (w *telemetryResponseWriter) endQuietStream() {
	if w.terminal != "" || w.sseStatus >= 400 {
		return
	}
	e := quietStreamError()
	if w.protocol == provider.ProtocolResponses {
		_, _ = w.Write(append(append([]byte("event: response.failed\ndata: "), w.tail.FailureEvent(*e)...), '\n', '\n'))
		w.Flush()
		return
	}
	c := newIRCollector(w.protocol, "", true, w)
	c.failure = e
	c.writeFailure(e.Message)
}
