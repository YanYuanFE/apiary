package gateway

import (
	"bytes"
	"container/list"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
)

// Keep client-side Responses items before protocol conversion. A continuation
// shares immutable chunks with its parent, even if that parent is evicted.
const (
	historyTTL     = 6 * time.Hour
	historyBudget  = 256 << 20
	historyEntries = 2048
)

type historyScope struct{ key, group, socket string }
type historyKey struct {
	scope historyScope
	id    string
}
type historyChunk struct {
	items []byte
	refs  int
}
type historyEntry struct {
	key     historyKey
	expires time.Time
	chunks  []*historyChunk
}
type responseHistory struct {
	mu    sync.Mutex
	byID  map[historyKey]*list.Element
	order list.List
	used  int
}

func (h *responseHistory) remove(el *list.Element) {
	entry := el.Value.(*historyEntry)
	delete(h.byID, entry.key)
	h.order.Remove(el)
	h.used -= entry.cost()
	for _, chunk := range entry.chunks {
		chunk.refs--
		if chunk.refs == 0 {
			h.used -= len(chunk.items)
		}
	}
}

func (e *historyEntry) cost() int {
	return 128 + len(e.key.id) + 8*len(e.chunks)
}

func (h *responseHistory) dropSocket(socket string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for k, el := range h.byID {
		if k.scope.socket == socket {
			h.remove(el)
		}
	}
}

func (h *responseHistory) get(scope historyScope, id string) *historyEntry {
	h.mu.Lock()
	defer h.mu.Unlock()
	if el := h.byID[historyKey{scope, id}]; el != nil {
		entry := el.Value.(*historyEntry)
		if time.Now().Before(entry.expires) {
			return entry
		}
		h.remove(el)
	}
	return nil
}

type historyTurn struct {
	scope  historyScope
	parent *historyEntry
	input  []byte // JSON array contents without brackets
}

func (h *responseHistory) put(t *historyTurn, id string, output []byte) {
	if t == nil || id == "" || t.scope.key == "" {
		return
	}
	e := &historyEntry{key: historyKey{t.scope, id}, expires: time.Now().Add(historyTTL)}
	if t.parent != nil {
		e.chunks = append(e.chunks, t.parent.chunks...)
	}
	fresh := joinItems(t.input, output)
	if len(output) == 0 {
		// The input may be a small view into a much larger request.
		fresh = bytes.Clone(fresh)
	}
	if len(fresh) > 0 {
		e.chunks = append(e.chunks, &historyChunk{items: fresh})
	}
	if len(e.chunks) > historyEntries {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.byID == nil {
		h.byID = make(map[historyKey]*list.Element)
	}
	if prev := h.byID[e.key]; prev != nil {
		h.remove(prev)
	}
	for _, chunk := range e.chunks {
		if chunk.refs == 0 {
			h.used += len(chunk.items)
		}
		chunk.refs++
	}
	h.used += e.cost()
	h.byID[e.key] = h.order.PushBack(e)
	for el := h.order.Front(); el != nil; el = h.order.Front() {
		if h.used <= historyBudget && len(h.byID) <= historyEntries && time.Now().Before(el.Value.(*historyEntry).expires) {
			break
		}
		h.remove(el)
	}
}
func joinItems(a, b []byte) []byte {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}
	return bytes.Join([][]byte{a, b}, []byte(","))
}
func arrayItems(raw []byte) []byte {
	raw = bytes.TrimSpace(raw)
	if len(raw) < 2 || raw[0] != '[' {
		return nil
	}
	return bytes.TrimSpace(raw[1 : len(raw)-1])
}

var errMissingResponse = errors.New("previous_response_id not found or expired; resend full conversation input")
var errHistoryLarge = errors.New("combined conversation exceeds 512 MiB")

func (h *responseHistory) prepare(scope historyScope, body []byte, warmup bool) ([]byte, *historyTurn, error) {
	return h.prepareReserved(scope, body, warmup, nil)
}

func (h *responseHistory) prepareReserved(scope historyScope, body []byte, warmup bool, hold *bodyReservation) ([]byte, *historyTurn, error) {
	q := objectView(body)
	if q == nil {
		return nil, nil, errors.New("expected Responses JSON object")
	}
	var prev string
	if raw := q["previous_response_id"]; len(raw) > 0 && json.Unmarshal(raw, &prev) != nil {
		return nil, nil, errors.New("invalid previous_response_id")
	}
	t := &historyTurn{scope: scope}
	input := bytes.TrimSpace(q["input"])
	if len(input) > 0 {
		switch input[0] {
		case '"':
			t.input = fmt.Appendf(nil, `{"type":"message","role":"user","content":%s}`, input)
		case '[':
			t.input = arrayItems(input)
		case '{':
			t.input = input
		case 'n':
		default:
			return nil, nil, errors.New("invalid Responses input")
		}
	}
	if prev = strings.TrimSpace(prev); prev != "" {
		if raw := q["conversation"]; len(raw) > 0 && string(raw) != "null" {
			return nil, nil, errors.New("conversation and previous_response_id are mutually exclusive")
		}
		t.parent = h.get(scope, prev)
		if t.parent == nil {
			return nil, nil, errMissingResponse
		}
		// The chunks and current input are validated JSON array contents.
		// Size the combined envelope first, then assemble it in a single allocation.
		delete(q, "input")
		delete(q, "previous_response_id")
		rest, err := json.Marshal(q)
		if err != nil {
			return nil, nil, err
		}
		const prefix = `{"input":[`
		size := int64(len(prefix) + len(t.input) + 2)
		if len(q) > 0 {
			size += int64(len(rest) - 1)
		}
		for _, chunk := range t.parent.chunks {
			size += int64(len(chunk.items) + 1)
		}
		if len(t.input) == 0 && len(t.parent.chunks) > 0 {
			size--
		}
		if size > guard.MaxRequestBytes {
			return nil, nil, errHistoryLarge
		}
		if hold != nil {
			if err := hold.reserve(size); err != nil {
				return nil, nil, err
			}
		}
		body = make([]byte, 0, size)
		body = append(body, prefix...)
		for i, chunk := range t.parent.chunks {
			if i > 0 {
				body = append(body, ',')
			}
			body = append(body, chunk.items...)
		}
		if len(t.parent.chunks) > 0 && len(t.input) > 0 {
			body = append(body, ',')
		}
		body = append(body, t.input...)
		body = append(body, ']')
		if len(q) > 0 {
			body = append(body, ',')
			body = append(body, rest[1:len(rest)-1]...)
		}
		body = append(body, '}')
	}
	if int64(len(body)) > guard.MaxRequestBytes {
		return nil, nil, errHistoryLarge
	}
	if !warmup && scope.socket == "" && string(q["store"]) == "false" {
		return body, nil, nil
	}
	return body, t, nil
}

func historyErrorType(err error) string {
	if err == errBodyBusy {
		return "server_error"
	}
	return "invalid_request_error"
}

func historyError(err error) (int, string) {
	switch err {
	case errBodyBusy:
		return 503, "body_busy"
	case errMissingResponse:
		return 400, "previous_response_not_found"
	case errHistoryLarge:
		return 413, "request_too_large"
	default:
		return 400, "invalid_request"
	}
}

// Observe only the final reply, without delaying writes, flushing a partial
// event, or saving any text on a failed/aborted attempt.
type historyWriter struct {
	http.ResponseWriter
	turn            *historyTurn
	grok            *reasoningAttempt
	status          int
	stream          bool
	buf, data       bytes.Buffer
	eventName       string
	reply           []byte
	items           map[int]json.RawMessage
	itemBytes       int
	watchCheckpoint bool
	checkpoint      string
}

func (w *historyWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *historyWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
func (w *historyWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
		w.stream = strings.Contains(strings.ToLower(w.Header().Get("Content-Type")), "text/event-stream")
	}
	w.ResponseWriter.WriteHeader(status)
}
func (w *historyWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(200)
	}
	n, err := w.ResponseWriter.Write(p)
	if err != nil || n != len(p) {
		w.turn = nil
	}
	if w.turn == nil || w.status != 200 {
		return n, err
	}
	if !w.stream {
		if w.buf.Len()+len(p) > w.captureLimit() {
			w.turn = nil
		} else {
			w.buf.Write(p)
		}
		return n, err
	}
	for len(p) > 0 {
		line, rest, done := bytes.Cut(p, []byte{'\n'})
		if w.buf.Len()+w.data.Len()+len(line) > w.captureLimit() {
			w.turn = nil
			break
		}
		w.buf.Write(line)
		if !done {
			break
		}
		b := bytes.TrimSuffix(w.buf.Bytes(), []byte{'\r'})
		if len(b) == 0 {
			w.event()
			if w.turn == nil {
				break
			}
		} else if name, ok := bytes.CutPrefix(b, []byte("event:")); ok {
			w.eventName = string(bytes.TrimSpace(name))
		} else if data, ok := bytes.CutPrefix(b, []byte("data:")); ok {
			w.data.Write(bytes.TrimSpace(data))
			w.data.WriteByte('\n')
		}
		w.buf.Reset()
		p = rest
	}
	return n, err
}
func (w *historyWriter) event() {
	defer w.data.Reset()
	name := w.eventName
	w.eventName = ""
	if w.reply != nil || w.data.Len() == 0 {
		return
	}
	var event struct {
		Type     string
		Response json.RawMessage
		Item     json.RawMessage
		Index    *int `json:"output_index"`
	}
	if ok, _ := decodeSSEPayload(w.data.Bytes(), name, &event, &event.Type); !ok {
		return
	}
	switch event.Type {
	case "response.incomplete":
		if w.turn.scope.socket != "" {
			return
		}
		fallthrough
	case "response.completed", "response.done":
		w.reply = event.Response
	case "response.output_item.done":
		if len(event.Item) == 0 {
			return
		}
		if w.watchCheckpoint {
			w.observeCheckpoint(event.Item)
		}
		if w.items == nil {
			w.items = make(map[int]json.RawMessage)
		}
		index := len(w.items)
		if event.Index != nil {
			index = *event.Index
		}
		w.itemBytes += len(event.Item) - len(w.items[index])
		if w.itemBytes > w.captureLimit() {
			w.turn = nil
			w.items = nil
			return
		}
		w.items[index] = event.Item
	}

}
func (w *historyWriter) save(h *responseHistory) string {
	if w.turn == nil || w.status != 200 {
		return ""
	}
	if !w.stream {
		w.reply = w.buf.Bytes()
	} else {
		// Providers sometimes omit the last blank SSE line.
		if data, ok := bytes.CutPrefix(w.buf.Bytes(), []byte("data:")); ok {
			w.data.Write(bytes.TrimSpace(data))
		}
		if w.data.Len() > 0 {
			w.event()
		}
	}
	var reply struct {
		ID, Status, Object string
		OutputText         string `json:"output_text"`
		Output             json.RawMessage
		Error              json.RawMessage
	}
	if json.Unmarshal(w.reply, &reply) != nil || (reply.Status != "" && reply.Status != "completed" && !(reply.Status == "incomplete" && w.turn.scope.socket == "")) || (len(reply.Error) > 0 && string(reply.Error) != "null") {
		return ""
	}
	output := arrayItems(reply.Output)
	if len(output) == 0 && len(w.items) > 0 {
		var b bytes.Buffer
		for i, index := range slices.Sorted(maps.Keys(w.items)) {
			item := w.items[index]
			if i > 0 {
				b.WriteByte(',')
			}
			b.Write(item)
		}
		output = b.Bytes()
	}
	if len(output) == 0 && reply.OutputText != "" {
		output, _ = json.Marshal(map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": reply.OutputText}}})
	}
	if w.turn == nil || len(output) == 0 && len(reply.Output) > 0 && string(reply.Output) != "null" && !bytes.HasPrefix(reply.Output, []byte("[")) {
		return ""
	}
	if w.watchCheckpoint {
		var items []json.RawMessage
		if json.Unmarshal(reply.Output, &items) == nil {
			for _, item := range items {
				w.observeCheckpoint(item)
			}
		}
		if reply.Object == "response.compaction" {
			// Its output already includes the kept messages and replaces the
			// original history, including the input used to compact it.
			w.turn = &historyTurn{scope: w.turn.scope}
		}
	}
	if w.grok != nil {
		for _, item := range w.items {
			w.grok.noteGrokItem(item)
		}
		var items []json.RawMessage
		if json.Unmarshal(reply.Output, &items) == nil {
			for _, item := range items {
				w.grok.noteGrokItem(item)
			}
		}
	}
	h.put(w.turn, reply.ID, output)
	return w.checkpoint
}

func (w *historyWriter) captureLimit() int {
	if w.watchCheckpoint {
		return maxSSELineBuf
	}
	return int(guard.MaxInspectBytes)
}
