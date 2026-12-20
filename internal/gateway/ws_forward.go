package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/store"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

var gatewayWSUpgrader = websocket.Upgrader{
	ReadBufferSize:  64 << 10,
	WriteBufferSize: 64 << 10,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

// handleResponsesEntry dispatches /v1/responses to either the WebSocket turn bridge (Magpie-style:
// each response.create frame is executed through the full HTTP handleTurn pipeline) or standard HTTP.
func (gw *Gateway) handleResponsesEntry(w http.ResponseWriter, r *http.Request) {
	if websocket.IsWebSocketUpgrade(r) {
		gw.handleResponsesWS(w, r)
		return
	}
	gw.handleTurn(w, r)
}

// handleResponsesWS mirrors Magpie's responses_ws.go architecture:
//   - Handshake validates the API key only (no RPM charge, no premature seat binding).
//   - Every incoming `response.create` frame is unwrapped into a standard HTTP POST /v1/responses
//     request and run through the full `gw.handleTurn` pipeline (live key re-verification,
//     model/provider authorization, Guard L1/L2, single per-turn RPM, smart seat selection,
//     multi-account failover, cooldown probing, usage_rollups and request_logs).
//   - Streamed SSE `data:` events from `handleTurn` are forwarded 1:1 as WebSocket text frames.
func (gw *Gateway) handleResponsesWS(w http.ResponseWriter, r *http.Request) {
	rawAPIKey := extractAPIKey(r)
	if _, err := gw.Store.LookupGatewayKey(r.Context(), rawAPIKey); err != nil {
		writeErr(w, http.StatusUnauthorized, "authentication_error", "invalid_api_key", "invalid or missing apiary gateway key")
		return
	}

	clientConn, err := gatewayWSUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	clientConn.SetReadLimit(guard.MaxRequestBytes)

	connCtx, connCancel := context.WithCancel(r.Context())

	var writeMu sync.Mutex
	writeText := func(payload []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return clientConn.WriteMessage(websocket.TextMessage, payload)
	}
	writeWSErr := func(status int, errType, errCode, errMsg string) error {
		b, _ := json.Marshal(map[string]any{
			"type":   "error",
			"status": status,
			"error": map[string]any{
				"type":    errType,
				"code":    errCode,
				"message": errMsg,
			},
		})
		return writeText(b)
	}

	queryModel := strings.TrimSpace(r.URL.Query().Get("model"))

	// The reader must be able to interrupt a turn even while handleTurn
	// is blocked waiting for the worker. No other request runs concurrently.
	var active wsActiveResponse
	interruptReply := func(kind, id string) error {
		b, _ := json.Marshal(map[string]string{"type": "response.interrupt." + kind, "response_id": id})
		return writeText(b)
	}
	type wsReadItem struct {
		mt   int
		msg  []byte
		hold *bodyReservation
	}
	readCh := make(chan wsReadItem, 4)
	go func() {
		defer close(readCh)
		defer connCancel()
		for {
			mt, rd, err := clientConn.NextReader()
			if err != nil {
				return
			}
			hold := &bodyReservation{gw: gw}
			clientConn.SetReadDeadline(time.Now().Add(time.Minute))
			msg, err := hold.read(rd)
			clientConn.SetReadDeadline(time.Time{})
			if err != nil {
				hold.release()
				if err == errBodyBusy && writeWSErr(503, "server_error", "body_busy", err.Error()) == nil {
					continue
				}
				return
			}
			var ctl struct {
				Type string
				ID   string `json:"response_id"`
			}
			if mt == websocket.TextMessage && json.Unmarshal(msg, &ctl) == nil && ctl.Type == "response.interrupt" {
				hold.release()
				if !active.interrupt(ctl.ID) && interruptReply("failed", ctl.ID) != nil {
					return
				}
				continue
			}
			select {
			case readCh <- wsReadItem{mt: mt, msg: msg, hold: hold}:
			case <-connCtx.Done():
				hold.release()
				return
			default:
				hold.release()
				// Keep reading control frames even when a client pipelines
				// more requests than fit in the bounded create queue.
				if writeWSErr(http.StatusTooManyRequests, "rate_limit_error", "queue_full", "Too many queued turns on this socket.") != nil {
					return
				}
			}
		}
	}()

	// Closing the connection unblocks NextReader. Release unread turns too.
	var current *bodyReservation
	defer func() {
		connCancel()
		clientConn.Close()
		current.release()
		for item := range readCh {
			item.hold.release()
		}
	}()
	socketID := uuid.NewString()
	defer gw.history.dropSocket(socketID)

	for {
		current.release()
		select {
		case <-connCtx.Done():
			return
		case item, ok := <-readCh:
			current = item.hold
			if !ok || connCtx.Err() != nil {
				return
			}
			if item.mt != websocket.TextMessage {
				continue
			}

			postBody, warmupModel, isWarmup, err := buildReservedWSBody(item.msg, queryModel, current)
			if err != nil {
				status, code := 400, "invalid_request"
				if err == errBodyBusy {
					status, code = 503, "body_busy"
				} else if err == errBodySize {
					status, code = 413, "request_too_large"
				}
				if writeWSErr(status, historyErrorType(err), code, err.Error()) != nil {
					return
				}
				continue
			}

			if isWarmup {
				// Re-verify live key authorization and run Guard on the merged payload BEFORE persisting
				// warmup history so blocked prompts (including split/chained warmups) cannot be cached.
				liveKey, kerr := gw.Store.LookupGatewayKey(r.Context(), rawAPIKey)
				if kerr != nil {
					_ = writeWSErr(http.StatusUnauthorized, "authentication_error", "invalid_api_key", "Gateway key is revoked or invalid.")
					return
				}
				postBody, warmTurn, herr := gw.history.prepareReserved(historyScope{liveKey.ID, liveKey.BoundGroupID, socketID}, postBody, true, current)
				if herr != nil {
					status, code := historyError(herr)
					if writeWSErr(status, historyErrorType(herr), code, herr.Error()) != nil {
						return
					}
					continue
				}
				if gw.Guard != nil && len(postBody) > 0 {
					dec := gw.Guard.Inspect(r.Context(), postBody)
					if dec.Blocked || dec.ShadowHit || dec.SoftAlert {
						action := "SOFT_ALERT"
						if dec.Blocked {
							action = "BLOCK"
						}
						reqID := r.Header.Get("X-Request-Id")
						if reqID == "" {
							reqID = r.Header.Get("X-Oneapi-Request-Id")
						}
						_ = gw.Store.RecordGuardEvent(r.Context(), store.GuardEvent{
							RequestID:    reqID,
							GatewayKeyID: liveKey.ID,
							Model:        warmupModel,
							Layer:        dec.Layer,
							Action:       action,
							Shadow:       dec.ShadowHit,
							Rule:         dec.Rule,
							LatencyMs:    dec.LatencyMs,
						})
					}
					if dec.Blocked {
						if writeWSErr(http.StatusBadRequest, "invalid_request_error", "content_policy_violation", "Request rejected by upstream safety policy.") != nil {
							return
						}
						continue
					}
				}
				respID := "resp_ws_" + uuid.NewString()
				gw.history.put(warmTurn, respID, nil)
				created := time.Now().Unix()
				createdFrame, _ := json.Marshal(map[string]any{
					"type": "response.created", "sequence_number": 0,
					"response": map[string]any{
						"id": respID, "created_at": created,
						"object": "response",
						"model":  warmupModel,
						"status": "in_progress",
						"output": []any{},
					},
				})
				if writeText(createdFrame) != nil {
					return
				}
				completedFrame, _ := json.Marshal(map[string]any{
					"type": "response.completed", "sequence_number": 1,
					"response": map[string]any{
						"id": respID, "created_at": created,
						"object": "response",
						"model":  warmupModel,
						"status": "completed",
						"output": []any{},
						"usage":  map[string]any{"input_tokens": 0, "output_tokens": 0, "total_tokens": 0},
					},
				})
				if writeText(completedFrame) != nil {
					return
				}
				continue
			}

			// Synthesize an internal POST /v1/responses request carrying the original client headers.
			turnCtx, turnCancel := context.WithCancel(connCtx)
			turnReq := r.Clone(turnCtx)
			turnReq.Method = http.MethodPost
			turnReq.URL.Path = "/v1/responses"
			turnReq.Header = r.Header.Clone()
			turnReq.Header.Del("Content-Encoding")
			turnReq.Header.Del("Upgrade")
			turnReq.Header.Del("Connection")
			turnReq.Header.Del("Sec-WebSocket-Key")
			turnReq.Header.Del("Sec-WebSocket-Version")
			turnReq.Header.Del("Sec-WebSocket-Extensions")
			turnReq.Header.Set("Content-Type", "application/json")
			setSocketPostBody(turnReq, postBody, current)

			active.begin(turnCancel)
			bridge := &wsSSEBridgeWriter{
				active:   &active,
				socketID: socketID,
				hdr:      make(http.Header),
				writeText: func(b []byte) error {
					if turnCtx.Err() != nil {
						return nil
					}
					werr := writeText(b)
					if werr != nil {
						turnCancel()
					}
					return werr
				},
			}
			gw.handleTurn(bridge, turnReq)
			bridge.finish()
			id := active.end()
			turnCancel()
			if id != "" && connCtx.Err() == nil {
				if interruptReply("accepted", id) != nil {
					return
				}
				end, _ := json.Marshal(map[string]any{"type": "response.incomplete", "response": map[string]any{
					"id": id, "object": "response", "status": "incomplete", "incomplete_details": map[string]string{"reason": "interrupted"}, "output": []any{},
				}})
				if writeText(end) != nil {
					return
				}
			}

			// If key was revoked (401) or write to client failed, terminate the WebSocket immediately.
			if bridge.writeErr != nil || bridge.statusCode == http.StatusUnauthorized || connCtx.Err() != nil {
				return
			}
		}
	}
}

// buildHTTPBodyFromWSFrame converts a WebSocket `response.create` frame (top-level or nested
// under `response`) into a canonical HTTP POST /v1/responses JSON payload with `stream: true`.
func buildHTTPBodyFromWSFrame(raw []byte, fallbackModel string) ([]byte, string, bool, error) {
	return buildReservedWSBody(raw, fallbackModel, nil)
}

func buildReservedWSBody(raw []byte, fallbackModel string, hold *bodyReservation) ([]byte, string, bool, error) {
	payload := objectView(raw)
	if payload == nil {
		return nil, "", false, fmt.Errorf("response.create must be a JSON object")
	}
	var typ string
	if json.Unmarshal(payload["type"], &typ) != nil || typ != "response.create" {
		return nil, "", false, fmt.Errorf("unsupported WebSocket event type %q (expected response.create)", typ)
	}
	if nested := payload["response"]; len(nested) > 0 && nested[0] == '{' {
		payload = objectView(nested)
	} else {
		delete(payload, "type")
	}
	var m string
	_ = json.Unmarshal(payload["model"], &m)
	m = strings.TrimSpace(m)
	if m == "" && fallbackModel != "" {
		m = fallbackModel
		payload["model"], _ = json.Marshal(m)
	}
	warmup := string(payload["generate"]) == "false"
	if !warmup {
		delete(payload, "generate")
		payload["stream"] = json.RawMessage("true")
	}
	out, err := payload.encodePOST(hold)
	return out, m, warmup, err
}

func setSocketPostBody(req *http.Request, body []byte, hold *bodyReservation) {
	req.Body = newBytesReadCloser(body, hold)
	req.ContentLength = int64(len(body))
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
}

type bytesReadCloser struct {
	raw  []byte
	hold *bodyReservation
	*bytes.Reader
}

func newBytesReadCloser(b []byte, hold *bodyReservation) *bytesReadCloser {
	return &bytesReadCloser{raw: b, hold: hold, Reader: bytes.NewReader(b)}
}

func (b *bytesReadCloser) Close() error { return nil }

type wsActiveResponse struct {
	mu              sync.Mutex
	cancel          context.CancelFunc
	id, interrupted string
}

func (a *wsActiveResponse) begin(cancel context.CancelFunc) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cancel = cancel
	a.id, a.interrupted = "", ""
}

func (a *wsActiveResponse) observe(kind, id string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch kind {
	case "response.created", "response.in_progress", "response.queued":
		if id != "" {
			a.id = id
		}
	default:
		if provider.ResponseTerminal(kind) {
			a.cancel = nil
		}
	}
}

func (a *wsActiveResponse) interrupt(id string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if id == "" || id != a.id || a.cancel == nil {
		return false
	}
	a.interrupted = id
	a.cancel()
	a.cancel = nil
	return true
}

func (a *wsActiveResponse) end() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cancel = nil
	return a.interrupted
}

// wsSSEBridgeWriter adapts Gateway's HTTP/SSE response output into WebSocket text frames.
type wsSSEBridgeWriter struct {
	tail        provider.ResponseTail
	active      *wsActiveResponse
	socketID    string
	hdr         http.Header
	statusCode  int
	writeText   func([]byte) error
	writeErr    error
	terminal    string
	eventName   string
	whole       bytes.Buffer
	wholeFailed *provider.StreamError
	overLimit   bool
	errBuf      bytes.Buffer
	lineBuf     bytes.Buffer
	dataBuf     bytes.Buffer
}

func (w *wsSSEBridgeWriter) Header() http.Header {
	return w.hdr
}

func (w *wsSSEBridgeWriter) WriteHeader(code int) {
	if w.statusCode == 0 {
		w.statusCode = code
	}
}

func (w *wsSSEBridgeWriter) Write(p []byte) (int, error) {
	if w.statusCode == 0 {
		w.statusCode = http.StatusOK
	}
	if w.statusCode >= 400 {
		if w.errBuf.Len() < 1<<20 {
			w.errBuf.Write(p)
		}
		return len(p), nil
	}
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	// A worker may return a buffered JSON response even for a streaming
	// request. Wait for the whole object, including pretty-printed JSON.
	ct := w.hdr.Get("Content-Type")
	if w.whole.Len() > 0 || w.overLimit || strings.Contains(strings.ToLower(ct), "application/json") ||
		(ct == "" && w.lineBuf.Len() == 0 && w.dataBuf.Len() == 0 && bytes.HasPrefix(bytes.TrimSpace(p), []byte("{"))) {
		if !w.overLimit && w.whole.Len()+len(p) <= 32<<20 {
			w.whole.Write(p)
		} else {
			w.overLimit = true
		}
		return len(p), nil
	}
	for _, b := range p {
		if b == '\n' {
			w.processLine(strings.TrimRight(w.lineBuf.String(), "\r"))
			w.lineBuf.Reset()
		} else {
			w.lineBuf.WriteByte(b)
		}
	}
	return len(p), w.writeErr
}

func (w *wsSSEBridgeWriter) Flush() {}

func (w *wsSSEBridgeWriter) processLine(line string) {
	if line == "" {
		w.flushEvent()
		return
	}
	if name, ok := strings.CutPrefix(line, "event:"); ok {
		w.eventName = strings.TrimSpace(name)
		return
	}
	if strings.HasPrefix(line, ":") {
		return
	}
	if after, ok := strings.CutPrefix(line, "data:"); ok {
		if w.dataBuf.Len() > 0 {
			w.dataBuf.WriteByte('\n')
		}
		w.dataBuf.WriteString(strings.TrimSpace(after))
	}
}

func (w *wsSSEBridgeWriter) flushEvent() {
	data := strings.TrimSpace(w.dataBuf.String())
	w.dataBuf.Reset()
	name := w.eventName
	w.eventName = ""
	if w.terminal != "" || data == "" || data == "[DONE]" || w.writeErr != nil {
		return
	}
	var ev struct {
		Type     string `json:"type"`
		Sequence *int64 `json:"sequence_number"`
		Response provider.ResponseIdentity
	}
	ok, fromEvent := decodeSSEPayload([]byte(data), name, &ev, &ev.Type)
	if !ok {
		return
	}
	if fromEvent {
		var obj map[string]json.RawMessage
		if json.Unmarshal([]byte(data), &obj) != nil || obj == nil {
			return
		}
		obj["type"], _ = json.Marshal(name)
		b, _ := json.Marshal(obj)
		data = string(b)
	}
	if strings.HasPrefix(ev.Type, "response.") {
		w.tail.Observe(ev.Sequence, ev.Response)
	}
	w.sendEvent(ev.Type, ev.Response.ID, []byte(data))
}

func (w *wsSSEBridgeWriter) sendEvent(kind, id string, data []byte) bool {
	if w.active != nil {
		w.active.observe(kind, id)
	}
	if provider.ResponseTerminal(kind) {
		w.terminal = kind
	}
	w.writeErr = w.writeText(data)
	return w.writeErr == nil
}

func (w *wsSSEBridgeWriter) flushTail() {
	if w.whole.Len() > 0 && !w.overLimit && w.writeErr == nil {
		provider.ReplayResponse(w.whole.Bytes(), func(kind string, data []byte) bool {
			if kind == "response.failed" || kind == "error" {
				e := provider.DecodeStreamError(data)
				w.wholeFailed = &e
			}
			return w.sendEvent(kind, "", data)
		})
		w.whole.Reset()
	}
	if w.lineBuf.Len() > 0 {
		w.processLine(strings.TrimRight(w.lineBuf.String(), "\r"))
		w.lineBuf.Reset()
	}
	w.flushEvent()
}

func (w *wsSSEBridgeWriter) finish() {
	if w.statusCode >= 400 {
		var parsed struct {
			Error json.RawMessage `json:"error"`
		}
		if json.Unmarshal(w.errBuf.Bytes(), &parsed) != nil || len(parsed.Error) == 0 || string(parsed.Error) == "null" {
			parsed.Error, _ = json.Marshal(map[string]string{"type": "api_error", "message": strings.TrimSpace(w.errBuf.String())})
		}
		obj := map[string]any{"type": "error", "status": w.statusCode, "error": parsed.Error}
		if headers := provider.ResponseErrorHeaders(w.hdr); len(headers) > 0 {
			obj["headers"] = headers
		}
		frame, _ := json.Marshal(obj)
		w.terminal = "error"
		w.writeErr = w.writeText(frame)
		return
	}
	w.flushTail()
	// If upstream ended prematurely after HTTP 200 without a terminal event, emit response.failed
	// so the WebSocket client does not hang indefinitely waiting for turn completion.
	if w.terminal == "" && w.writeErr == nil {
		w.sendEvent("response.failed", "", w.tail.Cut())
	}
}
