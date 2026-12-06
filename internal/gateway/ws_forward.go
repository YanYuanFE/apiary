package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/codexbridge"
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
	defer clientConn.Close()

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

	type wsReadItem struct {
		mt  int
		msg []byte
		err error
	}
	readCh := make(chan wsReadItem, 1)
	go func() {
		for {
			mt, msg, rerr := clientConn.ReadMessage()
			readCh <- wsReadItem{mt: mt, msg: msg, err: rerr}
			if rerr != nil {
				return
			}
		}
	}()

	for {
		select {
		case <-r.Context().Done():
			return
		case item := <-readCh:
			if item.err != nil {
				return
			}
			if item.mt != websocket.TextMessage {
				continue
			}

			postBody, warmupModel, warmupInst, warmupInput, isWarmup, err := buildHTTPBodyFromWSFrame(item.msg, queryModel)
			if err != nil {
				if writeWSErr(http.StatusBadRequest, "invalid_request_error", "invalid_request", err.Error()) != nil {
					return
				}
				continue
			}

			if isWarmup {
				// Re-verify live key authorization before accepting warmup, and persist the warmup
				// input under previous_response_id so the next turn can continue seamlessly.
				liveKey, kerr := gw.Store.LookupGatewayKey(r.Context(), rawAPIKey)
				if kerr != nil {
					_ = writeWSErr(http.StatusUnauthorized, "authentication_error", "invalid_api_key", "Gateway key is revoked or invalid.")
					return
				}
				respID := fmt.Sprintf("resp_ws_%d", time.Now().UnixNano())
				codexbridge.SaveWarmupResponse(liveKey.ID, respID, warmupInst, warmupInput)
				createdFrame, _ := json.Marshal(map[string]any{
					"type": "response.created",
					"response": map[string]any{
						"id":     respID,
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
					"type": "response.completed",
					"response": map[string]any{
						"id":     respID,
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
			turnReq := r.Clone(r.Context())
			turnReq.Method = http.MethodPost
			turnReq.URL.Path = "/v1/responses"
			turnReq.Header = r.Header.Clone()
			turnReq.Header.Del("Upgrade")
			turnReq.Header.Del("Connection")
			turnReq.Header.Del("Sec-WebSocket-Key")
			turnReq.Header.Del("Sec-WebSocket-Version")
			turnReq.Header.Del("Sec-WebSocket-Extensions")
			turnReq.Header.Set("Content-Type", "application/json")
			turnReq.Body = newBytesReadCloser(postBody)
			turnReq.ContentLength = int64(len(postBody))

			bridge := &wsSSEBridgeWriter{
				hdr:       make(http.Header),
				writeText: writeText,
			}
			gw.handleTurn(bridge, turnReq)
			bridge.finish()

			// If key was revoked (401) or write to client failed, terminate the WebSocket immediately.
			if bridge.writeErr != nil || bridge.statusCode == http.StatusUnauthorized {
				return
			}
		}
	}
}

// buildHTTPBodyFromWSFrame converts a WebSocket `response.create` frame (top-level or nested
// under `response`) into a canonical HTTP POST /v1/responses JSON payload with `stream: true`.
func buildHTTPBodyFromWSFrame(raw []byte, fallbackModel string) (postBody []byte, model, instructions string, warmupInput []any, isWarmup bool, err error) {
	var env map[string]any
	if err := json.Unmarshal(raw, &env); err != nil || env == nil {
		return nil, "", "", nil, false, fmt.Errorf("response.create must be a JSON object")
	}
	typ, _ := env["type"].(string)
	if typ != "response.create" {
		return nil, "", "", nil, false, fmt.Errorf("unsupported WebSocket event type %q (expected response.create)", typ)
	}

	payload := env
	if nested, ok := env["response"].(map[string]any); ok && nested != nil {
		payload = nested
	} else {
		delete(payload, "type")
	}

	m, _ := payload["model"].(string)
	m = strings.TrimSpace(m)
	if m == "" && fallbackModel != "" {
		m = fallbackModel
		payload["model"] = m
	}

	if gen, ok := payload["generate"].(bool); ok && !gen {
		inst, _ := payload["instructions"].(string)
		var items []any
		switch in := payload["input"].(type) {
		case string:
			items = []any{map[string]any{
				"type":    "message",
				"role":    "user",
				"content": []any{map[string]any{"type": "input_text", "text": in}},
			}}
		case []any:
			items = in
		case map[string]any:
			items = []any{in}
		}
		return nil, m, inst, items, true, nil
	}
	delete(payload, "generate")
	payload["stream"] = true

	b, err := json.Marshal(payload)
	if err != nil {
		return nil, "", "", nil, false, err
	}
	return b, m, "", nil, false, nil
}

type bytesReadCloser struct {
	*bytes.Reader
}

func newBytesReadCloser(b []byte) *bytesReadCloser {
	return &bytesReadCloser{Reader: bytes.NewReader(b)}
}

func (b *bytesReadCloser) Close() error { return nil }

// wsSSEBridgeWriter adapts Gateway's HTTP/SSE response output into WebSocket text frames.
type wsSSEBridgeWriter struct {
	hdr        http.Header
	statusCode int
	writeText  func([]byte) error
	writeErr   error
	errBuf     bytes.Buffer
	lineBuf    bytes.Buffer
	dataBuf    bytes.Buffer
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
	if strings.HasPrefix(line, ":") || strings.HasPrefix(line, "event:") {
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
	if data == "" || data == "[DONE]" || w.writeErr != nil {
		return
	}
	w.writeErr = w.writeText([]byte(data))
}

func (w *wsSSEBridgeWriter) finish() {
	if w.statusCode >= 400 {
		var parsed struct {
			Error json.RawMessage `json:"error"`
		}
		var frame []byte
		if json.Unmarshal(w.errBuf.Bytes(), &parsed) == nil && len(parsed.Error) > 0 {
			frame, _ = json.Marshal(map[string]any{
				"type":   "error",
				"status": w.statusCode,
				"error":  parsed.Error,
			})
		} else {
			frame, _ = json.Marshal(map[string]any{
				"type":   "error",
				"status": w.statusCode,
				"error": map[string]any{
					"type":    "api_error",
					"message": strings.TrimSpace(w.errBuf.String()),
				},
			})
		}
		w.writeErr = w.writeText(frame)
		return
	}
	if w.lineBuf.Len() > 0 {
		w.processLine(strings.TrimRight(w.lineBuf.String(), "\r"))
		w.lineBuf.Reset()
	}
	w.flushEvent()
}
