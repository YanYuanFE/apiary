package codexbridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var wsUpgrader = websocket.Upgrader{
	ReadBufferSize:  64 << 10,
	WriteBufferSize: 64 << 10,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

func (h *WorkerHandler) handleResponsesWS(w http.ResponseWriter, r *http.Request) {
	scopeKey := strings.TrimSpace(r.Header.Get("X-Apiary-Gateway-Key-Id"))
	upConn, resp, err := h.dialUpstreamWS(r.Context(), r, false)
	if err != nil && resp != nil && resp.StatusCode == http.StatusUnauthorized {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		upConn, resp, err = h.dialUpstreamWS(r.Context(), r, true)
	}
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		status := http.StatusBadGateway
		if resp != nil && resp.StatusCode >= 400 {
			status = resp.StatusCode
		}
		writeErr(w, status, "api_error", "codex_ws_dial_error", err.Error())
		return
	}
	defer upConn.Close()

	clientConn, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	h.wsMu.Lock()
	if h.wsClosing {
		h.wsMu.Unlock()
		_ = clientConn.Close()
		return
	}
	if h.wsConns == nil {
		h.wsConns = make(map[*websocket.Conn]struct{})
	}
	h.wsConns[clientConn] = struct{}{}
	h.wsWG.Add(1)
	h.wsMu.Unlock()
	defer func() {
		h.wsMu.Lock()
		delete(h.wsConns, clientConn)
		h.wsMu.Unlock()
		_ = clientConn.Close()
		h.wsWG.Done()
	}()

	var (
		clientWriteMu sync.Mutex
		lastMu        sync.Mutex
		lastInst      string
		lastIn        []any
	)
	writeClient := func(mt int, data []byte) error {
		clientWriteMu.Lock()
		defer clientWriteMu.Unlock()
		return clientConn.WriteMessage(mt, data)
	}

	errCh := make(chan error, 2)

	// Client -> Upstream
	go func() {
		for {
			mt, msg, rerr := clientConn.ReadMessage()
			if rerr != nil {
				errCh <- rerr
				return
			}
			outMsg := msg
			if mt == websocket.TextMessage {
				if rewritten, inst, inp, handled, perr := h.rewriteWSClientFrame(r.Context(), scopeKey, msg); perr != nil {
					errFrame, _ := json.Marshal(map[string]any{
						"type": "error",
						"error": map[string]any{
							"type":    "invalid_request_error",
							"message": perr.Error(),
						},
					})
					if werr := writeClient(websocket.TextMessage, errFrame); werr != nil {
						errCh <- werr
						return
					}
					continue
				} else if handled {
					outMsg = rewritten
					lastMu.Lock()
					lastInst = inst
					lastIn = inp
					lastMu.Unlock()
				}
			}
			if werr := upConn.WriteMessage(mt, outMsg); werr != nil {
				errCh <- werr
				return
			}
		}
	}()

	// Upstream -> Client
	go func() {
		for {
			mt, msg, rerr := upConn.ReadMessage()
			if rerr != nil {
				errCh <- rerr
				return
			}
			if mt == websocket.TextMessage {
				if respID, outItems := extractCompletedResponse(msg); respID != "" {
					lastMu.Lock()
					inst, inp := lastInst, lastIn
					lastMu.Unlock()
					sharedPrevResponses.Save(scopeKey, respID, inst, inp, outItems, time.Now())
				}
			}
			if werr := writeClient(mt, msg); werr != nil {
				errCh <- werr
				return
			}
		}
	}()

	select {
	case <-errCh:
	case <-r.Context().Done():
	}
}

func (h *WorkerHandler) dialUpstreamWS(ctx context.Context, orig *http.Request, forceRefresh bool) (*websocket.Conn, *http.Response, error) {
	tok, accountID, err := h.tm.Token(ctx, forceRefresh)
	if err != nil {
		return nil, nil, err
	}
	base := strings.TrimRight(h.cfg.CodexBaseURL, "/") + "/responses"
	u, err := url.Parse(base)
	if err != nil {
		return nil, nil, err
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}
	if orig.URL.RawQuery != "" {
		u.RawQuery = orig.URL.RawQuery
	}

	dialer := websocket.Dialer{
		HandshakeTimeout: 20 * time.Second,
	}
	if tr, ok := h.cfg.HTTPClient.Transport.(*http.Transport); ok && tr != nil {
		dialer.Proxy = tr.Proxy
		dialer.TLSClientConfig = tr.TLSClientConfig
		dialer.NetDialContext = tr.DialContext
	}

	hdr := make(http.Header)
	hdr.Set("Authorization", "Bearer "+tok)
	if accountID != "" {
		hdr.Set("chatgpt-account-id", accountID)
	}
	hdr.Set("OpenAI-Beta", "responses=experimental")
	ver := h.cfg.CodexVersion
	if v := strings.TrimSpace(orig.Header.Get("version")); v != "" {
		ver = v
	}
	hdr.Set("version", ver)
	ApplyClientHeaders(hdr, ver, h.cfg.ClientKind)
	if sid := strings.TrimSpace(orig.Header.Get("session-id")); sid != "" {
		hdr.Set("session-id", sid)
		hdr.Set("thread-id", sid)
	}

	return dialer.DialContext(ctx, u.String(), hdr)
}

func (h *WorkerHandler) rewriteWSClientFrame(ctx context.Context, scopeKey string, raw []byte) ([]byte, string, []any, bool, error) {
	var env map[string]any
	if err := json.Unmarshal(raw, &env); err != nil || env == nil {
		return raw, "", nil, false, nil
	}
	typ, _ := env["type"].(string)
	if typ != "response.create" {
		return raw, "", nil, false, nil
	}

	// OpenAI Responses WS sends either top-level fields on response.create or nested under "response".
	if nested, ok := env["response"].(map[string]any); ok && nested != nil {
		nb, err := json.Marshal(nested)
		if err != nil {
			return raw, "", nil, false, err
		}
		prepared, err := h.prepareResponsesRequest(ctx, scopeKey, nb)
		if err != nil {
			return nil, "", nil, false, err
		}
		var norm map[string]any
		if err := json.Unmarshal(prepared.body, &norm); err != nil {
			return nil, "", nil, false, err
		}
		delete(norm, "stream")
		env["response"] = norm
		out, err := json.Marshal(env)
		return out, prepared.instructions, prepared.inputItems, true, err
	}

	prepared, err := h.prepareResponsesRequest(ctx, scopeKey, raw)
	if err != nil {
		return nil, "", nil, false, err
	}
	var norm map[string]any
	if err := json.Unmarshal(prepared.body, &norm); err != nil {
		return nil, "", nil, false, err
	}
	norm["type"] = "response.create"
	delete(norm, "stream")
	out, err := json.Marshal(norm)
	return out, prepared.instructions, prepared.inputItems, true, err
}
