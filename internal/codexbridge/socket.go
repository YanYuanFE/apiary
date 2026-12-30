package codexbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/gorilla/websocket"
)

// A worker owns one account. Bind idle sockets to the gateway caller,
// conversation and request settings, and never multiplex turns on a socket.
type socketKey [32]byte
type codexSocket struct {
	conn     *websocket.Conn
	timer    *time.Timer
	previous string
	prefix   [32]byte
	inputLen int
	output   []socketOutputDigest
}
type socketPool struct {
	limits socketLimits
	mu     sync.Mutex
	idle   map[socketKey]*codexSocket
	closed bool
}

func (p *socketPool) take(key socketKey) *codexSocket {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.idle[key]
	if s != nil {
		delete(p.idle, key)
		s.timer.Stop()
	}
	return s
}

func (p *socketPool) put(key socketKey, s *codexSocket) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.idle[key] != nil || len(p.idle) >= 8 {
		s.conn.Close()
		return
	}
	if p.idle == nil {
		p.idle = make(map[socketKey]*codexSocket)
	}
	p.idle[key] = s
	var timer *time.Timer
	timer = time.AfterFunc(2*time.Minute, func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.idle[key] == s && s.timer == timer {
			delete(p.idle, key)
			s.conn.Close()
		}
	})
	s.timer = timer
}

func (p *socketPool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for k, s := range p.idle {
		s.timer.Stop()
		s.conn.Close()
		delete(p.idle, k)
	}
}

// A nil response and nil error leaves the original request to HTTP. Retry a
// stale connection once with the complete input, before exposing any reply.
func (h *WorkerHandler) socketResponse(req *http.Request, body []byte, scope string) (*http.Response, error) {
	return h.socketResponseWithTurn(req, body, scope, "")
}

func (h *WorkerHandler) socketResponseWithTurn(req *http.Request, body []byte, scope, turnKey string) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	host := strings.ToLower(req.URL.Host)
	if req.Method != http.MethodPost || !strings.HasSuffix(req.URL.Path, "/responses") || h.sockets.limits.skip(host, 0, time.Now()) {
		return nil, nil
	}
	var dialer websocket.Dialer
	var sidecarTr *sidecarTransport
	switch tr := h.cfg.HTTPClient.Transport.(type) {
	case *sidecarTransport:
		sidecarTr = tr
	case *codexTransport:
		// Use the account's proxy-aware raw dialer + rustls/aws-lc-rs uTLS profile for WSS.
		dialer = websocket.Dialer{
			NetDialContext:    tr.dialer.dialRaw,
			NetDialTLSContext: tr.dialer.dialWSTLS,
			HandshakeTimeout:  30 * time.Second,
			EnableCompression: true,
		}
	case *http.Transport:
		// Keep custom transports on HTTP when the dialer cannot honor their settings.
		if tr.DialTLSContext != nil || tr.DialTLS != nil || tr.GetProxyConnectHeader != nil || len(tr.ProxyConnectHeader) > 0 || tr.OnProxyConnectResponse != nil || (tr.Dial != nil && tr.DialContext == nil) {
			return nil, nil
		}
		dialer = websocket.Dialer{NetDialContext: tr.DialContext, Proxy: tr.Proxy, HandshakeTimeout: 30 * time.Second, EnableCompression: true}
		if tr.TLSClientConfig != nil {
			dialer.TLSClientConfig = tr.TLSClientConfig.Clone()
			dialer.TLSClientConfig.NextProtos = []string{"http/1.1"}
		}
	case nil:
		defTr, ok := http.DefaultTransport.(*http.Transport)
		if !ok {
			return nil, nil
		}
		dialer = websocket.Dialer{NetDialContext: defTr.DialContext, Proxy: defTr.Proxy, HandshakeTimeout: 30 * time.Second, EnableCompression: true}
		if defTr.TLSClientConfig != nil {
			dialer.TLSClientConfig = defTr.TLSClientConfig.Clone()
			dialer.TLSClientConfig.NextProtos = []string{"http/1.1"}
		}
	default:
		return nil, nil
	}

	var obj map[string]any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if dec.Decode(&obj) != nil || obj["stream"] != true || obj["type"] != nil {
		return nil, nil
	}
	input, ok := obj["input"].([]any)
	if !ok {
		return nil, nil
	}
	delete(obj, "input")
	meta, _ := obj["client_metadata"].(map[string]any)
	delete(obj, "client_metadata")
	header := req.Header.Clone()
	header.Del("Content-Type")
	header.Del("Accept")
	header.Set("OpenAI-Beta", "responses_websockets=2026-02-06")
	header.Set("x-responsesapi-include-timing-metrics", "true")
	key := socketKey(socketDigest([]any{
		req.URL.String(), scope, header.Get("Session-Id"), header.Get("Chatgpt-Account-Id"),
		header.Get("Authorization"), header.Get("User-Agent"), header.Get("X-OpenAI-Subagent"),
		header.Get("X-Codex-Parent-Thread-Id"), header.Get("X-Codex-Window-Id"),
		header.Get("X-Codex-Beta-Features"), obj,
	}))
	if ts := header.Get("X-Codex-Turn-State"); ts != "" {
		if meta == nil {
			meta = make(map[string]any)
		}
		meta["x-codex-turn-state"] = ts
		header.Del("X-Codex-Turn-State")
	}
	if strings.EqualFold(header.Get(liteHeader), "true") {
		if meta == nil {
			meta = make(map[string]any)
		}
		if _, exists := meta[liteMetadata]; !exists {
			meta[liteMetadata] = "true"
		}
	}
	header.Del(liteHeader)
	if meta == nil {
		meta = make(map[string]any, 6)
	}
	// Official Codex WS response.create frames carry canonical client_metadata fields.
	for _, pair := range [][2]string{
		{"x-codex-installation-id", header.Get("X-Codex-Installation-Id")},
		{"originator", header.Get("originator")},
		{"session_id", header.Get("session-id")},
		{"thread_id", header.Get("thread-id")},
		{"x-codex-window-id", header.Get("X-Codex-Window-Id")},
	} {
		if v := strings.TrimSpace(pair[1]); v != "" {
			if cur, _ := meta[pair[0]].(string); strings.TrimSpace(cur) == "" {
				meta[pair[0]] = v
			}
		}
	}
	meta["x-codex-ws-stream-request-start-ms"] = strconv.FormatInt(time.Now().UnixMilli(), 10)
	obj["client_metadata"] = meta
	obj["type"] = "response.create"
	obj["input"] = input
	model, _ := obj["model"].(string)
	turn := socketTurn{
		model: model,
		pool:  &h.sockets,
		host:  host,
		key:   key,
		input: input,
		keep:  header.Get("Session-Id") != "",
		onTurnState: func(ts string) {
			h.saveTurnState(scope, turnKey, ts)
		},
	}
	if s := h.sockets.take(key); s != nil {
		after := ""
		if delta := s.delta(input); delta != nil {
			after = s.previous
			obj["previous_response_id"] = after
			obj["input"] = delta
		}
		msg, err := marshalOrderedResponseCreate(obj)
		if err != nil || h.sockets.limits.skip(host, len(msg), time.Now()) {
			s.conn.Close()
			return nil, err
		}
		res, err := turn.send(req, s, msg, make(http.Header), true, after)
		if res != nil || err != nil {
			return res, err
		}
		delete(obj, "previous_response_id")
		obj["input"] = input
	}
	msg, err := marshalOrderedResponseCreate(obj)
	if err != nil || h.sockets.limits.skip(host, len(msg), time.Now()) {
		return nil, err
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	u := *req.URL
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	default:
		return nil, nil
	}
	h.routingAffinity.mergeHeader(req.URL, header, time.Now())
	var (
		conn      *websocket.Conn
		handshake *http.Response
	)
	if sidecarTr != nil {
		conn, handshake, err = sidecarTr.dialWebSocket(req.Context(), u.String(), header)
	} else {
		conn, handshake, err = dialer.DialContext(req.Context(), u.String(), header)
	}
	if err != nil {
		status := 0
		if handshake != nil {
			if handshake.Header.Get(hdrTransportError) != "" {
				// Sidecar transport/dial error before upstream HTTP response: do not treat as HTTP 502.
				handshake.Body.Close()
			} else if handshake.StatusCode >= 400 && (retryVetoed(handshake.Header) ||
				(isRateOrOverloadStatus(handshake.StatusCode) && hasRetryAfterWait(handshake.Header, nil))) {
				return handshake, nil
			} else {
				status = handshake.StatusCode
				handshake.Body.Close()
			}
		}
		if err := req.Context().Err(); err != nil {
			return nil, err
		}
		if cooldownAfterHandshake(status) {
			h.sockets.limits.remember(host, 0, time.Now())
		}
		return nil, nil
	}
	if handshake != nil {
		h.routingAffinity.capture(req.URL, handshake.Header, time.Now())
	}
	conn.SetReadLimit(16 << 20)
	headers := handshake.Header.Clone()
	// Per-turn model identity must come from frames, even if a history retry
	// wraps the socket stream in another reader.
	headers.Del("OpenAI-Model")
	headers.Del("X-OpenAI-Model")
	return turn.send(req, &codexSocket{conn: conn}, msg, headers, false, "")
}

func retryVetoed(h http.Header) bool {
	return strings.EqualFold(strings.TrimSpace(h.Get("X-Should-Retry")), "false")
}

func isRateOrOverloadStatus(status int) bool {
	return status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable || status == 529
}

func hasRetryAfterWait(h http.Header, body []byte) bool {
	merged := provider.WithCarriedWait(h, body)
	if merged == nil {
		return false
	}
	return strings.TrimSpace(merged.Get("Retry-After")) != "" ||
		strings.TrimSpace(merged.Get("Retry-After-Ms")) != ""
}

type socketTurn struct {
	model       string
	pool        *socketPool
	host        string
	key         socketKey
	input       []any
	keep        bool
	onTurnState func(string)
}

func (t *socketTurn) send(req *http.Request, s *codexSocket, msg []byte, headers http.Header, reused bool, after string) (*http.Response, error) {
	ctx := req.Context()
	stream := &socketStream{turn: t, s: s, stop: context.AfterFunc(ctx, func() { s.conn.Close() })}
	stream.tail.Model = t.model
	var progress responseProgress
	// Never expose content belonging to another history or submit a second
	// generation after progress. Only carry the usage counts across the hop.
	stopTurn := func(code, message string) (*http.Response, error) {
		stream.Close()
		headers.Set("X-Should-Retry", "false")
		headers.Set("Content-Type", "application/json")
		body := map[string]any{"error": provider.StreamError{Code: code, Message: message, Type: "api_error", Status: 502, NoRetry: true}}
		if progress.in+progress.out+progress.cr+progress.cc > 0 {
			body["usage"] = map[string]any{"input_tokens": progress.in, "output_tokens": progress.out, "input_tokens_details": map[string]int64{"cached_tokens": progress.cr, "cache_write_tokens": progress.cc}}
		}
		data, _ := json.Marshal(body)
		return &http.Response{StatusCode: 502, Header: headers, Body: io.NopCloser(bytes.NewReader(data))}, nil
	}
	failed := func(err error) (*http.Response, error) {
		stream.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if retryVetoed(headers) || progress.started {
			return stopTurn("codex_stream_cut", "Codex closed the turn before a valid response.")
		}
		if websocket.IsCloseError(err, websocket.CloseMessageTooBig) {
			t.pool.limits.remember(t.host, len(msg), time.Now())
		}
		return nil, nil
	}
	s.conn.SetWriteDeadline(time.Now().Add(15 * time.Second))
	if err := s.conn.WriteMessage(websocket.TextMessage, msg); err != nil {
		return failed(err)
	}

	// A quota or metadata frame can precede an error or an immediate close.
	// Buffer the prelude so retries never concatenate two responses.
	for range 8 {
		frame, ev, err := readSocketEvent(s.conn)
		if err != nil {
			return failed(err)
		}
		if ev.NoRetry {
			headers.Set("X-Should-Retry", "false")
		}
		switch ev.Type {
		case "codex.response.metadata", "codex.rate_limits", "response.metadata", "keepalive":
			ev.addHeaders(headers)
			progress.observeEnvelope(frame)
			if progress.started {
				headers.Set("X-Should-Retry", "false")
			}
			if ev.Type == "codex.rate_limits" {
				addSocketLimitHeaders(headers, frame)
			}
			stream.enqueue(frame, ev)
			continue
		case "error":
			e := provider.DecodeStreamError(frame)
			ev.addHeaders(headers)
			if e.NoRetry {
				headers.Set("X-Should-Retry", "false")
			}
			// Keep a billable prelude with its terminal event. Returning only
			// the final frame as an HTTP error would drop the earlier usage.
			if progress.started {
				break
			}
			if provider.IsPolicyRefusal(e.Code, e.Type, e.Message) {
				stream.Close()
				headers.Set("Content-Type", "application/json")
				return &http.Response{StatusCode: http.StatusBadRequest, Header: headers, Body: io.NopCloser(bytes.NewReader(frame))}, nil
			}
			// A reused socket can reject a delta with an ordinary 400 or
			// 429. Before exposing a reply, try the full turn once on a
			// fresh connection — EXCEPT when the server gave an explicit
			// Retry-After / reset wait, which must be honored by Gateway
			// cooldown instead of re-hammering the same account immediately.
			carriedWait := hasRetryAfterWait(headers, frame) || e.ResetsInSeconds > 0
			if ((reused && !carriedWait) || e.Code == "websocket_connection_limit_reached" || e.Code == "previous_response_not_found") && !retryVetoed(headers) && !provider.ResponseStarted(frame) {
				return failed(nil)
			}
			if status := ev.errorStatus(); status != 0 {
				stream.Close()
				headers = provider.WithCarriedWait(headers, frame)
				headers.Set("Content-Type", "application/json")
				return &http.Response{StatusCode: status, Header: headers, Body: io.NopCloser(bytes.NewReader(frame))}, nil
			}
		}
		// The official backend can omit the previous id. A conflicting id
		// requires a fresh turn with the complete history.
		if after != "" && ev.Response.Previous != "" && ev.Response.Previous != after &&
			ev.Type != "response.failed" && ev.Response.Error == nil {
			ev.addHeaders(headers)
			progress.observeEnvelope(frame)
			if progress.started || retryVetoed(headers) || ev.Type != "response.created" && ev.Type != "response.in_progress" && ev.Type != "response.queued" {
				return stopTurn("codex_history_conflict", "Codex returned a different previous response for this turn.")
			}
			return failed(nil)
		}
		stream.enqueue(frame, ev)
		break
	}
	headers.Set("Content-Type", "text/event-stream")
	return &http.Response{StatusCode: http.StatusOK, Header: headers, Body: stream, ContentLength: -1}, nil
}

// Convert frames into the SSE stream consumed by the existing relay and
// JSON aggregator. From this point on a broken turn must never be replayed.
type socketStream struct {
	tail     provider.ResponseTail
	turn     *socketTurn
	s        *codexSocket
	stop     func() bool
	done     sync.Once
	pending  bytes.Buffer
	terminal bool
	output   streamedOutput
}

func (r *socketStream) Close() error {
	r.done.Do(func() { r.stop(); r.s.conn.Close() })
	return nil
}

func (r *socketStream) Read(p []byte) (int, error) {
	if r.pending.Len() == 0 && !r.terminal {
		frame, ev, err := readSocketEvent(r.s.conn)
		if err != nil {
			r.Close()
			r.terminal = true
			r.pending.WriteString("event: response.failed\ndata: " + string(r.tail.Cut()) + "\n\n")
		} else {
			r.enqueue(frame, ev)
		}
	}
	return r.pending.Read(p)
}

func (r *socketStream) enqueue(frame []byte, ev socketEvent) {
	if (ev.Type == "codex.response.metadata" || ev.Type == "response.metadata") && r.turn.onTurnState != nil {
		metaHdr := make(http.Header)
		ev.addHeaders(metaHdr)
		if ts := strings.TrimSpace(metaHdr.Get("x-codex-turn-state")); ts != "" {
			r.turn.onTurnState(ts)
		}
	}
	if strings.HasPrefix(ev.Type, "response.") {
		r.tail.Observe(ev.Sequence, ev.Response.ResponseIdentity)
	}
	r.pending.WriteString("event: ")
	r.pending.WriteString(ev.Type)
	r.pending.WriteString("\ndata: ")
	r.pending.Write(frame)
	r.pending.WriteString("\n\n")
	switch ev.Type {
	case "response.output_item.done":
		var item responseEvent
		if json.Unmarshal(frame, &item) == nil {
			r.output.collect(item)
		}
	case "response.completed":
		if len(ev.Response.Output) == 0 {
			for _, raw := range r.output.ordered() {
				var item any
				d := json.NewDecoder(bytes.NewReader(raw))
				d.UseNumber()
				if d.Decode(&item) == nil {
					ev.Response.Output = append(ev.Response.Output, item)
				}
			}
		}
		r.terminal = true
		r.done.Do(func() {
			if !r.stop() || !r.turn.keep || ev.Response.ID == "" || len(ev.Response.Output) == 0 || ev.Response.Status == "failed" || ev.Response.Status == "incomplete" || ev.Response.Status == "cancelled" || ev.Response.Error != nil {
				r.s.conn.Close()
				return
			}
			r.s.remember(ev.Response.ID, r.turn.input, ev.Response.Output)
			r.turn.pool.put(r.turn.key, r.s)
		})
	default:
		if provider.ResponseTerminal(ev.Type) {
			r.terminal = true
			r.Close()
		}
	}
}

type socketEvent struct {
	NoRetry    bool
	Sequence   *int64 `json:"sequence_number"`
	Type       string
	Status     json.RawMessage
	StatusCode json.RawMessage `json:"status_code"`
	Headers    map[string]any
	Error      any
	Response   struct {
		provider.ResponseIdentity
		Status   string
		Error    any
		Previous string `json:"previous_response_id"`
		Output   []any
	}
}

// Both numeric and quoted status codes describe an application error.
// An unfamiliar status must not turn a refusal into a transport retry.
func (ev socketEvent) errorStatus() int {
	for _, raw := range []json.RawMessage{ev.Status, ev.StatusCode} {
		if n, err := strconv.Atoi(strings.Trim(string(raw), `"`)); err == nil && n >= 400 && n <= 599 {
			return n
		}
	}
	return 0
}

func (ev socketEvent) addHeaders(header http.Header) {
	veto := retryVetoed(header)
	nested, _ := ev.Error.(map[string]any)
	errorHeaders, _ := nested["headers"].(map[string]any)
	for _, fields := range []map[string]any{ev.Headers, errorHeaders} {
		for k, v := range fields {
			if strings.EqualFold(k, "X-Should-Retry") && strings.EqualFold(strings.TrimSpace(fmt.Sprint(v)), "false") {
				veto = true
			}
			switch s := v.(type) {
			case string:
				header.Set(k, s)
			case json.Number:
				header.Set(k, s.String())
			}
		}
	}
	if veto {
		header.Set("X-Should-Retry", "false")
	}
}

func readSocketEvent(conn *websocket.Conn) ([]byte, socketEvent, error) {
	for {
		var ev socketEvent
		kind, raw, err := conn.ReadMessage()
		if err != nil {
			return nil, ev, err
		}
		if kind != websocket.TextMessage {
			continue
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, raw); err != nil {
			return nil, ev, err
		}
		dec := json.NewDecoder(bytes.NewReader(compact.Bytes()))
		dec.UseNumber()
		// A valid error frame stays an application refusal even if an
		// optional field has an unfamiliar shape.
		err = dec.Decode(&ev)
		if ev.Type == "" || strings.ContainsAny(ev.Type, "\r\n") ||
			(err != nil && ev.Type != "error" && ev.Type != "response.failed") {
			return nil, ev, errors.New("invalid Codex socket event")
		}
		if ev.Type == "responsesapi.websocket_timing" {
			continue
		}
		return compact.Bytes(), ev, nil
	}
}

// officialResponseCreateKeyOrder matches official Codex CLI's response.create wire key order
// (openai/codex rust-v0.180.0 codex-api/src/common.rs ResponseCreateWsRequest).
var officialResponseCreateKeyOrder = []string{
	"type",
	"model",
	"stream",
	"service_tier",
	"instructions",
	"previous_response_id",
	"input",
	"tools",
	"tool_choice",
	"parallel_tool_calls",
	"reasoning",
	"store",
	"stream_options",
	"include",
	"prompt_cache_key",
	"prompt_cache_options",
	"text",
	"generate",
	"client_metadata",
	"access_programs",
	"request_country",
}

// marshalOrderedResponseCreate serializes a response.create payload with official top-level key
// ordering instead of Go's alphabetical map[string]any ordering.
func marshalOrderedResponseCreate(obj map[string]any) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	written := make(map[string]bool, len(obj))
	first := true
	writeEntry := func(k string, v any) error {
		keyBytes, err := json.Marshal(k)
		if err != nil {
			return err
		}
		valBytes, err := json.Marshal(v)
		if err != nil {
			return err
		}
		if !first {
			buf.WriteByte(',')
		}
		first = false
		buf.Write(keyBytes)
		buf.WriteByte(':')
		buf.Write(valBytes)
		return nil
	}

	for _, k := range officialResponseCreateKeyOrder {
		v, ok := obj[k]
		if !ok {
			continue
		}
		if err := writeEntry(k, v); err != nil {
			return nil, err
		}
		written[k] = true
	}

	if len(written) < len(obj) {
		extra := make([]string, 0, len(obj)-len(written))
		for k := range obj {
			if !written[k] {
				extra = append(extra, k)
			}
		}
		sort.Strings(extra)
		for _, k := range extra {
			if err := writeEntry(k, obj[k]); err != nil {
				return nil, err
			}
		}
	}

	buf.WriteByte('}')
	return buf.Bytes(), nil
}
