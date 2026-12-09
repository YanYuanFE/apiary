package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

type parkedMetadataKey struct{}
type usageMetadataKey struct{}
type errorMetadataKey struct{}
type internalSessionKey struct{}

// ParkedCallback is attached to request context by Gateway so streaming Worker responses
// can register parked (callID, sessionID) routes in real time as SSE chunks flow through.
type ParkedCallback func(callID, sessionID string)

// UsageCallback reports per-turn token usage parsed from Worker headers or SSE metadata comments.
type UsageCallback func(inputTokens, outputTokens, cacheCreateTokens, cacheReadTokens int64)

// ErrorCallback captures structured and raw upstream error details before a retryable early return
// so request_logs and 403 classification retain the exact upstream refusal reason.
type ErrorCallback func(errCode, errMsg, rawBody string)

func withParkedCallback(ctx context.Context, fn ParkedCallback) context.Context {
	return context.WithValue(ctx, parkedMetadataKey{}, fn)
}

func getParkedCallback(ctx context.Context) ParkedCallback {
	fn, _ := ctx.Value(parkedMetadataKey{}).(ParkedCallback)
	return fn
}

func withUsageCallback(ctx context.Context, fn UsageCallback) context.Context {
	return context.WithValue(ctx, usageMetadataKey{}, fn)
}

func getUsageCallback(ctx context.Context) UsageCallback {
	fn, _ := ctx.Value(usageMetadataKey{}).(UsageCallback)
	return fn
}

func withErrorCallback(ctx context.Context, fn ErrorCallback) context.Context {
	return context.WithValue(ctx, errorMetadataKey{}, fn)
}

func getErrorCallback(ctx context.Context) ErrorCallback {
	fn, _ := ctx.Value(errorMetadataKey{}).(ErrorCallback)
	return fn
}

func withInternalSessionID(ctx context.Context, sessionID string) context.Context {
	if sessionID == "" {
		return ctx
	}
	return context.WithValue(ctx, internalSessionKey{}, sessionID)
}

func getInternalSessionID(ctx context.Context) string {
	s, _ := ctx.Value(internalSessionKey{}).(string)
	return s
}

// NewUnixWorkerForwarder creates a streaming Forwarder that proxies turns over each
// Hive Pod's dedicated host-side Unix socket with pooled per-pod HTTP transports.
func NewUnixWorkerForwarder(dataDir string) Forwarder {
	fwd, _ := NewManagedUnixWorkerForwarder(dataDir)
	return fwd
}

// NewManagedUnixWorkerForwarder returns both the streaming Forwarder and an account transport
// cleanup function so deleted or rotated Hive Pods immediately close and release their idle HTTP clients.
func NewManagedUnixWorkerForwarder(dataDir string) (Forwarder, func(accountID string)) {
	var (
		mu      sync.Mutex
		clients = make(map[string]*http.Client)
	)
	purgeClient := func(accountID string) {
		if accountID == "" {
			return
		}
		mu.Lock()
		c := clients[accountID]
		delete(clients, accountID)
		mu.Unlock()
		if c != nil {
			c.CloseIdleConnections()
		}
	}
	getClient := func(accountID string) *http.Client {
		mu.Lock()
		defer mu.Unlock()
		if c, ok := clients[accountID]; ok {
			return c
		}
		sockPath := claudebridge.WorkerSocketPath(dataDir, accountID)
		c := &http.Client{
			Transport: &http.Transport{
				DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(dctx, "unix", sockPath)
				},
				MaxIdleConns:          8,
				MaxIdleConnsPerHost:   8,
				IdleConnTimeout:       90 * time.Second,
				ResponseHeaderTimeout: 5 * time.Minute,
			},
		}
		clients[accountID] = c
		return c
	}

	forward := func(ctx context.Context, seat scheduler.Seat, origReq *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
		client := getClient(seat.AccountID)

		if strings.HasSuffix(origReq.URL.Path, "/responses/compact") {
			if seat.Provider != "" && seat.Provider != provider.ProviderCodex {
				writeErr(w, http.StatusBadRequest, "invalid_request_error", "unsupported_endpoint", "/v1/responses/compact is only supported for Codex accounts")
				return http.StatusBadRequest, false
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://worker/v1/responses/compact", bytes.NewReader(body))
			if err != nil {
				return http.StatusInternalServerError, false
			}
			req.Header.Set("Content-Type", "application/json")
			if gk := strings.TrimSpace(origReq.Header.Get("X-Apiary-Gateway-Key-Id")); gk != "" {
				req.Header.Set("X-Apiary-Gateway-Key-Id", gk)
			}
			if v := strings.TrimSpace(origReq.Header.Get("version")); v != "" {
				req.Header.Set("version", v)
			}
			if cs := firstNonEmpty(origReq.Header.Get("Session-Id"), origReq.Header.Get("session-id"), origReq.Header.Get("session_id")); cs != "" {
				req.Header.Set("Session-Id", cs)
			}
			resp, err := client.Do(req)
			if err != nil {
				return http.StatusBadGateway, true
			}
			defer resp.Body.Close()
			if onUsage := getUsageCallback(ctx); onUsage != nil {
				if rawUsage := strings.TrimSpace(resp.Header.Get("X-Apiary-Usage")); rawUsage != "" {
					inTok, outTok, ccTok, crTok := parseUsageFields(rawUsage, ",")
					onUsage(inTok, outTok, ccTok, crTok)
				}
			}
			if onQuota := getQuotaCallback(ctx); onQuota != nil {
				if rawQuota := strings.TrimSpace(resp.Header.Get("X-Apiary-Quota")); rawQuota != "" {
					var rep provider.UsageReport
					if json.Unmarshal([]byte(rawQuota), &rep) == nil {
						onQuota(&rep)
					}
				}
			}
			// Decide retryability BEFORE writing headers/body to the client so failover never
			// concatenates two responses into one HTTP body.
			if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == 529 || resp.StatusCode >= 500 {
				return resp.StatusCode, true
			}
			const maxCompactRespBytes = 32 << 20
			respBody, rerr := io.ReadAll(io.LimitReader(resp.Body, maxCompactRespBytes+1))
			if rerr != nil {
				writeErr(w, http.StatusBadGateway, "api_error", "compact_read_error", rerr.Error())
				return http.StatusBadGateway, false
			}
			if len(respBody) > maxCompactRespBytes {
				writeErr(w, http.StatusBadGateway, "api_error", "compact_response_too_large", "compaction response exceeded 32 MiB limit")
				return http.StatusBadGateway, false
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(resp.StatusCode)
			_, _ = w.Write(respBody)
			return resp.StatusCode, false
		}

		fromProto := provider.ProtocolForPath(origReq.URL.Path)
		toProto := fromProto
		if seat.Provider != "" {
			toProto = seat.Provider.NativeProtocol()
		}
		var reqMeta struct {
			Model string `json:"model"`
		}
		_ = json.Unmarshal(body, &reqMeta)
		_, strippedModel := provider.InferProvider(reqMeta.Model)

		sendBody, clientStream, terr := TranslateRequestBody(fromProto, toProto, body, strippedModel)
		if terr != nil {
			writeErr(w, http.StatusBadRequest, "invalid_request_error", "protocol_translate_error", terr.Error())
			return http.StatusBadRequest, false
		}
		targetPath := origReq.URL.Path
		if fromProto != toProto {
			targetPath = toProto.EndpointPath()
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://worker"+targetPath, bytes.NewReader(sendBody))
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "api_error", "forward_build_error", err.Error())
			return http.StatusInternalServerError, false
		}
		req.Header.Set("Content-Type", "application/json")
		if reqID := strings.TrimSpace(origReq.Header.Get("X-Request-Id")); reqID != "" {
			req.Header.Set("X-Request-Id", reqID)
		}
		// Only propagate server-verified internal session ID and gateway key ID, never untrusted client headers!
		if sid := getInternalSessionID(ctx); sid != "" {
			req.Header.Set("X-Apiary-Session-Id", sid)
		}
		if gk := strings.TrimSpace(origReq.Header.Get("X-Apiary-Gateway-Key-Id")); gk != "" {
			req.Header.Set("X-Apiary-Gateway-Key-Id", gk)
		}
		if v := strings.TrimSpace(origReq.Header.Get("version")); v != "" {
			req.Header.Set("version", v)
		}
		if cs := firstNonEmpty(origReq.Header.Get("Session-Id"), origReq.Header.Get("session-id"), origReq.Header.Get("session_id")); cs != "" {
			req.Header.Set("Session-Id", cs)
		}
		if tm := strings.TrimSpace(origReq.Header.Get("X-Codex-Turn-Metadata")); tm != "" {
			req.Header.Set("X-Codex-Turn-Metadata", tm)
		}
		if ts := strings.TrimSpace(origReq.Header.Get("X-Codex-Turn-State")); ts != "" {
			req.Header.Set("X-Codex-Turn-State", ts)
		}

		resp, err := client.Do(req)
		if err != nil {
			// If caller disconnected (499), never failover to another account.
			if ctx.Err() != nil {
				return 499, false
			}
			// Only retry on another Hive Pod if the Unix socket dial itself failed (request never accepted by worker).
			var opErr *net.OpError
			if errors.As(err, &opErr) && opErr.Op == "dial" {
				return http.StatusServiceUnavailable, true
			}
			writeErr(w, http.StatusGatewayTimeout, "api_error", "upstream_timeout",
				"Hive worker timed out or closed connection before response headers.")
			return http.StatusGatewayTimeout, false
		}
		defer resp.Body.Close()

		onParked := getParkedCallback(ctx)
		onUsage := getUsageCallback(ctx)
		onQuota := getQuotaCallback(ctx)
		// Always extract quota metadata BEFORE early-returning on 429/503/529 so 429
		// responses still persist real reset_at / exhausted pool windows.
		if onQuota != nil {
			if rawQuota := strings.TrimSpace(resp.Header.Get("X-Apiary-Quota")); rawQuota != "" {
				var rep provider.UsageReport
				if json.Unmarshal([]byte(rawQuota), &rep) == nil {
					onQuota(&rep)
				}
			} else if seat.Provider == provider.ProviderAgy && resp.StatusCode == http.StatusTooManyRequests {
				if ra := strings.TrimSpace(resp.Header.Get("Retry-After")); ra != "" {
					if secs, perr := strconv.Atoi(ra); perr == nil && secs > 0 {
						const maxResetSeconds = 7 * 24 * 3600
						if secs > maxResetSeconds {
							secs = maxResetSeconds
						}
						modelForPool := strippedModel
						if modelForPool == "" {
							modelForPool = reqMeta.Model
						}
						poolName := provider.ModelPool(seat.Provider, modelForPool)
						onQuota(&provider.UsageReport{
							UsageScope: "partial",
							Windows: []provider.UsageWindow{{
								Name:        poolName,
								Pool:        poolName,
								Utilization: 100,
								ResetsAt:    time.Now().UTC().Add(time.Duration(secs) * time.Second).Format(time.RFC3339),
							}},
						})
					}
				}
			}
		}

		// Retryable per-account or upstream failures before any response bytes are committed:
		// 401/402/403 (account auth/credits/forbidden), 429/529/503 (rate/overload), 500/502/504 (upstream 5xx).
		// 400 client/safety policy errors are NEVER retried.
		switch resp.StatusCode {
		case http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden,
			http.StatusTooManyRequests, http.StatusServiceUnavailable, 529,
			http.StatusInternalServerError, http.StatusBadGateway, http.StatusGatewayTimeout:
			if onErr := getErrorCallback(ctx); onErr != nil {
				rawSnippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
				eCode, eMsg := parseUpstreamErrorBody(rawSnippet)
				rawStr := strings.TrimSpace(string(rawSnippet))
				if len(rawStr) > 1024 {
					rawStr = rawStr[:1024]
				}
				onErr(eCode, eMsg, rawStr)
			}
			return resp.StatusCode, true
		}

		if onParked != nil {
			respSid := strings.TrimSpace(resp.Header.Get("X-Apiary-Session-Id"))
			if rawIDs := strings.TrimSpace(resp.Header.Get("X-Apiary-Tool-Call-Id")); rawIDs != "" {
				for _, cid := range strings.Split(rawIDs, ",") {
					if cid = strings.TrimSpace(cid); cid != "" {
						onParked(cid, respSid)
					}
				}
			}
		}
		if onUsage != nil {
			if rawUsage := strings.TrimSpace(resp.Header.Get("X-Apiary-Usage")); rawUsage != "" {
				inTok, outTok, ccTok, crTok := parseUsageFields(rawUsage, ",")
				onUsage(inTok, outTok, ccTok, crTok)
			}
		}

		isSSE := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
		if isSSE && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			peek := peekSSEBeforeCommitWithTimeout(ctx, resp.Body, defaultSSEPeekTTL)
			if ctx.Err() != nil {
				return 499, false
			}
			if peek.failed {
				switch peek.status {
				case 529, http.StatusTooManyRequests, http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusPaymentRequired:
					// Retryable pre-content stream failure (e.g. Codex server_is_overloaded, 429, 402, 502):
					// nothing has been written to w yet, so gateway can failover/retry transparently.
					if onErr := getErrorCallback(ctx); onErr != nil {
						onErr(peek.errCode, peek.errMsg, peek.errMsg)
					}
					return peek.status, true
				case http.StatusBadRequest:
					writeErr(w, http.StatusBadRequest, "invalid_request_error", firstNonEmpty(peek.errCode, "invalid_request_error"), peek.errMsg)
					return http.StatusBadRequest, false
				}
			}
			restBody := peek.rest
			if restBody != nil {
				defer restBody.Close()
			} else {
				restBody = resp.Body
			}
			resp.Body = struct {
				io.Reader
				io.Closer
			}{
				Reader: io.MultiReader(bytes.NewReader(peek.buffered), restBody),
				Closer: restBody,
			}
		}

		if fromProto != toProto && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			for k, vals := range resp.Header {
				lk := strings.ToLower(k)
				if strings.HasPrefix(lk, "x-apiary-") || lk == "content-type" || lk == "content-length" ||
					lk == "x-codex-turn-state" || lk == "x-openai-codex-luna-reserve" {
					continue
				}
				for _, v := range vals {
					w.Header().Add(k, v)
				}
			}
			modelForReply := strippedModel
			if modelForReply == "" {
				modelForReply = reqMeta.Model
			}
			TranslateUpstreamResponse(ctx, fromProto, toProto, modelForReply, clientStream, resp, w, onParked, onUsage, onQuota)
			if ctx.Err() != nil {
				return 499, false
			}
			return resp.StatusCode, false
		}

		for k, vals := range resp.Header {
			// Strip internal X-Apiary-* and account-bound Codex routing headers before writing to external callers.
			lk := strings.ToLower(k)
			if strings.HasPrefix(lk, "x-apiary-") || lk == "x-codex-turn-state" || lk == "x-openai-codex-luna-reserve" {
				continue
			}
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)

		if isSSE {
			streamWithKeepalive(ctx, w, resp.Body, onParked, onUsage, onQuota)
			return resp.StatusCode, false
		}
		_, _ = io.Copy(w, resp.Body)
		return resp.StatusCode, false
	}
	return forward, purgeClient
}

func streamWithKeepalive(ctx context.Context, w http.ResponseWriter, src io.ReadCloser, onParked ParkedCallback, onUsage UsageCallback, onQuota QuotaCallback) {
	flusher, _ := w.(http.Flusher)
	stopClose := context.AfterFunc(ctx, func() {
		_ = src.Close()
	})
	defer stopClose()

	type chunk struct {
		data []byte
		err  error
	}
	ch := make(chan chunk, 16)
	go func() {
		defer close(ch)
		buf := make([]byte, 16<<10)
		for {
			n, err := src.Read(buf)
			if n > 0 {
				cp := make([]byte, n)
				copy(cp, buf[:n])
				select {
				case ch <- chunk{data: cp}:
				case <-ctx.Done():
					return
				}
			}
			if err != nil {
				select {
				case ch <- chunk{err: err}:
				case <-ctx.Done():
				}
				return
			}
		}
	}()

	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()

	var sseCarry string
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = w.Write([]byte(": keepalive\n\n"))
			if flusher != nil {
				flusher.Flush()
			}
		case c, ok := <-ch:
			if !ok {
				if sseCarry != "" {
					_, _ = w.Write([]byte(sseCarry))
					if flusher != nil {
						flusher.Flush()
					}
				}
				return
			}
			if len(c.data) > 0 {
				var forwardStr string
				sseCarry, forwardStr = filterAndInspectSSE(sseCarry+string(c.data), onParked, onUsage, onQuota)
				if forwardStr != "" {
					_, _ = w.Write([]byte(forwardStr))
					if flusher != nil {
						flusher.Flush()
					}
				}
			}
			if c.err != nil {
				if sseCarry != "" {
					_, _ = w.Write([]byte(sseCarry))
					if flusher != nil {
						flusher.Flush()
					}
				}
				return
			}
		}
	}
}

func parseUsageFields(raw, sep string) (inTok, outTok, ccTok, crTok int64) {
	var parts []string
	if sep == "" {
		parts = strings.Fields(raw)
	} else {
		parts = strings.Split(raw, sep)
	}
	for _, p := range parts {
		k, v, ok := strings.Cut(strings.TrimSpace(p), "=")
		if !ok {
			continue
		}
		n, _ := strconv.ParseInt(v, 10, 64)
		switch k {
		case "in":
			inTok = n
		case "out":
			outTok = n
		case "cc":
			ccTok = n
		case "cr":
			crTok = n
		}
	}
	return
}

// filterAndInspectSSE extracts `: apiary-parked`, `: apiary-usage`, and `: apiary-quota` metadata lines
// and strips them from the external client stream while forwarding all standard SSE events untouched.
func filterAndInspectSSE(buf string, onParked ParkedCallback, onUsage UsageCallback, onQuota QuotaCallback) (carry string, out string) {
	var clean strings.Builder
	for {
		idx := strings.IndexByte(buf, '\n')
		if idx < 0 {
			if len(buf) > 4096 {
				clean.WriteString(buf[:len(buf)-1024])
				return buf[len(buf)-1024:], clean.String()
			}
			return buf, clean.String()
		}
		rawLine := buf[:idx+1]
		trimmed := strings.TrimSpace(buf[:idx])
		buf = buf[idx+1:]

		if after, ok := strings.CutPrefix(trimmed, ": apiary-parked "); ok {
			if onParked != nil {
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
			}
			// Swallow optional trailing blank line belonging to the internal comment block.
			if strings.HasPrefix(buf, "\n") {
				buf = buf[1:]
			} else if strings.HasPrefix(buf, "\r\n") {
				buf = buf[2:]
			}
			continue
		}
		if after, ok := strings.CutPrefix(trimmed, ": apiary-usage "); ok {
			if onUsage != nil {
				inTok, outTok, ccTok, crTok := parseUsageFields(after, "")
				onUsage(inTok, outTok, ccTok, crTok)
			}
			if strings.HasPrefix(buf, "\n") {
				buf = buf[1:]
			} else if strings.HasPrefix(buf, "\r\n") {
				buf = buf[2:]
			}
			continue
		}
		if after, ok := strings.CutPrefix(trimmed, ": apiary-quota "); ok {
			if onQuota != nil {
				var rep provider.UsageReport
				if json.Unmarshal([]byte(strings.TrimSpace(after)), &rep) == nil {
					onQuota(&rep)
				}
			}
			if strings.HasPrefix(buf, "\n") {
				buf = buf[1:]
			} else if strings.HasPrefix(buf, "\r\n") {
				buf = buf[2:]
			}
			continue
		}
		clean.WriteString(rawLine)
	}
}

func inspectSSEMetadataComments(buf string, onParked ParkedCallback, onUsage UsageCallback) string {
	carry, _ := filterAndInspectSSE(buf, onParked, onUsage, nil)
	return carry
}
