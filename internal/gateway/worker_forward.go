package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/agybridge"
	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

type parkedMetadataKey struct{}
type usageMetadataKey struct{}
type errorMetadataKey struct{}
type internalSessionKey struct{}
type keepParkedKey struct{}
type joinWakeupKey struct{}
type wakeupPartKey struct{}
type retryHeadersKey struct{}
type codexRejectionKey struct{}

// Keep the shared session's upstream authentication status internal.
func sharedSessionUnavailable(w http.ResponseWriter, status int) bool {
	if status != http.StatusUnauthorized && status != http.StatusForbidden {
		return false
	}
	writeErr(w, 503, "api_error", "shared_turn_failed", "The shared worker session is unavailable.")
	return true
}

// ParkedCallback is attached to request context by Gateway so streaming Worker responses
// can register parked (callID, sessionID) routes in real time as SSE chunks flow through.
type ParkedCallback func(callID, sessionID string, match ...string)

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
	return NewManagedUnixWorkerForwarderWithResolver(func(accountID string) string {
		return claudebridge.WorkerSocketPath(dataDir, accountID)
	})
}

// NewManagedUnixWorkerForwarderWithResolver lets the server isolate per-instance local worker
// Unix sockets (for blue/green zero-downtime upgrades) while still dialing shared Docker pod sockets.
func NewManagedUnixWorkerForwarderWithResolver(resolveSock func(accountID string) string) (Forwarder, func(accountID string)) {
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
		c := &http.Client{
			Transport: &http.Transport{
				DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(dctx, "unix", resolveSock(accountID))
				},
				MaxIdleConns:          8,
				MaxIdleConnsPerHost:   8,
				IdleConnTimeout:       90 * time.Second,
				ResponseHeaderTimeout: 10 * time.Minute,
			},
		}
		clients[accountID] = c
		return c
	}

	forward := func(ctx context.Context, seat scheduler.Seat, origReq *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
		client := getClient(seat.AccountID)

		compact := strings.HasSuffix(origReq.URL.Path, "/responses/compact")
		if compact && seat.Provider != "" && seat.Provider != provider.ProviderCodex {
			writeErr(w, http.StatusBadRequest, "invalid_request_error", "unsupported_endpoint", "/v1/responses/compact is only supported for Codex accounts")
			return http.StatusBadRequest, false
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

		translation := protocolTranslation{codexInstructions: seat.Provider == provider.ProviderCodex, agyTools: seat.Provider == provider.ProviderAgy, liveTools: getInternalSessionID(ctx) != ""}
		if fromProto != toProto && toProto == provider.ProtocolResponses {
			translation.carry, _ = ctx.Value(reasoningContextKey{}).(*reasoningAttempt)
		}
		sendBody, clientStream, terr := translation.request(fromProto, toProto, body, strippedModel)
		if terr != nil {
			writeErr(w, http.StatusBadRequest, "invalid_request_error", "protocol_translate_error", terr.Error())
			return http.StatusBadRequest, false
		}
		limit := guard.MaxInspectBytes
		if seat.Provider == provider.ProviderAgy {
			limit = guard.MaxRequestBytes
		}
		if len(sendBody) > limit {
			writeErr(w, 413, "invalid_request_error", "request_too_large", "Translated request exceeds the worker body limit")
			return 413, false
		}
		targetPath := origReq.URL.Path
		if compact {
			targetPath = "/v1/responses/compact"
			clientStream = false
		} else if fromProto != toProto {
			targetPath = toProto.EndpointPath()
		}

		var replay *grokReplay
		if seat.Provider == provider.ProviderGrok && (bytes.Contains(sendBody, []byte("encrypted_content")) || bytes.Contains(sendBody, []byte(`\u`))) {
			if a, _ := ctx.Value(reasoningContextKey{}).(*reasoningAttempt); a != nil && (fromProto == provider.ProtocolResponses || len(a.replayed) > 0) {
				replay = &grokReplay{attempt: a, checkpoint: ctx.Value(checkpointKey{}) == true}
				if fromProto == provider.ProtocolResponses {
					sendBody, _ = replay.filter(sendBody)
				}
			}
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
			if part, _ := ctx.Value(wakeupPartKey{}).(*wakeupPart); part != nil && !part.replayable {
				req.Header.Set("X-Apiary-Live-Only", "1")
			}
			if ctx.Value(joinWakeupKey{}) == true {
				req.Header.Set("X-Apiary-Join-Wakeup", "1")
			}
		}
		if gk := strings.TrimSpace(origReq.Header.Get("X-Apiary-Gateway-Key-Id")); gk != "" {
			req.Header.Set("X-Apiary-Gateway-Key-Id", gk)
			if seat.Provider == provider.ProviderCodex {
				req.Header.Set("X-Apiary-History", "gateway")
				if ctx.Value(checkpointKey{}) == true {
					req.Header.Set("X-Apiary-Checkpoint", "1")
				}
			}
			if seat.Provider == provider.ProviderClaudeCode || seat.Provider == provider.ProviderAgy {
				if hint := hashSessionAffinityKey(gk, extractClientSessionHint(origReq, body)); hint != "" {
					req.Header.Set("X-Apiary-Conversation", hint)
				}
			}
		}
		if v := strings.TrimSpace(origReq.Header.Get("version")); v != "" {
			req.Header.Set("version", v)
		}
		if cs := firstNonEmpty(origReq.Header.Get("Session-Id"), origReq.Header.Get("session-id"), origReq.Header.Get("session_id")); cs != "" {
			req.Header.Set("Session-Id", cs)
		}
		if seat.Provider == provider.ProviderCodex {
			codexbridge.CopyTurnHeaders(req.Header, origReq.Header)
			if ts := strings.TrimSpace(origReq.Header.Get("X-Codex-Turn-State")); ts != "" {
				req.Header.Set("X-Codex-Turn-State", ts)
			}
		}

		resp, prelude, err := replay.request(client, req, sendBody)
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
		if workerNoRetry(resp.Header) {
			resp.Header.Set("X-Apiary-No-Retry", "1")
		}
		if resp.StatusCode == 401 && seat.Provider == provider.ProviderCodex {
			if mark, _ := ctx.Value(codexRejectionKey{}).(*string); mark != nil {
				*mark = resp.Header.Get(codexbridge.SignInHeader)
			}
		}

		keepParked := resp.Header.Get("X-Apiary-Keep-Parked") == "1"
		if keep, _ := ctx.Value(keepParkedKey{}).(*bool); keep != nil && keepParked {
			*keep = true
		}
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
			}
		}

		// Each participant in a shared turn sent only part of the input.
		// Replaying any one of them on another worker loses the other results.
		sharedTurn := seat.Provider == provider.ProviderClaudeCode && resp.Header.Get("X-Apiary-Shared-Turn") == "1"
		if part, _ := ctx.Value(wakeupPartKey{}).(*wakeupPart); part != nil {
			part.shared = sharedTurn
		}
		// Only a foreign reader may fail over on an unreadable seal. Inspect
		// without consuming other client errors or replaying billable output.
		reader := ctx.Value(checkpointReaderKey{}) == true && resp.Header.Get("X-Apiary-No-Retry") != "1"
		nativeMessages := fromProto == provider.ProtocolMessages && toProto == provider.ProtocolMessages
		wholeReply := resp.StatusCode == http.StatusOK
		var accountRestricted400 bool
		if e := inspectWorkerFailure(resp, compact, nativeMessages); e != nil {
			if provider.IsPolicyRefusal(e.Code, e.Type, e.Message) {
				// Native Messages clients need the original stop_details and the
				// ordinary forwarding path accounts for their usage below.
				if !nativeMessages || resp.StatusCode != 200 {
					if rawUsage := resp.Header.Get("X-Apiary-Usage"); onUsage != nil && rawUsage != "" {
						onUsage(parseUsageFields(rawUsage, ","))
					}
					return writeRefusal(ctx, w, *e)
				}
			}
			reader = reader && !workerNoRetry(resp.Header)
			rejectHistory := reader && provider.RejectedHistory(*e)
			agyUnserved := seat.Provider == provider.ProviderAgy && resp.StatusCode == http.StatusBadRequest && e.Code == "agy_model_unserved" && !workerNoRetry(resp.Header)
			accountRestricted400 = resp.StatusCode == http.StatusBadRequest && !workerNoRetry(resp.Header) && ClassifyForbidden(e.Code, e.Message, "") != ForbiddenPlain
			if wholeReply || rejectHistory || agyUnserved {
				if cb := getErrorCallback(ctx); cb != nil {
					cb(e.Code, e.Message, "")
				}
			}
			if rejectHistory || agyUnserved {
				return resp.StatusCode, true
			}
		}
		// A plugin's verdict about the login is independent of whether
		// the request can be retried. Never expose a Worker 401 as a bad gateway key.
		kept := seat.Provider == provider.ProviderGrok && resp.StatusCode == 401 && resp.Header.Get("X-Apiary-Sign-In") == "kept"
		if kept && workerNoRetry(resp.Header) {
			if onUsage != nil && resp.Header.Get("X-Apiary-Usage") != "" {
				onUsage(parseUsageFields(resp.Header.Get("X-Apiary-Usage"), ","))
			}
			provider.StreamError{Status: 503, Code: "sign_in_unrenewed", Type: "api_error", NoRetry: true, Message: "Grok could not renew the upstream sign-in."}.WriteHTTP(w)
			return 503, false
		}
		// Retryable per-account or upstream failures before any response bytes are committed:
		// 401/402/403 (account auth/credits/forbidden), explicit account-restriction 400
		// (e.g. Anthropic org disabled), 429/529/503 (rate/overload), 500/502/504 (upstream 5xx).
		// Ordinary 400 client/safety policy errors are NEVER retried.
		if resp.Header.Get("X-Apiary-No-Retry") != "1" && (retryableWorkerStatus(resp.StatusCode) || accountRestricted400 || compact && resp.StatusCode >= 500) {
			rawSnippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			headers := provider.ResponseErrorHeaders(provider.WithCarriedWait(resp.Header, rawSnippet))
			if dst, _ := ctx.Value(retryHeadersKey{}).(*map[string]string); dst != nil {
				*dst = headers
			}
			decodedErr := provider.DecodeStreamError(rawSnippet)
			if sharedTurn || keepParked && resp.StatusCode == http.StatusTooManyRequests {
				if keepParked && resp.StatusCode == http.StatusTooManyRequests {
					w.Header().Set("Retry-After", "2")
				}
				for k, v := range headers {
					w.Header().Set(k, v)
				}
				if sharedSessionUnavailable(w, resp.StatusCode) {
					return 503, false
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(resp.StatusCode)
				_, _ = w.Write(rawSnippet)
				_, _ = io.Copy(w, resp.Body)
				return resp.StatusCode, false
			}
			eCode, eMsg := parseUpstreamErrorBody(rawSnippet)
			if kept {
				eCode = "sign_in_unrenewed"
			}
			if seat.Provider == provider.ProviderAgy && resp.StatusCode == 429 && resp.Header.Get("X-Apiary-Quota") == "" {
				secs, _ := strconv.Atoi(strings.TrimSpace(headers["retry-after"]))
				if secs <= 0 && decodedErr.ResetsInSeconds > 0 {
					secs = decodedErr.ResetsInSeconds
				}
				reportAgyQuota(onQuota, firstNonEmpty(strippedModel, reqMeta.Model), eCode, secs)
			}
			if onErr := getErrorCallback(ctx); onErr != nil {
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
						onParked(cid, respSid, resp.Header.Get("X-Apiary-Tool-Match"))
					}
				}
			}
		}
		isSSE := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
		// A whole reply after a heartbeat must remain an SSE stream.
		held, _ := ctx.Value(heldStreamKey{}).(*heldStream)
		convert := resp.StatusCode >= 200 && resp.StatusCode < 300 && (fromProto != toProto || !isSSE && clientStream && held != nil && held.sent)
		if onUsage != nil && !convert {
			if rawUsage := strings.TrimSpace(resp.Header.Get("X-Apiary-Usage")); rawUsage != "" {
				inTok, outTok, ccTok, crTok := parseUsageFields(rawUsage, ",")
				onUsage(inTok, outTok, ccTok, crTok)
			}
		}

		if compact {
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
			for k, v := range provider.ResponseErrorHeaders(resp.Header) {
				w.Header().Set(k, v)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(resp.StatusCode)
			_, _ = w.Write(respBody)
			return resp.StatusCode, false
		}

		if isSSE && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			var peek ssePeekResult
			if prelude != nil {
				peek = *prelude
			} else {
				peek = peekWorkerSSE(ctx, resp.Body, defaultSSEPeekTTL, nativeMessages)
			}
			if peek.rest != nil {
				defer peek.rest.Close()
			}
			if ctx.Err() != nil {
				return 499, false
			}
			if peek.failed {
				// The buffered prelude won't be replayed on a failed turn.
				if onQuota != nil || onUsage != nil {
					filterAndInspectSSE(string(peek.buffered), nil, onUsage, onQuota)
				}
				if seat.Provider == provider.ProviderAgy && peek.status == 429 && peek.failure != nil && resp.Header.Get("X-Apiary-Quota") == "" && !bytes.Contains(peek.buffered, []byte(": apiary-quota ")) {
					reportAgyQuota(onQuota, firstNonEmpty(strippedModel, reqMeta.Model), peek.errCode, peek.failure.ResetsInSeconds)
				}
				// An account refusal forbids retrying that identity. Gateway failover
				// selects an untried account, just as for an HTTP refusal.
				accountRefused := seat.Provider == provider.ProviderAgy && peek.status == 403 && ClassifyForbidden(peek.errCode, peek.errMsg, "") != ForbiddenPlain
				agyUnserved := seat.Provider == provider.ProviderAgy && peek.status == http.StatusBadRequest && peek.errCode == "agy_model_unserved"
				accountRestricted400SSE := peek.status == http.StatusBadRequest &&
					!provider.IsPolicyRefusal(peek.errCode, "", peek.errMsg) &&
					ClassifyForbidden(peek.errCode, peek.errMsg, "") != ForbiddenPlain
				if reader && !peek.started && peek.failure != nil && !peek.failure.NoRetry && provider.RejectedHistory(*peek.failure) {
					if cb := getErrorCallback(ctx); cb != nil {
						cb(peek.errCode, peek.errMsg, "")
					}
					return peek.status, true
				}
				if !sharedTurn && !peek.started && resp.Header.Get("X-Apiary-No-Retry") != "1" && (retryableWorkerStatus(peek.status) || agyUnserved || accountRestricted400SSE) && (peek.failure == nil || !peek.failure.NoRetry || accountRefused) {
					if dst, _ := ctx.Value(retryHeadersKey{}).(*map[string]string); dst != nil {
						h := resp.Header
						if e := peek.failure; e != nil {
							ra := e.RetryAfter
							if ra == "" && e.ResetsInSeconds > 0 {
								ra = strconv.Itoa(e.ResetsInSeconds)
							}
							h = provider.WithWaitHeaders(h, ra, e.RetryAfterMs)
						}
						headers := provider.ResponseErrorHeaders(h)
						*dst = headers
					}
					if onErr := getErrorCallback(ctx); onErr != nil {
						onErr(peek.errCode, peek.errMsg, peek.errMsg)
					}
					return peek.status, true
				}
				if sharedSessionUnavailable(w, peek.status) {
					return 503, false
				}
				if peek.failure != nil {
					if e := peek.failure; provider.IsPolicyRefusal(e.Code, e.Type, e.Message) {
						return writeRefusal(ctx, w, *e)
					}
					peek.failure.WriteHTTP(w)
				} else {
					writeErr(w, peek.status, "api_error", peek.errCode, peek.errMsg)
				}
				return peek.status, false
			}
			restBody := peek.rest
			if restBody == nil {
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

		if convert {
			for k, vals := range resp.Header {
				lk := strings.ToLower(k)
				if strings.HasPrefix(lk, "x-apiary-") || strings.HasPrefix(lk, "x-grok-") ||
					lk == "content-type" || lk == "content-length" ||
					lk == "x-codex-turn-state" || lk == "x-openai-codex-luna-reserve" ||
					lk == "x-codex-installation-id" || lk == "x-codex-turn-metadata" {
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
			translation.reply(ctx, fromProto, toProto, modelForReply, clientStream, resp, w, onParked, onUsage, onQuota)
			if ctx.Err() != nil {
				return 499, false
			}
			return resp.StatusCode, false
		}

		for k, vals := range resp.Header {
			// Strip internal X-Apiary-* and account-bound Codex/Grok routing headers before writing to external callers.
			lk := strings.ToLower(k)
			if strings.HasPrefix(lk, "x-apiary-") || strings.HasPrefix(lk, "x-grok-") ||
				lk == "x-codex-turn-state" || lk == "x-openai-codex-luna-reserve" ||
				lk == "x-codex-installation-id" || lk == "x-codex-turn-metadata" {
				continue
			}
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)

		if isSSE {
			streamWithKeepalive(ctx, w, resp.Body, onParked, onUsage, onQuota)
			if ctx.Err() != nil {
				return 499, false
			}
			return resp.StatusCode, false
		}
		_, _ = io.Copy(w, resp.Body)
		return resp.StatusCode, false
	}
	return forward, purgeClient
}

// Read a bounded prefix once and put it back for normal forwarding. A
// successful HTTP status alone does not mean a generation succeeded.
func inspectWorkerFailure(resp *http.Response, compact, nativeMessages bool) *provider.StreamError {
	whole := resp.StatusCode == 200 && !compact && strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "application/json")
	if !whole && resp.StatusCode < 400 {
		return nil
	}
	const limit = provider.WorkerErrorLimit
	var raw []byte
	if resp.ContentLength <= limit {
		b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		resp.Body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(bytes.NewReader(b), resp.Body), resp.Body}
		if err == nil && len(b) <= limit {
			raw = b
		}
	}
	var e *provider.StreamError
	if whole {
		e = provider.WholeResponseError(raw)
		if e == nil {
			e = policyStop("", raw)
			if e == nil {
				return nil
			}
			if nativeMessages && e.Code == "refusal" {
				resp.Header.Set("X-Apiary-No-Retry", "1")
			} else {
				resp.StatusCode = e.Status
			}
		} else {
			resp.StatusCode = e.Status
		}
	} else {
		failure := provider.DecodeStreamError(raw)
		e = &failure
	}
	if code := resp.Header.Get(provider.RefusalHeader); len(code) <= 64 && provider.IsPolicyError(code) && !provider.IsPolicyRefusal(e.Code, e.Type, e.Message) {
		e = &provider.StreamError{Status: 400, Code: code, Type: "invalid_request_error", Message: "Upstream refused this request under its content policy."}
	}
	if e.NoRetry || len(raw) > 0 && json.Valid(raw) && provider.ResponseStarted(raw) {
		resp.Header.Set("X-Apiary-No-Retry", "1")
	}
	if resp.Header.Get("X-Apiary-Usage") == "" {
		if in, out, cc, cr := provider.ResponseUsage(raw); in+out+cc+cr > 0 {
			resp.Header.Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=%d,cr=%d", in, out, cc, cr))
		}
	}
	return e
}

func noteRefusal(ctx context.Context, e provider.StreamError) {
	if cb := getErrorCallback(ctx); cb != nil {
		cb(e.Code, e.Message, "")
	}
}

// Telemetry buffers only a short error preview. Do not lose a structured
// refusal if its message exceeds the preview's byte limit.
func writeRefusal(ctx context.Context, w http.ResponseWriter, e provider.StreamError) (int, bool) {
	noteRefusal(ctx, e)
	e.NoRetry = true
	e.WriteHTTP(w)
	return e.Status, false
}

func workerNoRetry(h http.Header) bool {
	return h.Get("X-Apiary-Usage") != "" || h.Get("X-Apiary-No-Retry") == "1" || strings.EqualFold(strings.TrimSpace(h.Get("X-Should-Retry")), "false")
}

func retryableWorkerStatus(status int) bool {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusPaymentRequired,
		http.StatusTooManyRequests, http.StatusServiceUnavailable, 529,
		http.StatusInternalServerError, http.StatusBadGateway, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func streamWithKeepalive(ctx context.Context, w http.ResponseWriter, src io.ReadCloser, onParked ParkedCallback, onUsage UsageCallback, onQuota QuotaCallback) {
	flusher, _ := w.(http.Flusher)
	stopClose := context.AfterFunc(ctx, func() {
		_ = src.Close()
	})
	defer stopClose()

	// A timer is only allowed between complete events. An arbitrary read
	// may end inside a long JSON line, or between two data: lines.
	frames := make(chan string, 1)
	done := make(chan struct{})
	defer close(done)
	go func() {
		defer close(frames)
		reader := bufio.NewReaderSize(src, 16<<10)
		var frame strings.Builder
		var continued bool
		send := func() bool {
			select {
			case frames <- frame.String():
				frame.Reset()
				return true
			case <-done:
				return false
			case <-ctx.Done():
				return false
			}
		}
		for {
			line, err := reader.ReadSlice('\n')
			if frame.Len()+len(line) > maxSSELineBuf {
				return
			}
			frame.Write(line)
			if err == bufio.ErrBufferFull {
				continued = true
				continue
			}
			if err != nil {
				if frame.Len() > 0 {
					if !strings.HasSuffix(frame.String(), "\n") {
						frame.WriteByte('\n')
					}
					frame.WriteByte('\n')
					send()
				}
				return
			}
			if !continued && (len(line) == 1 || len(line) == 2 && line[0] == '\r') && !send() {
				return
			}
			continued = false
		}
	}()
	quiet := time.NewTimer(streamQuietLimit)
	defer quiet.Stop()
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	for {
		var payload string
		select {
		case <-ctx.Done():
			return
		case <-quiet.C:
			if tw, ok := w.(interface{ endQuietStream() }); ok {
				tw.endQuietStream()
			}
			return
		case <-timer.C:
			payload = ": keepalive\n\n"
		case frame, ok := <-frames:
			if !ok {
				return
			}
			quiet.Reset(streamQuietLimit)
			_, payload = filterAndInspectSSE(frame, onParked, onUsage, onQuota)
			if payload == "" {
				continue
			}
		}
		if _, err := io.WriteString(w, payload); err != nil {
			return
		}
		if flusher != nil {
			flusher.Flush()
		}
		timer.Reset(15 * time.Second)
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
			inspectParked(after, onParked)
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

func reportAgyQuota(onQuota QuotaCallback, model, code string, secs int) {
	if onQuota != nil {
		if report := agybridge.QuotaReport(model, code, secs); report != nil {
			onQuota(report)
		}
	}
}
