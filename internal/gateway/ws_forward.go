package gateway

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/gorilla/websocket"
)

var gatewayWSUpgrader = websocket.Upgrader{
	ReadBufferSize:  64 << 10,
	WriteBufferSize: 64 << 10,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

type wsValidatorKey struct{}

// wsFrameValidator validates each incoming WebSocket response.create turn against model allowlists,
// Guard L1/L2 safety rules, and per-key RPM limits before forwarding to the worker.
type wsFrameValidator func(ctx context.Context, raw []byte) (errType, errCode, errMsg string, ok bool)

// NewUnixWorkerWSForwarder relays Responses WebSocket connections to the target Codex Worker's
// Unix domain socket (/v1/responses).
func NewUnixWorkerWSForwarder(dataDir string) func(ctx context.Context, seat scheduler.Seat, r *http.Request, w http.ResponseWriter) int {
	return func(ctx context.Context, seat scheduler.Seat, orig *http.Request, w http.ResponseWriter) int {
		sockPath := claudebridge.WorkerSocketPath(dataDir, seat.AccountID)
		dialer := websocket.Dialer{
			HandshakeTimeout: 15 * time.Second,
			NetDialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(dctx, "unix", sockPath)
			},
		}
		targetURL := "ws://worker/v1/responses"
		if orig.URL.RawQuery != "" {
			targetURL += "?" + orig.URL.RawQuery
		}
		hdr := make(http.Header)
		if gk := strings.TrimSpace(orig.Header.Get("X-Apiary-Gateway-Key-Id")); gk != "" {
			hdr.Set("X-Apiary-Gateway-Key-Id", gk)
		}
		if v := strings.TrimSpace(orig.Header.Get("version")); v != "" {
			hdr.Set("version", v)
		}
		if sid := strings.TrimSpace(orig.Header.Get("session-id")); sid != "" {
			hdr.Set("session-id", sid)
		}

		workerConn, resp, err := dialer.DialContext(ctx, targetURL, hdr)
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		if err != nil {
			status := http.StatusBadGateway
			if resp != nil && resp.StatusCode >= 400 {
				status = resp.StatusCode
			}
			writeErr(w, status, "api_error", "worker_ws_dial_error", err.Error())
			return status
		}
		defer workerConn.Close()

		clientConn, err := gatewayWSUpgrader.Upgrade(w, orig, nil)
		if err != nil {
			return http.StatusBadRequest
		}
		defer clientConn.Close()

		validator, _ := ctx.Value(wsValidatorKey{}).(wsFrameValidator)
		var clientWriteMu sync.Mutex
		writeClient := func(mt int, data []byte) error {
			clientWriteMu.Lock()
			defer clientWriteMu.Unlock()
			return clientConn.WriteMessage(mt, data)
		}

		errCh := make(chan error, 2)
		go func() {
			for {
				mt, msg, rerr := clientConn.ReadMessage()
				if rerr != nil {
					errCh <- rerr
					return
				}
				if mt == websocket.TextMessage && validator != nil {
					if eType, eCode, eMsg, ok := validator(ctx, msg); !ok {
						errFrame, _ := json.Marshal(map[string]any{
							"type": "error",
							"error": map[string]any{
								"type":    eType,
								"code":    eCode,
								"message": eMsg,
							},
						})
						if werr := writeClient(websocket.TextMessage, errFrame); werr != nil {
							errCh <- werr
							return
						}
						continue
					}
				}
				if werr := workerConn.WriteMessage(mt, msg); werr != nil {
					errCh <- werr
					return
				}
			}
		}()
		go func() {
			for {
				mt, msg, rerr := workerConn.ReadMessage()
				if rerr != nil {
					errCh <- rerr
					return
				}
				if werr := writeClient(mt, msg); werr != nil {
					errCh <- werr
					return
				}
			}
		}()
		select {
		case <-errCh:
		case <-ctx.Done():
		}
		return http.StatusOK
	}
}

func (gw *Gateway) handleResponsesEntry(w http.ResponseWriter, r *http.Request) {
	if websocket.IsWebSocketUpgrade(r) {
		gw.handleResponsesWS(w, r)
		return
	}
	gw.handleTurn(w, r)
}

func (gw *Gateway) handleResponsesWS(w http.ResponseWriter, r *http.Request) {
	if gw.ForwardWS == nil {
		writeErr(w, http.StatusNotImplemented, "api_error", "ws_not_configured", "Responses WebSocket forwarding is not configured.")
		return
	}
	keyRec, err := gw.Store.LookupGatewayKey(r.Context(), extractAPIKey(r))
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "authentication_error", "invalid_api_key", "invalid or missing apiary gateway key")
		return
	}
	if len(keyRec.AllowedProviders) > 0 && !slices.Contains(keyRec.AllowedProviders, string(provider.ProviderCodex)) {
		writeErr(w, http.StatusForbidden, "permission_error", "provider_not_allowed", "Gateway key is not authorized for provider codex.")
		return
	}
	r.Header.Del("X-Apiary-Gateway-Key-Id")
	r.Header.Set("X-Apiary-Gateway-Key-Id", keyRec.ID)

	if ok, retryAfter := gw.acquireKeyConcurrency(keyRec); !ok {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		writeErr(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_key_rate_limited", "Gateway key RPM or concurrency limit exceeded.")
		return
	}
	defer gw.releaseKeyConcurrency(keyRec.ID)

	seats, err := gw.SeatsFunc(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "api_error", "scheduler_error", err.Error())
		return
	}
	model := strings.TrimSpace(r.URL.Query().Get("model"))
	if model != "" {
		_, stripped := provider.InferProvider(model)
		if stripped != "" {
			model = stripped
		}
	}
	now := time.Now()
	reqCtx := scheduler.RequestContext{
		Provider:        provider.ProviderCodex,
		RequiredGroupID: keyRec.BoundGroupID,
		Model:           model,
		Now:             now,
	}
	tr := gw.tracker()
	var (
		seat    scheduler.Seat
		release func()
		ok      bool
	)
	if model != "" {
		seat, release, ok = pickAndAcquire(seats, reqCtx, gw.Strategy, tr, false, nil)
		if !ok {
			seat, release, ok = gw.pickCooldownProbeAndAcquire(seats, reqCtx, tr)
		}
	} else {
		// Native Codex WS clients often specify the model inside each response.create frame rather
		// than the handshake query string; select any healthy Codex seat in the key's group and
		// enforce per-turn model allowlists on each response.create frame below.
		seat, release, ok = pickAnyCodexSeatForWS(seats, keyRec.BoundGroupID, now, tr)
	}
	if !ok {
		w.Header().Set("Retry-After", "2")
		writeErr(w, http.StatusTooManyRequests, "rate_limit_error", "no_available_hive", "No eligible Codex Hive Pod available for WebSocket session.")
		return
	}
	defer release()

	if ok, retryAfter := gw.commitKeyRPM(keyRec); !ok {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfter))
		writeErr(w, http.StatusTooManyRequests, "rate_limit_error", "gateway_key_rate_limited", "Gateway key RPM limit exceeded.")
		return
	}

	validator := wsFrameValidator(func(vctx context.Context, raw []byte) (string, string, string, bool) {
		var env struct {
			Type     string `json:"type"`
			Model    string `json:"model"`
			Response *struct {
				Model string `json:"model"`
			} `json:"response"`
		}
		if json.Unmarshal(raw, &env) != nil || env.Type != "response.create" {
			return "", "", "", true
		}
		turnModel := strings.TrimSpace(env.Model)
		if turnModel == "" && env.Response != nil {
			turnModel = strings.TrimSpace(env.Response.Model)
		}
		if turnModel != "" {
			prov, stripped, explicit := provider.InferProviderExplicit(turnModel)
			if explicit && prov != provider.ProviderCodex {
				return "invalid_request_error", "provider_not_allowed", "Responses WebSocket only accepts codex models.", false
			}
			if stripped != "" {
				turnModel = stripped
			}
			if !provider.AccountServesModel(seat.AllowedModels, seat.DeniedModels, turnModel) {
				return "invalid_request_error", "model_not_allowed", "Selected Codex account is not configured to serve model " + turnModel + ".", false
			}
		}
		if gw.Guard != nil {
			dec := gw.Guard.Inspect(vctx, raw)
			if dec.Blocked {
				return "invalid_request_error", "content_policy_violation", "Request rejected by upstream safety policy.", false
			}
		}
		if ok, _ := gw.commitKeyRPM(keyRec); !ok {
			return "rate_limit_error", "gateway_key_rate_limited", "Gateway key RPM limit exceeded.", false
		}
		return "", "", "", true
	})

	wsCtx := context.WithValue(r.Context(), wsValidatorKey{}, validator)
	code := gw.ForwardWS(wsCtx, seat, r, w)
	if gw.OnUpstreamStatus != nil && ((code >= 200 && code < 300) || code >= 400) {
		acctCtx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), 5*time.Second)
		gw.OnUpstreamStatus(acctCtx, seat.AccountID, model, code)
		cancel()
	}
}

func pickAnyCodexSeatForWS(seats []scheduler.Seat, groupID string, now time.Time, tr *PodLoadTracker) (scheduler.Seat, func(), bool) {
	for _, s := range seats {
		if s.Provider != provider.ProviderCodex || s.GroupID != groupID || s.NoEgress || s.Status != hive.StatusReady {
			continue
		}
		if s.CooldownUntil.After(now) || s.RestingUntil.After(now) {
			continue
		}
		if !s.ExtraUsageEnabled && ((s.Quota5hUsedPct >= 100 && (s.Reset5hAt.IsZero() || s.Reset5hAt.After(now))) ||
			(s.Quota7dUsedPct >= 100 && (s.Reset7dAt.IsZero() || s.Reset7dAt.After(now)))) {
			continue
		}
		if rel, ok := tr.TryAcquireInGroup(groupID, s.AccountID, s.MaxActive, false); ok {
			return s, rel, true
		}
	}
	return scheduler.Seat{}, nil, false
}
