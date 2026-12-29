package grokbridge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/google/uuid"
)

var (
	turnedAwayRe = regexp.MustCompile(`(?i)invalid or expired credentials`)
	grokCutErrRe = regexp.MustCompile(`(?i)(?:unexpected eof|eof|connection reset|connection refused|broken pipe|i/o timeout|use of closed network connection|internal_error|http2:.*stream|tls:.*closed|read:.*reset)`)
	grokWindowRe = regexp.MustCompile(`^([0-9]+)(k|m)?$`)
)

// WorkerHandler serves /v1/responses, /_internal/usage, /_internal/models, and /healthz
// inside a Grok Hive Pod.
type WorkerHandler struct {
	cfg     Config
	auth    *AuthManager
	agentMu sync.Mutex
	agentID string

	modelsMu      sync.Mutex
	modelsFetched time.Time
	cachedModels  []provider.ModelOption

	rlMu             sync.Mutex
	rateLimitedUntil time.Time
}

func NewWorkerHandler(cfg Config) *WorkerHandler {
	cfg.normalize()
	return &WorkerHandler{
		cfg:     cfg,
		auth:    NewAuthManager(cfg),
		agentID: EnsureAgentID(cfg.VolumeDir, cfg.AccountID, cfg.InstallationID),
	}
}

// resolvedAgentID returns the account's cached agent_id, lazily re-checking
// disk if the worker started before an on-disk agent_id was created.
func (h *WorkerHandler) resolvedAgentID() string {
	h.agentMu.Lock()
	defer h.agentMu.Unlock()
	if h.agentID == "" {
		h.agentID = EnsureAgentID(h.cfg.VolumeDir, h.cfg.AccountID, h.cfg.InstallationID)
	}
	return h.agentID
}

func (h *WorkerHandler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", h.handleHealth)
	mux.HandleFunc("/v1/responses", h.handleResponses)
	mux.HandleFunc("/_internal/usage", h.handleUsage)
	mux.HandleFunc("/_internal/models", h.handleModels)
}

func (h *WorkerHandler) Close() {}

func (h *WorkerHandler) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":       true,
		"provider": provider.ProviderGrok,
	})
}

func (h *WorkerHandler) handleModels(w http.ResponseWriter, r *http.Request) {
	forceRefresh := r.URL.Query().Get("refresh") == "1" || r.URL.Query().Get("refresh") == "true"
	models, err := h.fetchModels(r.Context(), forceRefresh)
	w.Header().Set("Content-Type", "application/json")
	if err != nil || len(models) == 0 {
		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"models": provider.BuiltinModels(provider.ProviderGrok),
			"source": "fallback",
			"error":  errMsg,
		})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"models": models,
		"source": "live",
	})
}

func (h *WorkerHandler) fetchModels(ctx context.Context, forceRefresh bool) ([]provider.ModelOption, error) {
	h.modelsMu.Lock()
	if !forceRefresh && time.Since(h.modelsFetched) < 10*time.Minute && len(h.cachedModels) > 0 {
		out := append([]provider.ModelOption(nil), h.cachedModels...)
		h.modelsMu.Unlock()
		return out, nil
	}
	h.modelsMu.Unlock()

	doFetch := func(old *Credential, said []byte) (int, []byte, *Credential, error) {
		cred, err := h.auth.afterRefusal(ctx, old, said)
		if err != nil {
			return 0, nil, nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.cfg.BaseURL+"/models", nil)
		if err != nil {
			return 0, nil, cred, err
		}
		h.applyHeaders(ctx, req.Header, cred.Key, "", "", "", false, nil)
		req.Header.Set("Accept", "application/json")
		resp, err := h.cfg.HTTPClient.Do(req)
		if err != nil {
			return 0, nil, cred, err
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		return resp.StatusCode, body, cred, nil
	}

	status, body, cred, err := doFetch(nil, nil)
	if err != nil {
		return nil, err
	}
	if status == http.StatusUnauthorized {
		status, body, _, err = doFetch(cred, body)
		if err != nil {
			return nil, err
		}
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("grok models HTTP %d", status)
	}

	var parsed struct {
		Data []struct {
			ID             string `json:"id"`
			Name           string `json:"name"`
			APIBackend     string `json:"api_backend"`
			ContextWindow  int    `json:"context_window"`
			ContextWindows []int  `json:"context_windows"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, err
	}

	formatCtx := func(n int) string {
		if n%1000 == 0 {
			return fmt.Sprintf("%dk", n/1000)
		}
		return fmt.Sprintf("%d", n)
	}

	var models []provider.ModelOption
	seen := make(map[string]bool)
	for _, d := range parsed.Data {
		id := strings.TrimSpace(d.ID)
		if id == "" || (d.APIBackend != "" && d.APIBackend != "responses") {
			continue
		}
		name := strings.TrimSpace(d.Name)
		if name == "" {
			name = id
		}
		if !seen[id] {
			seen[id] = true
			models = append(models, provider.ModelOption{
				ID:     id,
				Name:   name,
				Family: provider.ModelPool(provider.ProviderGrok, id),
			})
		}
		base := d.ContextWindow
		if base <= 0 && len(d.ContextWindows) > 0 {
			base = d.ContextWindows[0]
		}
		for _, w := range d.ContextWindows {
			if w <= 0 || w == base {
				continue
			}
			wid := id + "@" + formatCtx(w)
			if seen[wid] {
				continue
			}
			seen[wid] = true
			models = append(models, provider.ModelOption{
				ID:     wid,
				Name:   name + " @ " + formatCtx(w),
				Family: provider.ModelPool(provider.ProviderGrok, id),
			})
		}
	}
	if len(models) == 0 {
		return nil, fmt.Errorf("grok upstream returned empty model list")
	}

	h.modelsMu.Lock()
	h.cachedModels = models
	h.modelsFetched = time.Now()
	h.modelsMu.Unlock()
	return models, nil
}

func (h *WorkerHandler) handleUsage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	doUsage := func(old *Credential, said []byte) (int, []byte, *Credential, bool, error) {
		cred, err := h.auth.afterRefusal(r.Context(), old, said)
		if err != nil {
			if errors.Is(err, ErrAuthExpired) {
				return http.StatusUnauthorized, nil, nil, true, err
			}
			return http.StatusServiceUnavailable, nil, nil, false, err
		}
		req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, h.cfg.BaseURL+"/billing?format=credits", nil)
		if err != nil {
			return http.StatusInternalServerError, nil, cred, false, err
		}
		h.applyHeaders(r.Context(), req.Header, cred.Key, "", "", "", false, nil)
		req.Header.Set("Accept", "application/json")
		resp, err := h.cfg.HTTPClient.Do(req)
		if err != nil {
			return http.StatusBadGateway, nil, cred, false, err
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		return resp.StatusCode, body, cred, false, nil
	}

	status, body, cred, isAuthErr, err := doUsage(nil, nil)
	if err != nil {
		if isAuthErr {
			writeErr(w, http.StatusUnauthorized, "authentication_error", "grok_auth_error", err.Error())
		} else if status == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "60")
			writeErr(w, http.StatusServiceUnavailable, "api_error", "grok_renew_unavailable", err.Error())
		} else {
			writeErr(w, status, "api_error", "grok_usage_upstream_error", err.Error())
		}
		return
	}
	if status == http.StatusUnauthorized {
		status, body, _, _, err = doUsage(cred, body)
		if err != nil {
			if status == http.StatusServiceUnavailable || status == http.StatusUnauthorized {
				writeRenewalFailure(w, err)
			} else {
				writeErr(w, 502, "api_error", "grok_usage_upstream_error", err.Error())
			}
			return
		}
		if status == 401 {
			writeKeptRefusal(w, body)
			return
		}
	}
	if status != http.StatusOK {
		writeErr(w, status, "api_error", "grok_usage_error", strings.TrimSpace(string(body)))
		return
	}

	// Align with opencode-grok-auth@0.2.15 (/v1/billing?format=credits).
	var parsed struct {
		Config struct {
			CreditUsagePercent float64 `json:"creditUsagePercent"`
			BillingPeriodEnd   string  `json:"billingPeriodEnd"`
			CurrentPeriod      *struct {
				Type string `json:"type"`
				End  string `json:"end"`
			} `json:"currentPeriod"`
			OnDemandCap *struct {
				Val float64 `json:"val"`
			} `json:"onDemandCap"`
			OnDemandUsed *struct {
				Val float64 `json:"val"`
			} `json:"onDemandUsed"`
		} `json:"config"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		writeErr(w, http.StatusBadGateway, "api_error", "grok_usage_decode_error", err.Error())
		return
	}

	name := "Allowance"
	var span int64
	resetsAt := strings.TrimSpace(parsed.Config.BillingPeriodEnd)
	if parsed.Config.CurrentPeriod != nil {
		if end := strings.TrimSpace(parsed.Config.CurrentPeriod.End); end != "" {
			resetsAt = end
		}
		switch strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(parsed.Config.CurrentPeriod.Type)), "USAGE_PERIOD_TYPE_") {
		case "DAILY":
			name, span = "1 day", 24*3600
		case "WEEKLY":
			name, span = "7 days", 7*24*3600
		case "MONTHLY":
			name, span = "Month", 30*24*3600
		}
	}
	pct := parsed.Config.CreditUsagePercent
	windows := []provider.UsageWindow{{
		Name:        name,
		Key:         "7d",
		Utilization: pct,
		SpanSeconds: span,
		ResetsAt:    resetsAt,
	}}
	// Prepend virtual 100% rate-limit window when upstream recently 429'd (Magpie usage.test.mjs).
	h.rlMu.Lock()
	rlUntil := h.rateLimitedUntil
	h.rlMu.Unlock()
	if rlUntil.After(time.Now()) {
		windows = append([]provider.UsageWindow{{
			Name:        "Rate limit",
			Key:         "5h",
			Utilization: 100,
			ResetsAt:    rlUntil.UTC().Format(time.RFC3339),
		}}, windows...)
	}
	if parsed.Config.OnDemandCap != nil && parsed.Config.OnDemandCap.Val > 0 {
		var used float64
		if parsed.Config.OnDemandUsed != nil {
			used = parsed.Config.OnDemandUsed.Val
		}
		windows = append(windows, provider.UsageWindow{
			Name:        "On-demand",
			Key:         "on_demand",
			Utilization: (100 * used) / parsed.Config.OnDemandCap.Val,
			ResetsAt:    resetsAt,
		})
	}
	q5h := 0.0
	reset5h := ""
	if rlUntil.After(time.Now()) {
		q5h = 100
		reset5h = rlUntil.UTC().Format(time.RFC3339)
	}
	rep := provider.UsageReport{
		UsageScope:     "full",
		Quota5hUsedPct: q5h,
		Reset5hAt:      reset5h,
		Quota7dUsedPct: pct,
		Reset7dAt:      resetsAt,
		Windows:        windows,
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rep)
}

// splitGrokModelWindow splits a context-window variant model ID like "grok-4.7@500k"
// into its base model ("grok-4.7") and numeric window ("500000") (matching Magpie modelOf).
func splitGrokModelWindow(model string) (baseModel, ctxWindow string) {
	at := strings.LastIndex(model, "@")
	if at <= 0 || at >= len(model)-1 {
		return model, ""
	}
	suffix := strings.ToLower(strings.TrimSpace(model[at+1:]))
	m := grokWindowRe.FindStringSubmatch(suffix)
	if len(m) != 3 {
		return model, ""
	}
	n, err := strconv.Atoi(m[1])
	if err != nil || n <= 0 {
		return model, ""
	}
	switch m[2] {
	case "k":
		n *= 1000
	case "m":
		n *= 1000000
	}
	return strings.TrimSpace(model[:at]), strconv.Itoa(n)
}

func rewriteGrokModelInBody(body []byte, baseModel string) []byte {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var m map[string]any
	if dec.Decode(&m) != nil || m == nil {
		return body
	}
	m["model"] = baseModel
	if out, err := json.Marshal(m); err == nil {
		return out
	}
	return body
}

func (h *WorkerHandler) clearRateLimit() {
	h.rlMu.Lock()
	h.rateLimitedUntil = time.Time{}
	h.rlMu.Unlock()
}

func (h *WorkerHandler) recordRateLimit(hdr http.Header) time.Time {
	dur := 5 * time.Minute
	now := time.Now()
	if ra := strings.TrimSpace(hdr.Get("Retry-After")); ra != "" {
		if secs, err := strconv.Atoi(ra); err == nil && secs > 0 {
			dur = time.Duration(secs) * time.Second
		} else if t, err := http.ParseTime(ra); err == nil && t.After(now) {
			dur = t.Sub(now)
		}
	} else if reset := findRateLimitResetHeader(hdr); reset != "" {
		if ts, err := strconv.ParseInt(reset, 10, 64); err == nil && ts > 0 {
			switch {
			case ts > 1_000_000_000_000: // epoch milliseconds
				if t := time.UnixMilli(ts); t.After(now) {
					dur = t.Sub(now)
				}
			case ts > 1_000_000_000: // epoch seconds
				if t := time.Unix(ts, 0); t.After(now) {
					dur = t.Sub(now)
				}
			default: // relative seconds
				dur = time.Duration(ts) * time.Second
			}
		}
	}
	if dur > 24*time.Hour {
		dur = 24 * time.Hour
	}
	h.rlMu.Lock()
	until := now.Add(dur)
	if until.After(h.rateLimitedUntil) {
		h.rateLimitedUntil = until
	}
	effective := h.rateLimitedUntil
	h.rlMu.Unlock()
	return effective
}

func findRateLimitResetHeader(hdr http.Header) string {
	if v := strings.TrimSpace(hdr.Get("x-ratelimit-reset")); v != "" {
		return v
	}
	for k, vals := range hdr {
		low := strings.ToLower(k)
		if strings.Contains(low, "ratelimit") && strings.Contains(low, "reset") && len(vals) > 0 {
			if v := strings.TrimSpace(vals[0]); v != "" {
				return v
			}
		}
	}
	return ""
}

func setGrokRateLimitQuotaHeader(dst http.Header, until time.Time) {
	if until.IsZero() {
		return
	}
	resetsAt := until.UTC().Format(time.RFC3339)
	rep := provider.UsageReport{
		UsageScope:     "partial",
		Quota5hUsedPct: 100,
		Reset5hAt:      resetsAt,
		Windows: []provider.UsageWindow{{
			Name:        "Rate limit",
			Key:         "5h",
			Utilization: 100,
			ResetsAt:    resetsAt,
		}},
	}
	if encoded, err := json.Marshal(rep); err == nil {
		dst.Set("X-Apiary-Quota", string(encoded))
	}
}

func copyGrokErrorHeaders(dst, src http.Header) {
	if src == nil {
		return
	}
	for k, vals := range src {
		low := strings.ToLower(k)
		if low == "retry-after" || strings.HasPrefix(low, "x-ratelimit-") {
			for _, v := range vals {
				dst.Add(k, v)
			}
		}
	}
}

func (h *WorkerHandler) handleResponses(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "read_body_error", err.Error())
		return
	}
	autoXSearch := strings.TrimSpace(os.Getenv("GROK_AUTO_X_SEARCH")) == "1"
	shaped := ShapeResponsesBodyWithOptions(rawBody, autoXSearch)

	var meta struct {
		Model          string `json:"model"`
		PromptCacheKey string `json:"prompt_cache_key"`
		Stream         bool   `json:"stream"`
	}
	_ = json.Unmarshal(shaped, &meta)

	// P0 #3 & Magpie modelOf: always send x-grok-model-override for any model, and rewrite @<window> variants.
	modelOverride, ctxWindow := strings.TrimSpace(meta.Model), ""
	if base, win := splitGrokModelWindow(meta.Model); win != "" {
		modelOverride, ctxWindow = base, win
		shaped = rewriteGrokModelInBody(shaped, base)
	}

	rawConvID := strings.TrimSpace(meta.PromptCacheKey)
	if rawConvID == "" {
		rawConvID = strings.TrimSpace(r.Header.Get("Session-Id"))
	}
	agentID := h.resolvedAgentID()
	convID := scopeGrokConvID(agentID, rawConvID)
	sendBody := shaped
	if agentID != "" && convID != "" && strings.TrimSpace(meta.PromptCacheKey) != "" {
		sendBody = rewriteGrokPromptCacheKey(shaped, convID)
	}

	// P1 #1: Pre-first-byte cutRetry (up to 3 attempts on transport/EOF cuts, sharing at most one 401 renewal).
	const maxCutAttempts = 3
	renewedOnce := false
	for attempt := 0; attempt < maxCutAttempts; attempt++ {
		resp, cred, isAuthErr, renewTransient, uerr := h.doUpstream(r.Context(), sendBody, convID, modelOverride, ctxWindow, r.Header, nil, nil)
		if uerr != nil {
			if isAuthErr || errors.Is(uerr, ErrAuthExpired) {
				writeErr(w, http.StatusUnauthorized, "authentication_error", "grok_auth_expired", uerr.Error())
				return
			}
			if renewTransient {
				w.Header().Set("Retry-After", "60")
				writeErr(w, http.StatusServiceUnavailable, "api_error", "grok_renew_unavailable", uerr.Error())
				return
			}
			if attempt+1 < maxCutAttempts && r.Context().Err() == nil && grokCutErrRe.MatchString(uerr.Error()) {
				continue
			}
			writeErr(w, http.StatusBadGateway, "api_error", "grok_upstream_error", uerr.Error())
			return
		}

		noRetry := grokNoRetry(w, resp)
		if resp.StatusCode == http.StatusUnauthorized {
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, provider.WorkerErrorLimit))
			resp.Body.Close()
			if grokErrorProgress(w, errBody) {
				return
			}
			if !renewedOnce && !noRetry && w.Header().Get("X-Apiary-No-Retry") != "1" {
				renewedOnce = true
				retryResp, _, retryAuthErr, retryRenewTransient, rerr := h.doUpstream(r.Context(), sendBody, convID, modelOverride, ctxWindow, r.Header, cred, errBody)
				if rerr != nil {
					if retryAuthErr || retryRenewTransient {
						writeRenewalFailure(w, rerr)
						return
					}
					if attempt+1 < maxCutAttempts && r.Context().Err() == nil && grokCutErrRe.MatchString(rerr.Error()) {
						continue
					}
					writeErr(w, http.StatusBadGateway, "api_error", "grok_upstream_error", rerr.Error())
					return
				}
				noRetry = grokNoRetry(w, retryResp)
				if retryResp.StatusCode == http.StatusUnauthorized {
					retryBody, _ := io.ReadAll(io.LimitReader(retryResp.Body, provider.WorkerErrorLimit))
					retryResp.Body.Close()
					if grokErrorProgress(w, retryBody) {
						return
					}
					writeKeptRefusal(w, retryBody)
					return
				}
				resp = retryResp
			} else {
				writeKeptRefusal(w, errBody)
				return
			}
		}

		if resp.StatusCode >= 400 {
			errBody, _ := io.ReadAll(io.LimitReader(resp.Body, provider.WorkerErrorLimit))
			resp.Body.Close()
			if grokErrorProgress(w, errBody) {
				return
			}
			if resp.StatusCode == http.StatusTooManyRequests {
				rlUntil := h.recordRateLimit(resp.Header)
				setGrokRateLimitQuotaHeader(w.Header(), rlUntil)
			}
			copyGrokErrorHeaders(w.Header(), resp.Header)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(resp.StatusCode)
			_, _ = w.Write(errBody)
			return
		}

		h.clearRateLimit()

		if strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
			wroteAny, sseErr := h.relaySSE(r.Context(), w, resp)
			resp.Body.Close()
			if !noRetry && !wroteAny && sseErr != nil && attempt+1 < maxCutAttempts && r.Context().Err() == nil && grokCutErrRe.MatchString(sseErr.Error()) {
				continue
			}
			if !wroteAny && sseErr != nil {
				writeErr(w, http.StatusBadGateway, "api_error", "grok_stream_cut", sseErr.Error())
			}
			return
		}

		rawResp, rerr := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
		resp.Body.Close()
		if rerr != nil {
			if !noRetry && len(rawResp) == 0 && attempt+1 < maxCutAttempts && r.Context().Err() == nil && grokCutErrRe.MatchString(rerr.Error()) {
				continue
			}
			writeErr(w, http.StatusBadGateway, "api_error", "grok_upstream_read_error", rerr.Error())
			return
		}
		rawResp = provider.AnnotateResponse(rawResp)
		if inTok, outTok, ccTok, crTok := provider.ResponseUsage(rawResp); inTok > 0 || outTok > 0 || ccTok > 0 || crTok > 0 {
			w.Header().Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=%d,cr=%d", inTok, outTok, ccTok, crTok))
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(rawResp)
		return
	}
}

func grokNoRetry(w http.ResponseWriter, resp *http.Response) bool {
	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get("X-Should-Retry")), "false") {
		return false
	}
	w.Header().Set("X-Apiary-No-Retry", "1")
	return true
}

// A policy refusal does not justify rotating credentials or exhausting quota.
func grokErrorProgress(w http.ResponseWriter, body []byte) bool {
	e := provider.DecodeStreamError(body)
	if e.NoRetry || json.Valid(body) && provider.ResponseStarted(body) {
		w.Header().Set("X-Apiary-No-Retry", "1")
		in, out, cc, cr := provider.ResponseUsage(body)
		if in+out+cc+cr > 0 {
			w.Header().Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=%d,cr=%d", in, out, cc, cr))
		}
	}
	if !provider.IsPolicyRefusal(e.Code, e.Type, e.Message) {
		return false
	}
	e.MarkRefusal(w.Header())
	e.WriteHTTP(w)
	return true
}

// A newly rotated key was also refused. Return the vendor's 401 body,
// and tell the gateway that the account must remain signed in.
func writeKeptRefusal(w http.ResponseWriter, body []byte) {
	w.Header().Set("X-Apiary-Sign-In", "kept")
	if json.Valid(body) {
		w.Header().Set("Content-Type", "application/json")
	} else {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	}
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write(body)
}

// A 401 after a renewal attempt describes the rejected token. The
// gateway keeps the sign-in unless the CLI confirms it ended.
func writeRenewalFailure(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errTransient401):
		w.Header().Set("Retry-After", "60")
		writeErr(w, 503, "server_error", "auth_refused_transient", err.Error())
	case errors.Is(err, ErrAuthExpired):
		writeErr(w, 401, "authentication_error", "grok_auth_expired", err.Error())
	default:
		writeErr(w, 401, "authentication_error", "sign_in_unrenewed", "Grok could not renew this sign-in: "+err.Error())
	}
}

func (h *WorkerHandler) doUpstream(ctx context.Context, body []byte, convID, modelOverride, ctxWindow string, incomingHdr http.Header, old *Credential, said []byte) (*http.Response, *Credential, bool, bool, error) {
	cred, err := h.auth.afterRefusal(ctx, old, said)
	if err != nil {
		if errors.Is(err, ErrAuthExpired) {
			return nil, nil, true, false, err
		}
		return nil, nil, false, true, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.cfg.BaseURL+"/responses", bytes.NewReader(body))
	if err != nil {
		return nil, cred, false, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	h.applyHeaders(ctx, req.Header, cred.Key, convID, modelOverride, ctxWindow, true, incomingHdr)
	resp, err := h.cfg.HTTPClient.Do(req)
	return resp, cred, false, false, err
}

func (h *WorkerHandler) applyHeaders(ctx context.Context, hdr http.Header, key, convID, modelOverride, ctxWindow string, isResponses bool, incomingHdr http.Header) {
	arch := runtime.GOARCH
	if arch == "amd64" {
		arch = "x86_64"
	} else if arch == "arm64" {
		arch = "aarch64"
	}
	osName := runtime.GOOS
	if osName == "darwin" {
		osName = "macos"
	}
	ver := h.auth.ClientVersion(ctx)
	agentID := h.resolvedAgentID()
	hdr.Set("Authorization", "Bearer "+key)
	hdr.Set("x-xai-token-auth", "xai-grok-cli")
	hdr.Set("x-grok-client-version", ver)
	hdr.Set("x-grok-client-identifier", "grok-shell")
	hdr.Set("x-grok-client-mode", "headless")
	hdr.Set("User-Agent", fmt.Sprintf("grok-shell/%s (%s; %s)", ver, osName, arch))
	if agentID != "" {
		hdr.Set("x-grok-agent-id", agentID)
	}
	if isResponses {
		hdr.Set("x-grok-req-id", uuid.NewString())
		if incomingHdr == nil || strings.TrimSpace(incomingHdr.Get("x-grok-doom-loop-check")) == "" {
			hdr.Set("x-grok-doom-loop-check", "1024")
		} else {
			hdr.Set("x-grok-doom-loop-check", strings.TrimSpace(incomingHdr.Get("x-grok-doom-loop-check")))
		}
		if incomingHdr == nil || strings.TrimSpace(incomingHdr.Get("x-grok-exact-repetition-check")) == "" {
			hdr.Set("x-grok-exact-repetition-check", "64")
		} else {
			hdr.Set("x-grok-exact-repetition-check", strings.TrimSpace(incomingHdr.Get("x-grok-exact-repetition-check")))
		}
	}
	if modelOverride != "" {
		hdr.Set("x-grok-model-override", modelOverride)
	}
	if ctxWindow != "" {
		hdr.Set("x-grok-context-window", ctxWindow)
	}
	if conv := strings.TrimSpace(convID); conv != "" {
		hdr.Set("x-grok-conv-id", conv)
		if agentID != "" && isResponses {
			hdr.Set("x-grok-session-id", conv)
		}
	}
}

// relaySSE forwards an upstream SSE stream to w, deferring WriteHeader until the first non-empty
// SSE event arrives so pre-first-byte transport cuts can be retried cleanly (Magpie cutRetry).
func (h *WorkerHandler) relaySSE(ctx context.Context, w http.ResponseWriter, resp *http.Response) (wroteAny bool, scanErr error) {
	flusher, _ := w.(http.Flusher)
	begin := func() {
		if wroteAny {
			return
		}
		wroteAny = true
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(resp.StatusCode)
	}

	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 4<<20)

	var curEvent string
	var curData strings.Builder
	flush := func() {
		data := strings.TrimSpace(curData.String())
		ev := curEvent
		curEvent = ""
		curData.Reset()
		if data == "" {
			return
		}
		begin()
		if strings.Contains(data, `"output_text"`) {
			data = string(provider.AnnotateResponse([]byte(data)))
		}
		if strings.Contains(data, `"usage"`) {
			var env struct{ Response json.RawMessage }
			if json.Unmarshal([]byte(data), &env) == nil {
				if len(env.Response) == 0 {
					env.Response = json.RawMessage(data)
				}
				if inTok, outTok, ccTok, crTok := provider.ResponseUsage(env.Response); inTok > 0 || outTok > 0 || ccTok > 0 || crTok > 0 {
					_, _ = fmt.Fprintf(w, ": apiary-usage in=%d out=%d cc=%d cr=%d\n\n", inTok, outTok, ccTok, crTok)
				}
			}
		}
		if ev != "" {
			_, _ = fmt.Fprintf(w, "event: %s\n", ev)
		}
		_, _ = fmt.Fprintf(w, "data: %s\n\n", strings.ReplaceAll(data, "\n", "\ndata: "))
		if flusher != nil {
			flusher.Flush()
		}
	}

	for sc.Scan() {
		if ctx.Err() != nil {
			return wroteAny, ctx.Err()
		}
		line := strings.TrimRight(sc.Text(), "\r")
		if line == "" {
			flush()
			continue
		}
		if after, ok := strings.CutPrefix(line, "event:"); ok {
			curEvent = strings.TrimSpace(after)
		} else if after, ok := strings.CutPrefix(line, "data:"); ok {
			if curData.Len() > 0 {
				curData.WriteByte('\n')
			}
			curData.WriteString(strings.TrimSpace(after))
		}
	}
	flush()
	if err := sc.Err(); err != nil {
		return wroteAny, err
	}
	if !wroteAny {
		begin()
	}
	return wroteAny, nil
}

func writeErr(w http.ResponseWriter, status int, typ, code, msg string) {
	if code == "sign_in_unrenewed" {
		w.Header().Set("X-Apiary-Sign-In", "kept")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"type":    typ,
			"code":    code,
			"message": msg,
		},
	})
}
