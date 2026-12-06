package grokbridge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

var turnedAwayRe = regexp.MustCompile(`(?i)invalid or expired credentials`)

// WorkerHandler serves /v1/responses, /_internal/usage, /_internal/models, and /healthz
// inside a Grok Hive Pod.
type WorkerHandler struct {
	cfg  Config
	auth *AuthManager

	modelsMu      sync.Mutex
	modelsFetched time.Time
	cachedModels  []provider.ModelOption
}

func NewWorkerHandler(cfg Config) *WorkerHandler {
	cfg.normalize()
	return &WorkerHandler{
		cfg:  cfg,
		auth: NewAuthManager(cfg),
	}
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

	doFetch := func(forceRenew bool) (int, []byte, error) {
		cred, err := h.auth.Credential(ctx, forceRenew)
		if err != nil {
			return 0, nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.cfg.BaseURL+"/models", nil)
		if err != nil {
			return 0, nil, err
		}
		h.applyHeaders(req.Header, cred.Key, "")
		req.Header.Set("Accept", "application/json")
		resp, err := h.cfg.HTTPClient.Do(req)
		if err != nil {
			return 0, nil, err
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		return resp.StatusCode, body, nil
	}

	status, body, err := doFetch(false)
	if err != nil {
		return nil, err
	}
	if status == http.StatusUnauthorized {
		status, body, err = doFetch(true)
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
	cred, err := h.auth.Credential(r.Context(), false)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "authentication_error", "grok_auth_error", err.Error())
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, h.cfg.BaseURL+"/billing?format=credits", nil)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "api_error", "usage_req_error", err.Error())
		return
	}
	req.Header.Set("Authorization", "Bearer "+cred.Key)
	req.Header.Set("Accept", "application/json")

	resp, err := h.cfg.HTTPClient.Do(req)
	if err != nil {
		writeErr(w, http.StatusBadGateway, "api_error", "grok_usage_upstream_error", err.Error())
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		writeErr(w, resp.StatusCode, "api_error", "grok_usage_error", strings.TrimSpace(string(body)))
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
	rep := provider.UsageReport{
		UsageScope:     "full",
		Quota7dUsedPct: pct,
		Reset7dAt:      resetsAt,
		Windows:        windows,
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rep)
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
	shaped := ShapeResponsesBody(rawBody)

	var meta struct {
		PromptCacheKey string `json:"prompt_cache_key"`
		Stream         bool   `json:"stream"`
	}
	_ = json.Unmarshal(shaped, &meta)

	resp, err := h.doUpstream(r.Context(), shaped, meta.PromptCacheKey, false)
	if err != nil {
		writeErr(w, http.StatusBadGateway, "api_error", "grok_upstream_error", err.Error())
		return
	}
	if resp.StatusCode == http.StatusUnauthorized {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
		// Align with opencode-grok-auth@0.2.15 (plugins#818):
		// Only 401 containing "invalid or expired credentials" indicates an expired token;
		// generic transient "Authentication required" after long timeouts is retryable (503).
		if !turnedAwayRe.Match(errBody) {
			w.Header().Set("Retry-After", "60")
			writeErr(w, http.StatusServiceUnavailable, "api_error", "grok_transient_401", strings.TrimSpace(string(errBody)))
			return
		}
		retryResp, rerr := h.doUpstream(r.Context(), shaped, meta.PromptCacheKey, true)
		if rerr != nil {
			writeErr(w, http.StatusUnauthorized, "authentication_error", "grok_auth_expired", rerr.Error())
			return
		}
		resp = retryResp
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, io.LimitReader(resp.Body, 2<<20))
		return
	}

	if strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream") {
		h.relaySSE(r.Context(), w, resp)
		return
	}

	rawResp, _ := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if inTok, outTok, crTok := extractJSONUsage(rawResp); inTok > 0 || outTok > 0 {
		w.Header().Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=0,cr=%d", inTok, outTok, crTok))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(rawResp)
}

func (h *WorkerHandler) doUpstream(ctx context.Context, body []byte, convID string, forceRenew bool) (*http.Response, error) {
	cred, err := h.auth.Credential(ctx, forceRenew)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.cfg.BaseURL+"/responses", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	h.applyHeaders(req.Header, cred.Key, convID)
	return h.cfg.HTTPClient.Do(req)
}

func (h *WorkerHandler) applyHeaders(hdr http.Header, key, convID string) {
	arch := runtime.GOARCH
	if arch == "amd64" {
		arch = "x86_64"
	} else if arch == "arm64" {
		arch = "aarch64"
	}
	hdr.Set("Authorization", "Bearer "+key)
	hdr.Set("x-grok-client-version", h.cfg.ClientVersion)
	hdr.Set("x-grok-client-identifier", "grok-shell")
	hdr.Set("x-grok-client-mode", "headless")
	hdr.Set("User-Agent", fmt.Sprintf("grok-shell/%s (%s; %s)", h.cfg.ClientVersion, runtime.GOOS, arch))
	hdr.Set("x-grok-doom-loop-check", "1024")
	hdr.Set("x-grok-exact-repetition-check", "64")
	if strings.TrimSpace(convID) != "" {
		hdr.Set("x-grok-conv-id", strings.TrimSpace(convID))
	}
}

func (h *WorkerHandler) relaySSE(ctx context.Context, w http.ResponseWriter, resp *http.Response) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(resp.StatusCode)
	flusher, _ := w.(http.Flusher)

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
		if ev == "response.completed" || strings.Contains(data, `"response.completed"`) {
			var env struct {
				Response json.RawMessage `json:"response"`
			}
			if json.Unmarshal([]byte(data), &env) == nil && len(env.Response) > 0 {
				if inTok, outTok, crTok := extractJSONUsage(env.Response); inTok > 0 || outTok > 0 {
					_, _ = fmt.Fprintf(w, ": apiary-usage in=%d out=%d cc=0 cr=%d\n\n", inTok, outTok, crTok)
				}
			}
		}
		if ev != "" {
			_, _ = fmt.Fprintf(w, "event: %s\n", ev)
		}
		_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
		if flusher != nil {
			flusher.Flush()
		}
	}

	for sc.Scan() {
		if ctx.Err() != nil {
			return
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
}

func extractJSONUsage(raw []byte) (inTok, outTok, crTok int64) {
	var v struct {
		Usage struct {
			InputTokens        int64 `json:"input_tokens"`
			OutputTokens       int64 `json:"output_tokens"`
			InputTokensDetails struct {
				CachedTokens int64 `json:"cached_tokens"`
			} `json:"input_tokens_details"`
		} `json:"usage"`
	}
	if json.Unmarshal(raw, &v) != nil {
		return 0, 0, 0
	}
	return v.Usage.InputTokens, v.Usage.OutputTokens, v.Usage.InputTokensDetails.CachedTokens
}

func writeErr(w http.ResponseWriter, status int, typ, code, msg string) {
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
