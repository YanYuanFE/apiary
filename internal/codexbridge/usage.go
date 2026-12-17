package codexbridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

// whamUsageURL derives https://chatgpt.com/backend-api/wham/usage from CodexBaseURL
// (https://chatgpt.com/backend-api/codex -> https://chatgpt.com/backend-api/wham/usage).
func whamUsageURL(codexBase string) string {
	base := strings.TrimRight(codexBase, "/")
	if prefix, ok := strings.CutSuffix(base, "/codex"); ok {
		return prefix + "/wham/usage"
	}
	return base + "/wham/usage"
}

// FetchUsage actively queries ChatGPT's /backend-api/wham/usage endpoint using Codex headers.
func FetchUsage(ctx context.Context, cfg Config, tm *TokenManager) (*provider.UsageReport, int, error) {
	cfg.normalize()
	doOnce := func(forceRefresh bool) (*http.Response, error) {
		tok, accountID, err := tm.Token(ctx, forceRefresh)
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, whamUsageURL(cfg.CodexBaseURL), nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		if accountID != "" {
			req.Header.Set("chatgpt-account-id", accountID)
		}
		req.Header.Set("Accept", "application/json")
		ApplyClientHeaders(req.Header, cfg.effectiveCodexVersion(), cfg.ClientKind)
		return getUsage(cfg.HTTPClient, req)
	}

	resp, err := doOnce(false)
	if err != nil {
		if errors.Is(err, ErrAuthExpired) {
			return nil, http.StatusUnauthorized, err
		}
		return nil, http.StatusBadGateway, fmt.Errorf("fetch wham usage: %w", err)
	}
	if resp.StatusCode == http.StatusUnauthorized {
		resp.Body.Close()
		retryResp, rerr := doOnce(true)
		if rerr != nil {
			if errors.Is(rerr, ErrAuthExpired) {
				return nil, http.StatusUnauthorized, rerr
			}
			return nil, http.StatusBadGateway, fmt.Errorf("fetch wham usage retry: %w", rerr)
		}
		resp = retryResp
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return nil, http.StatusBadGateway, fmt.Errorf("read wham usage body: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode, fmt.Errorf("wham usage HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	rep, err := ParseWhamUsageJSON(body, time.Now().UTC())
	if err != nil {
		return nil, http.StatusBadGateway, err
	}
	return rep, http.StatusOK, nil
}

// ParseWhamUsageJSON parses /backend-api/wham/usage into a canonical provider.UsageReport.
func ParseWhamUsageJSON(raw []byte, now time.Time) (*provider.UsageReport, error) {
	var data struct {
		PlanType  string `json:"plan_type"`
		RateLimit *struct {
			Allowed         *bool       `json:"allowed"`
			PrimaryWindow   *whamWindow `json:"primary_window"`
			SecondaryWindow *whamWindow `json:"secondary_window"`
		} `json:"rate_limit"`
		Credits *struct {
			HasCredits bool `json:"has_credits"`
			Unlimited  bool `json:"unlimited"`
			Balance    any  `json:"balance"`
		} `json:"credits"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, fmt.Errorf("decode wham usage: %w", err)
	}

	rep := &provider.UsageReport{
		UsageScope: "full",
		PlanType:   strings.TrimSpace(data.PlanType),
		Windows:    []provider.UsageWindow{},
	}
	if data.Credits != nil {
		rep.Unlimited = data.Credits.Unlimited
		if data.Credits.Balance != nil {
			rep.CreditsBalance = fmt.Sprint(data.Credits.Balance)
		}
		rep.HasCredits = data.Credits.Unlimited || (data.Credits.HasCredits && hasPositiveBalance(rep.CreditsBalance))
	}
	if data.RateLimit != nil {
		if w := data.RateLimit.PrimaryWindow; w != nil {
			addWhamWindow(rep, "Current session", "5h", w, now)
		}
		if w := data.RateLimit.SecondaryWindow; w != nil {
			addWhamWindow(rep, "Current week", "7d", w, now)
		}
		// Match Magpie's codexAtLimit: when the backend explicitly says rate_limit.allowed=true,
		// the account is still allowed to serve turns even if a window reads 100%.
		if data.RateLimit.Allowed != nil && *data.RateLimit.Allowed {
			if rep.Quota5hUsedPct >= 100 {
				rep.Quota5hUsedPct = 99.9
			}
			if rep.Quota7dUsedPct >= 100 {
				rep.Quota7dUsedPct = 99.9
			}
		}
	}
	return rep, nil
}

type whamWindow struct {
	UsedPercent       float64 `json:"used_percent"`
	LimitWindowSecs   int64   `json:"limit_window_seconds"`
	ResetAfterSeconds int64   `json:"reset_after_seconds"`
	ResetAt           int64   `json:"reset_at"`
}

func addWhamWindow(rep *provider.UsageReport, name, defaultKey string, w *whamWindow, now time.Time) {
	if w == nil {
		return
	}
	span := w.LimitWindowSecs
	// Ignore placeholder zero-value windows with no span and no reset timestamp (Magpie codex_limits.go).
	if span <= 0 && w.UsedPercent <= 0 && w.ResetAt <= 0 && w.ResetAfterSeconds <= 0 {
		return
	}
	key := defaultKey
	if span >= 24*3600 {
		key = "7d"
	} else if span > 0 {
		key = "5h"
	}
	var resetsAt string
	if w.ResetAt > 0 {
		resetsAt = time.Unix(w.ResetAt, 0).UTC().Format(time.RFC3339)
	} else if w.ResetAfterSeconds > 0 {
		resetsAt = now.Add(time.Duration(w.ResetAfterSeconds) * time.Second).UTC().Format(time.RFC3339)
	}
	rep.Windows = append(rep.Windows, provider.UsageWindow{
		Name:        name,
		Key:         key,
		Utilization: w.UsedPercent,
		SpanSeconds: span,
		ResetsAt:    resetsAt,
	})
	if key == "7d" {
		if w.UsedPercent > 0 || rep.Quota7dUsedPct == 0 || resetsAt != "" {
			rep.Quota7dUsedPct = w.UsedPercent
			if resetsAt != "" {
				rep.Reset7dAt = resetsAt
			}
		}
	} else {
		if w.UsedPercent > 0 || rep.Quota5hUsedPct == 0 || resetsAt != "" {
			rep.Quota5hUsedPct = w.UsedPercent
			if resetsAt != "" {
				rep.Reset5hAt = resetsAt
			}
		}
	}
}

// ParseCodexLimitHeaders extracts passive real-time rate-limit windows and credits from
// ChatGPT Codex response headers (x-codex-primary-*, x-codex-secondary-*, x-codex-credits-*).
func ParseCodexLimitHeaders(h http.Header, now time.Time) *provider.UsageReport {
	var rep provider.UsageReport
	rep.UsageScope = "passive"
	found := false

	parseWin := func(prefix, name, defaultKey string) {
		usedStr := strings.TrimSpace(h.Get(prefix + "-used-percent"))
		if usedStr == "" {
			return
		}
		used, err := strconv.ParseFloat(usedStr, 64)
		if err != nil {
			return
		}
		var span int64
		if mins, err := strconv.ParseInt(strings.TrimSpace(h.Get(prefix+"-window-minutes")), 10, 64); err == nil && mins > 0 {
			span = mins * 60
		}
		var resetsAt string
		if after, err := strconv.ParseInt(strings.TrimSpace(h.Get(prefix+"-reset-after-seconds")), 10, 64); err == nil && after > 0 {
			resetsAt = now.Add(time.Duration(after) * time.Second).UTC().Format(time.RFC3339)
		} else if ts, err := strconv.ParseInt(strings.TrimSpace(h.Get(prefix+"-reset-at")), 10, 64); err == nil && ts > 0 {
			resetsAt = time.Unix(ts, 0).UTC().Format(time.RFC3339)
		}
		// Match Magpie codex_limits.go: ignore empty/placeholder headers (used=0 with no window span
		// and no reset time), which otherwise overwrite a real 7d primary window with 0%.
		if span <= 0 && used <= 0 && resetsAt == "" {
			return
		}
		found = true
		key := defaultKey
		if span >= 24*3600 {
			key = "7d"
		} else if span > 0 {
			key = "5h"
		}
		rep.Windows = append(rep.Windows, provider.UsageWindow{
			Name:        name,
			Key:         key,
			Utilization: used,
			SpanSeconds: span,
			ResetsAt:    resetsAt,
		})
		if key == "7d" {
			if used > 0 || rep.Quota7dUsedPct == 0 || resetsAt != "" {
				rep.Quota7dUsedPct = used
				if resetsAt != "" {
					rep.Reset7dAt = resetsAt
				}
			}
		} else {
			if used > 0 || rep.Quota5hUsedPct == 0 || resetsAt != "" {
				rep.Quota5hUsedPct = used
				if resetsAt != "" {
					rep.Reset5hAt = resetsAt
				}
			}
		}
	}

	parseWin("X-Codex-Primary", "Current session", "5h")
	parseWin("X-Codex-Secondary", "Current week", "7d")

	if v := strings.TrimSpace(h.Get("X-Codex-Credits-Has-Credits")); v != "" {
		rep.HasCredits = strings.EqualFold(v, "true") || v == "1"
		found = true
	}
	if v := strings.TrimSpace(h.Get("X-Codex-Credits-Unlimited")); v != "" {
		rep.Unlimited = strings.EqualFold(v, "true") || v == "1"
		found = true
	}
	if v := strings.TrimSpace(h.Get("X-Codex-Credits-Balance")); v != "" {
		rep.CreditsBalance = v
		found = true
	}
	if !found {
		return nil
	}
	return &rep
}

type codexRateLimitWindow struct {
	UsedPercent       float64 `json:"used_percent"`
	WindowMinutes     int64   `json:"window_minutes"`
	LimitWindowSecs   int64   `json:"limit_window_seconds"`
	ResetAfterSeconds int64   `json:"reset_after_seconds"`
	ResetsAt          int64   `json:"resets_at"`
	ResetAt           int64   `json:"reset_at"`
}

func (w *codexRateLimitWindow) toWhamWindow() *whamWindow {
	if w == nil {
		return nil
	}
	span := w.LimitWindowSecs
	if span <= 0 && w.WindowMinutes > 0 {
		span = w.WindowMinutes * 60
	}
	resetAt := w.ResetAt
	if resetAt <= 0 {
		resetAt = w.ResetsAt
	}
	return &whamWindow{
		UsedPercent:       w.UsedPercent,
		LimitWindowSecs:   span,
		ResetAfterSeconds: w.ResetAfterSeconds,
		ResetAt:           resetAt,
	}
}

type codexCreditsPayload struct {
	HasCredits bool `json:"has_credits"`
	Unlimited  bool `json:"unlimited"`
	Balance    any  `json:"balance"`
}

func hasPositiveBalance(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "<nil>") {
		return true
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return true
	}
	return v > 0
}

type codexRateLimitEvent struct {
	LimitName        string               `json:"limit_name"`
	Type             string               `json:"type"`
	MeteredLimitName string               `json:"metered_limit_name"`
	Credits          *codexCreditsPayload `json:"credits"`
	RateLimits       *struct {
		MeteredLimitName string                `json:"metered_limit_name"`
		Primary          *codexRateLimitWindow `json:"primary"`
		Secondary        *codexRateLimitWindow `json:"secondary"`
		Credits          *codexCreditsPayload  `json:"credits"`
	} `json:"rate_limits"`
}

func decodeRateLimitEvent(data []byte) *codexRateLimitEvent {
	var ev codexRateLimitEvent
	if json.Unmarshal(data, &ev) != nil || ev.RateLimits == nil {
		return nil
	}
	limitName := strings.TrimSpace(ev.MeteredLimitName)
	if limitName == "" {
		limitName = strings.TrimSpace(ev.RateLimits.MeteredLimitName)
	}
	if limitName == "" {
		limitName = strings.TrimSpace(ev.LimitName)
	}
	if limitName != "" && !strings.EqualFold(limitName, "codex") {
		return nil
	}
	if ev.Credits == nil {
		ev.Credits = ev.RateLimits.Credits
	}
	return &ev
}

// A prelude followed by an HTTP-style error never reaches the SSE reader.
// Fill missing handshake headers. Explicit headers on the error win.
func addSocketLimitHeaders(h http.Header, raw []byte) {
	ev := decodeRateLimitEvent(raw)
	if ev == nil {
		return
	}
	set := func(name string, value any) {
		if h.Get(name) == "" {
			h.Set(name, fmt.Sprint(value))
		}
	}
	window := func(prefix string, v *codexRateLimitWindow) {
		w := v.toWhamWindow()
		if w == nil {
			return
		}
		set(prefix+"-Used-Percent", w.UsedPercent)
		if w.LimitWindowSecs >= 60 {
			set(prefix+"-Window-Minutes", w.LimitWindowSecs/60)
		}
		if w.ResetAt > 0 {
			set(prefix+"-Reset-At", w.ResetAt)
		}
		if w.ResetAfterSeconds > 0 {
			set(prefix+"-Reset-After-Seconds", w.ResetAfterSeconds)
		}
	}
	window("X-Codex-Primary", ev.RateLimits.Primary)
	window("X-Codex-Secondary", ev.RateLimits.Secondary)
	if cr := ev.Credits; cr != nil {
		set("X-Codex-Credits-Has-Credits", cr.HasCredits)
		set("X-Codex-Credits-Unlimited", cr.Unlimited)
		if cr.Balance != nil {
			set("X-Codex-Credits-Balance", cr.Balance)
		}
	}
}

// ParseCodexRateLimitEvent extracts passive windows from a `codex.rate_limits` SSE data payload.
// Matches Magpie's codex_limits.go: reads window_minutes, top-level credits, and ignores
// per-model metered_limit_name events so they never overwrite the account's primary 5h/7d windows.
func ParseCodexRateLimitEvent(data []byte, now time.Time) *provider.UsageReport {
	ev := decodeRateLimitEvent(data)
	if ev == nil {
		return nil
	}
	rep := &provider.UsageReport{
		UsageScope: "passive",
		Windows:    []provider.UsageWindow{},
	}
	if ev.RateLimits.Primary != nil {
		addWhamWindow(rep, "Current session", "5h", ev.RateLimits.Primary.toWhamWindow(), now)
	}
	if ev.RateLimits.Secondary != nil {
		addWhamWindow(rep, "Current week", "7d", ev.RateLimits.Secondary.toWhamWindow(), now)
	}
	if credits := ev.Credits; credits != nil {
		rep.Unlimited = credits.Unlimited
		if credits.Balance != nil {
			rep.CreditsBalance = fmt.Sprint(credits.Balance)
		}
		rep.HasCredits = credits.Unlimited || (credits.HasCredits && hasPositiveBalance(rep.CreditsBalance))
	}
	if len(rep.Windows) == 0 && !rep.HasCredits && !rep.Unlimited {
		return nil
	}
	return rep
}
