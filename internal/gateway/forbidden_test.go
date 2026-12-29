package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
)

func TestClassifyForbidden(t *testing.T) {
	cases := []struct {
		name    string
		errCode string
		errMsg  string
		rawBody string
		want    ForbiddenClass
	}{
		{
			name:    "agy verification code",
			errCode: "agy_verification_required",
			errMsg:  "Please verify your account in your browser",
			want:    ForbiddenVerify,
		},
		{
			name:    "verification body text",
			rawBody: `{"error":{"message":"Verification required before continuing"}}`,
			want:    ForbiddenVerify,
		},
		{
			name:    "agy disabled code",
			errCode: "agy_account_disabled",
			errMsg:  "This service has been disabled in this account",
			want:    ForbiddenRestricted,
		},
		{
			name:    "agy license invalid #3501",
			errCode: "agy_license_invalid",
			errMsg:  "You do not have a valid license of this product (#3501)",
			want:    ForbiddenRestricted,
		},
		{
			name:    "google tos disabled",
			rawBody: `{"error":{"message":"This service has been disabled in this account for violation of Terms of Service."}}`,
			want:    ForbiddenRestricted,
		},
		{
			name:    "claude org disabled",
			rawBody: `{"type":"error","error":{"type":"permission_error","message":"This organization has been disabled."}}`,
			want:    ForbiddenRestricted,
		},
		{
			name:    "codex deactivated workspace",
			rawBody: `{"detail":{"code":"deactivated_workspace"}}`,
			want:    ForbiddenRestricted,
		},
		{
			name:    "agy not eligible code",
			errCode: "agy_not_eligible",
			errMsg:  "Eligibility check failed",
			want:    ForbiddenNotEligible,
		},
		{
			name:    "agy not eligible text",
			rawBody: `{"error":{"message":"Antigravity is not currently available in your location"}}`,
			want:    ForbiddenNotEligible,
		},
		{
			name:    "plain cloudflare or waf 403",
			errCode: "Forbidden",
			errMsg:  "Access denied",
			rawBody: `<html>Just a moment...</html>`,
			want:    ForbiddenPlain,
		},
		{
			name: "empty 403",
			want: ForbiddenPlain,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClassifyForbidden(tc.errCode, tc.errMsg, tc.rawBody); got != tc.want {
				t.Fatalf("ClassifyForbidden(%q, %q, %q) = %v, want %v", tc.errCode, tc.errMsg, tc.rawBody, got, tc.want)
			}
		})
	}

	// Permanent bans auto-pause; transient verification/eligibility/plain 403s do not.
	if !IsAccountDisabled("agy_account_disabled", "", "") {
		t.Fatal("agy_account_disabled must be classified as disabled")
	}
	if !IsAccountDisabled("agy_license_invalid", "", "") {
		t.Fatal("agy_license_invalid must be classified as disabled")
	}
	if !IsAccountDisabled("", "This service has been disabled in this account for violation of Terms of Service.", "") {
		t.Fatal("ToS disabled message must be classified as disabled")
	}
	if IsAccountDisabled("agy_verification_required", "Please verify your account in your browser", "") {
		t.Fatal("verification required must not auto-pause")
	}
	if IsAccountDisabled("agy_not_eligible", "Eligibility check failed", "") {
		t.Fatal("generic eligibility check must not auto-pause")
	}
	if IsAccountDisabled("Forbidden", "Access denied", "") {
		t.Fatal("plain 403 must not auto-pause")
	}
	if IsAccountDisabled("account_restricted", "Eligibility check failed: not eligible for Antigravity", "") {
		t.Fatal("account_restricted with non-permanent eligibility error must not auto-pause")
	}
	if !IsAccountDisabled("account_restricted", "This service has been disabled in this account for violation of Terms of Service.", "") {
		t.Fatal("account_restricted with ToS ban message must trigger auto-pause")
	}

	// ShouldAutoPauseForbidden covers both permanent disablement and ineligibility (location/account).
	if !ShouldAutoPauseForbidden("agy_not_eligible", "Error: Eligibility check failed: Your current account is not eligible for Antigravity, because it is not currently available in your location.", "") {
		t.Fatal("agy_not_eligible must trigger auto-pause")
	}
	if !ShouldAutoPauseForbidden("subscription_sharing_user_not_eligible", "The ChatGPT user is not eligible for subscription sharing.", "") {
		t.Fatal("subscription_sharing_user_not_eligible must trigger auto-pause")
	}
	if !ShouldAutoPauseForbidden("agy_account_disabled", "", "") {
		t.Fatal("agy_account_disabled must trigger auto-pause")
	}
	if ShouldAutoPauseForbidden("agy_verification_required", "Please verify your account in your browser", "") {
		t.Fatal("agy_verification_required must not auto-pause")
	}
	if ShouldAutoPauseForbidden("Forbidden", "Access denied", "") {
		t.Fatal("plain 403 must not auto-pause")
	}
}

func TestParseUpstreamErrorBody(t *testing.T) {
	code, msg := parseUpstreamErrorBody([]byte(`{"error":{"type":"permission_error","code":"agy_verification_required","message":"Please verify your account in your browser"}}`))
	if code != "agy_verification_required" || msg != "Please verify your account in your browser" {
		t.Fatalf("unexpected parsed error: code=%q msg=%q", code, msg)
	}
	code, msg = parseUpstreamErrorBody([]byte(`{"detail":{"code":"deactivated_workspace","message":"workspace deactivated"}}`))
	if code != "deactivated_workspace" || msg != "workspace deactivated" {
		t.Fatalf("unexpected detail parsed error: code=%q msg=%q", code, msg)
	}
	code, msg = parseUpstreamErrorBody([]byte("  Cloudflare   403\nForbidden  "))
	if code != "" || msg != "Cloudflare 403 Forbidden" {
		t.Fatalf("unexpected plain text parsed error: code=%q msg=%q", code, msg)
	}
}

func TestPlainForbiddenAlikeStopsFailoverAndUnforbidsFirstAccount(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "apiary.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	_, rawKey, err := st.CreateGatewayKey(ctx, "gk-grok-test", "grok-test", nil, 0, 0)
	if err != nil {
		t.Fatalf("create key: %v", err)
	}

	seats := []scheduler.Seat{
		{AccountID: "grok-1", Provider: provider.ProviderGrok, Status: hive.StatusReady, MaxActive: 4, Quota5hUsedPct: 1},
		{AccountID: "grok-2", Provider: provider.ProviderGrok, Status: hive.StatusReady, MaxActive: 4, Quota5hUsedPct: 2},
		{AccountID: "grok-3", Provider: provider.ProviderGrok, Status: hive.StatusReady, MaxActive: 4, Quota5hUsedPct: 3},
	}

	var tried []string
	var forbiddenCalls []string
	var unforbidCalls []string

	gw := &Gateway{
		Store:    st,
		Guard:    guard.New(guard.Config{}),
		Strategy: scheduler.StrategyLeastUsed,
		SeatsFunc: func(context.Context) ([]scheduler.Seat, error) {
			return seats, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			tried = append(tried, seat.AccountID)
			if onErr := getErrorCallback(ctx); onErr != nil {
				onErr("waf_blocked", "Request blocked by upstream policy", `{"error":{"code":"waf_blocked","message":"Request blocked by upstream policy"}}`)
			}
			return http.StatusForbidden, true
		},
		OnUpstreamForbidden: func(ctx context.Context, accountID, model string, class ForbiddenClass) {
			if class != ForbiddenPlain {
				t.Errorf("expected ForbiddenPlain, got %v", class)
			}
			forbiddenCalls = append(forbiddenCalls, accountID)
		},
		OnUnforbid: func(ctx context.Context, accountID, model string) {
			unforbidCalls = append(unforbidCalls, accountID)
		},
	}
	mux := http.NewServeMux()
	gw.Register(mux)

	reqBody, _ := json.Marshal(map[string]any{
		"model": "grok-4.6",
		"input": "hello",
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 after alike plain 403s, got %d body=%s", rec.Code, rec.Body.String())
	}
	if len(tried) != 2 || tried[0] != "grok-1" || tried[1] != "grok-2" {
		t.Fatalf("expected failover to stop after 2nd plain 403 (never touching grok-3), got tried=%v", tried)
	}
	if len(forbiddenCalls) != 1 || forbiddenCalls[0] != "grok-1" {
		t.Fatalf("expected only grok-1 to be penalized before 2nd alike 403, got forbiddenCalls=%v", forbiddenCalls)
	}
	if len(unforbidCalls) != 1 || unforbidCalls[0] != "grok-1" {
		t.Fatalf("expected OnUnforbid to revert grok-1 cooldown, got unforbidCalls=%v", unforbidCalls)
	}

	logs, _, err := st.QueryRequestLogs(ctx, store.RequestLogsFilter{Limit: 10})
	if err != nil {
		t.Fatalf("query request logs: %v", err)
	}
	if len(logs) != 2 {
		t.Fatalf("expected 2 request log entries, got %d", len(logs))
	}
	for _, lg := range logs {
		if lg.ErrorCode != "waf_blocked" || lg.ErrorMessage != "Request blocked by upstream policy" {
			t.Fatalf("expected captured error detail in request_logs, got code=%q msg=%q", lg.ErrorCode, lg.ErrorMessage)
		}
	}
}

func TestVerify403ClassifiesAndFailsOverToHealthySeat(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "apiary.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	_, rawKey, err := st.CreateGatewayKey(ctx, "gk-agy-test", "agy-test", nil, 0, 0)
	if err != nil {
		t.Fatalf("create key: %v", err)
	}

	seats := []scheduler.Seat{
		{AccountID: "agy-1", Provider: provider.ProviderAgy, Status: hive.StatusReady, MaxActive: 4, Quota5hUsedPct: 1},
		{AccountID: "agy-2", Provider: provider.ProviderAgy, Status: hive.StatusReady, MaxActive: 4, Quota5hUsedPct: 2},
	}

	var gotClass ForbiddenClass
	var gotAcc string
	gw := &Gateway{
		Store:    st,
		Guard:    guard.New(guard.Config{}),
		Strategy: scheduler.StrategyLeastUsed,
		SeatsFunc: func(context.Context) ([]scheduler.Seat, error) {
			return seats, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			if seat.AccountID == "agy-1" {
				if onErr := getErrorCallback(ctx); onErr != nil {
					onErr("agy_verification_required", "Please verify your account in your browser", "")
				}
				return http.StatusForbidden, true
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg_ok","type":"message"}`))
			return http.StatusOK, false
		},
		OnUpstreamForbidden: func(ctx context.Context, accountID, model string, class ForbiddenClass) {
			gotAcc = accountID
			gotClass = class
		},
	}
	mux := http.NewServeMux()
	gw.Register(mux)

	reqBody, _ := json.Marshal(map[string]any{
		"model":    "agy/claude-sonnet-4-6",
		"messages": []map[string]any{{"role": "user", "content": "hi"}},
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 after failover from verify-403 seat, got %d body=%s", rec.Code, rec.Body.String())
	}
	if gotAcc != "agy-1" || gotClass != ForbiddenVerify {
		t.Fatalf("expected agy-1 ForbiddenVerify, got acc=%q class=%v", gotAcc, gotClass)
	}
}

func Test402DeactivatedWorkspaceClassifiesRestrictedAndAlerts(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "apiary.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	_, rawKey, err := st.CreateGatewayKey(ctx, "gk-codex-402", "codex-402", nil, 0, 0)
	if err != nil {
		t.Fatalf("create key: %v", err)
	}

	seats := []scheduler.Seat{
		{AccountID: "codex-dead", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 4, Quota5hUsedPct: 1},
		{AccountID: "codex-ok", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 4, Quota5hUsedPct: 2},
	}

	var gotClass ForbiddenClass
	var gotForbiddenAcc, gotAlertAcc, gotAlertCode string
	gw := &Gateway{
		Store:    st,
		Guard:    guard.New(guard.Config{}),
		Strategy: scheduler.StrategyLeastUsed,
		SeatsFunc: func(context.Context) ([]scheduler.Seat, error) {
			return seats, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			if seat.AccountID == "codex-dead" {
				if onErr := getErrorCallback(ctx); onErr != nil {
					onErr("deactivated_workspace", "Workspace deactivated", `{"detail":{"code":"deactivated_workspace"}}`)
				}
				return http.StatusPaymentRequired, true
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"resp_ok","status":"completed"}`))
			return http.StatusOK, false
		},
		OnUpstreamForbidden: func(ctx context.Context, accountID, model string, class ForbiddenClass) {
			gotForbiddenAcc = accountID
			gotClass = class
		},
		OnAccountAlert: func(ctx context.Context, accountID, alertCode, alertMessage string) {
			if alertCode != "" {
				gotAlertAcc = accountID
				gotAlertCode = alertCode
			}
		},
	}
	mux := http.NewServeMux()
	gw.Register(mux)

	reqBody, _ := json.Marshal(map[string]any{"model": "gpt-5.4", "input": "hello"})
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 after failover from 402 deactivated_workspace, got %d body=%s", rec.Code, rec.Body.String())
	}
	if gotForbiddenAcc != "codex-dead" || gotClass != ForbiddenRestricted {
		t.Fatalf("expected codex-dead ForbiddenRestricted, got acc=%q class=%v", gotForbiddenAcc, gotClass)
	}
	if gotAlertAcc != "codex-dead" || gotAlertCode != "deactivated_workspace" {
		t.Fatalf("expected alert on codex-dead with deactivated_workspace, got acc=%q code=%q", gotAlertAcc, gotAlertCode)
	}
	if !IsAccountDisabled(gotAlertCode, "", "") {
		t.Fatalf("expected deactivated_workspace to satisfy IsAccountDisabled")
	}
}

func Test502ProxyTransportErrorSkipsAccountPenaltyAndCapsFailover(t *testing.T) {
	if !isProxyTransportError(http.StatusBadGateway, "codex_upstream_error", "codex sidecar connect_error: dial tcp 1.2.3.4:443: i/o timeout", "") {
		t.Fatal("expected sidecar connect_error 502 to classify as proxy transport error")
	}
	if isProxyTransportError(http.StatusBadGateway, "upstream_stream_incomplete", "upstream stream ended before sending a terminal event", "") {
		t.Fatal("mid-stream incomplete must not classify as pre-send proxy transport error")
	}

	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "apiary.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	_, rawKey, err := st.CreateGatewayKey(ctx, "gk-502-cap", "502-cap", nil, 0, 0)
	if err != nil {
		t.Fatalf("create key: %v", err)
	}

	seats := make([]scheduler.Seat, 6)
	for i := range seats {
		seats[i] = scheduler.Seat{
			AccountID:      "codex-" + string(rune('a'+i)),
			Provider:       provider.ProviderCodex,
			Status:         hive.StatusReady,
			MaxActive:      4,
			Quota5hUsedPct: float64(i + 1),
		}
	}

	var tried []string
	var penalized []string
	gw := &Gateway{
		Store:    st,
		Guard:    guard.New(guard.Config{}),
		Strategy: scheduler.StrategyLeastUsed,
		SeatsFunc: func(context.Context) ([]scheduler.Seat, error) {
			return seats, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			tried = append(tried, seat.AccountID)
			if onErr := getErrorCallback(ctx); onErr != nil {
				onErr("codex_upstream_error", "codex sidecar connect_error: proxyconnect tcp: connection refused", "")
			}
			return http.StatusBadGateway, true
		},
		OnUpstreamStatus: func(ctx context.Context, accountID, model string, statusCode int) {
			penalized = append(penalized, accountID)
		},
	}
	mux := http.NewServeMux()
	gw.Register(mux)

	reqBody, _ := json.Marshal(map[string]any{"model": "gpt-5.4", "input": "hello"})
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(reqBody))
	req.Header.Set("Authorization", "Bearer "+rawKey)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway || !strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("expected HTTP 502 error body when failover cap exhausted, got status=%d body=%s", rec.Code, rec.Body.String())
	}
	if len(tried) != defaultMaxServerErrorFailovers {
		t.Fatalf("expected 502 failover capped at %d attempts, got %d (%v)", defaultMaxServerErrorFailovers, len(tried), tried)
	}
	if len(penalized) != 0 {
		t.Fatalf("expected proxy connect_error 502 not to penalize accounts, got penalized=%v", penalized)
	}
}

func TestNewlyCooledSeatRespectsCooldownProbeInterval(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "apiary.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	_, rawKey, err := st.CreateGatewayKey(ctx, "gk-probe-guard", "probe-guard", nil, 0, 0)
	if err != nil {
		t.Fatalf("create key: %v", err)
	}

	var cooled bool
	var calls int
	gw := &Gateway{
		Store:                 st,
		Guard:                 guard.New(guard.Config{}),
		Strategy:              scheduler.StrategySmart,
		QueueLimit:            -1,
		CooldownProbeInterval: 5 * time.Second,
		SeatsFunc: func(context.Context) ([]scheduler.Seat, error) {
			seat := scheduler.Seat{
				AccountID:      "codex-only",
				Provider:       provider.ProviderCodex,
				Status:         hive.StatusReady,
				MaxActive:      4,
				Quota5hUsedPct: 1,
			}
			if cooled {
				seat.FamilyCooldowns = map[string]time.Time{
					provider.ModelPool(provider.ProviderCodex, "gpt-5.4"): time.Now().Add(30 * time.Second),
				}
			}
			return []scheduler.Seat{seat}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			calls++
			if onErr := getErrorCallback(ctx); onErr != nil {
				onErr("server_error", "upstream internal failure", "")
			}
			return http.StatusInternalServerError, true
		},
		OnUpstreamStatus: func(ctx context.Context, accountID, model string, statusCode int) {
			if statusCode == http.StatusInternalServerError {
				cooled = true
			}
		},
	}
	mux := http.NewServeMux()
	gw.Register(mux)

	send := func() int {
		reqBody, _ := json.Marshal(map[string]any{"model": "gpt-5.4", "input": "hello"})
		req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(reqBody))
		req.Header.Set("Authorization", "Bearer "+rawKey)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	// 1st request fails with 500, cooling codex-only and stamping lastCooldownProbe.
	if code := send(); code != http.StatusInternalServerError && code != http.StatusServiceUnavailable {
		t.Fatalf("1st request: expected 500/503, got %d", code)
	}
	if calls != 1 || !cooled {
		t.Fatalf("after 1st request: calls=%d cooled=%v", calls, cooled)
	}
	// 2nd immediate request must NOT speculatively re-probe codex-only within CooldownProbeInterval.
	if code := send(); code != http.StatusTooManyRequests {
		t.Fatalf("2nd immediate request: expected 429 (probe throttled), got %d", code)
	}
	if calls != 1 {
		t.Fatalf("expected codex-only not to be re-probed immediately, got calls=%d", calls)
	}
}

func Test502ProxyTransportBackoffSkipsDeadProxyAndRecovers(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "apiary.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()
	_, rawKey, err := st.CreateGatewayKey(ctx, "gk-proxy-backoff", "proxy-backoff", nil, 0, 0)
	if err != nil {
		t.Fatalf("create key: %v", err)
	}

	var calls []string
	var penalized []string
	gw := &Gateway{
		Store:            st,
		Guard:            guard.New(guard.Config{}),
		Strategy:         scheduler.StrategySmart,
		QueueLimit:       -1,
		ProxyBackoffBase: 5 * time.Second,
		SeatsFunc: func(context.Context) ([]scheduler.Seat, error) {
			return []scheduler.Seat{
				// acc-dead has lower quota usage so scheduler always prefers it unless backed off.
				{AccountID: "acc-dead", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 4, Quota5hUsedPct: 0},
				{AccountID: "acc-ok", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 4, Quota5hUsedPct: 50},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			calls = append(calls, seat.AccountID)
			if seat.AccountID == "acc-dead" {
				if onErr := getErrorCallback(ctx); onErr != nil {
					onErr("codex_upstream_error", "codex sidecar connect_error: error sending request for url", "")
				}
				return http.StatusBadGateway, true
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"resp_ok","object":"response","status":"completed","output":[]}`))
			return http.StatusOK, false
		},
		OnUpstreamStatus: func(ctx context.Context, accountID, model string, statusCode int) {
			if statusCode >= 400 {
				penalized = append(penalized, accountID)
			}
		},
	}
	mux := http.NewServeMux()
	gw.Register(mux)

	send := func() int {
		reqBody, _ := json.Marshal(map[string]any{"model": "gpt-5.4", "input": "hello"})
		req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(reqBody))
		req.Header.Set("Authorization", "Bearer "+rawKey)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	// Request 1 hits acc-dead (502 connect_error) and fails over to acc-ok (200) without DB penalty.
	if code := send(); code != http.StatusOK {
		t.Fatalf("request 1 status = %d, want 200", code)
	}
	if len(calls) != 2 || calls[0] != "acc-dead" || calls[1] != "acc-ok" {
		t.Fatalf("request 1 calls = %v, want [acc-dead acc-ok]", calls)
	}
	if len(penalized) != 0 {
		t.Fatalf("proxy transport error must not penalize DB account state, got %v", penalized)
	}

	// Request 2 skips acc-dead immediately and goes straight to acc-ok.
	calls = nil
	if code := send(); code != http.StatusOK {
		t.Fatalf("request 2 status = %d, want 200", code)
	}
	if len(calls) != 1 || calls[0] != "acc-ok" {
		t.Fatalf("request 2 must skip backed-off acc-dead, got calls=%v", calls)
	}

	// Verify exponential escalation (15s -> 30s -> 60s -> 120s cap) and ClearProxyBackoff reset.
	gw2 := &Gateway{}
	now := time.Now()
	u1 := gw2.noteProxyBackoff("acc-x", now)
	if d := u1.Sub(now); d != 15*time.Second {
		t.Fatalf("step 1 = %v, want 15s", d)
	}
	// Concurrent failure inside active backoff window does not escalate.
	if uSame := gw2.noteProxyBackoff("acc-x", now.Add(time.Second)); !uSame.Equal(u1) {
		t.Fatalf("concurrent failure must not escalate: got %v want %v", uSame, u1)
	}
	u2 := gw2.noteProxyBackoff("acc-x", u1)
	if d := u2.Sub(u1); d != 30*time.Second {
		t.Fatalf("step 2 = %v, want 30s", d)
	}
	u3 := gw2.noteProxyBackoff("acc-x", u2)
	if d := u3.Sub(u2); d != 60*time.Second {
		t.Fatalf("step 3 = %v, want 60s", d)
	}
	u4 := gw2.noteProxyBackoff("acc-x", u3)
	if d := u4.Sub(u3); d != 120*time.Second {
		t.Fatalf("step 4 = %v, want 120s cap", d)
	}
	u5 := gw2.noteProxyBackoff("acc-x", u4)
	if d := u5.Sub(u4); d != 120*time.Second {
		t.Fatalf("step 5 = %v, want 120s cap", d)
	}
	gw2.ClearProxyBackoff("acc-x")
	uReset := gw2.noteProxyBackoff("acc-x", u5)
	if d := uReset.Sub(u5); d != 15*time.Second {
		t.Fatalf("after ClearProxyBackoff = %v, want 15s", d)
	}
}
