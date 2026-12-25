package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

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
