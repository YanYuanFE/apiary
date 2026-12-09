package claudebridge

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseClaudeCLIUsageOutput(t *testing.T) {
	now := time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)
	sample := "" +
		"Current session: 24.5% used · resets Oct 1 at 3:30pm (UTC)\n" +
		"Current week (all models): 12% used · resets Oct 5 at 2pm (UTC)\n" +
		"Current week (Sonnet only): 18% used · resets Oct 5 at 2pm (UTC)\n" +
		"Last 7d · 403 requests · 388 sessions\n"

	rep, code, err := ParseClaudeCLIUsageOutput(sample, now)
	if err != nil || code != http.StatusOK {
		t.Fatalf("ParseClaudeCLIUsageOutput failed: code=%d err=%v", code, err)
	}
	if rep.UsageScope != "full" {
		t.Fatalf("UsageScope = %q, want full", rep.UsageScope)
	}
	if rep.Quota5hUsedPct != 24.5 || rep.Quota7dUsedPct != 12 {
		t.Fatalf("unexpected quotas: 5h=%v 7d=%v", rep.Quota5hUsedPct, rep.Quota7dUsedPct)
	}
	if rep.Reset5hAt != "2026-10-01T15:30:00Z" || rep.Reset7dAt != "2026-10-05T14:00:00Z" {
		t.Fatalf("unexpected resets: 5h=%q 7d=%q", rep.Reset5hAt, rep.Reset7dAt)
	}
	if len(rep.Windows) != 3 || rep.Windows[2].Key != "seven_day_sonnet" {
		t.Fatalf("unexpected windows: %+v", rep.Windows)
	}

	// Real 401/403 denial after stripping activity counts must return 401/403.
	_, deniedCode, deniedErr := ParseClaudeCLIUsageOutput("Last 7d · 403 requests · 388 sessions · HTTP 401 Unauthorized", now)
	if deniedErr == nil || deniedCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 denial, got code=%d err=%v", deniedCode, deniedErr)
	}
}

func TestUsageReportKeepsWindowsBesideLimitAndCurrencyLines(t *testing.T) {
	for _, raw := range []string{
		"Current session: 100% used\nYou hit your limit",
		"Current session: 45% used\nExtra usage: 401.25 / 500 USD spent",
	} {
		report, code, err := ParseClaudeCLIUsageOutput(raw, time.Now())
		if err != nil || code != http.StatusOK || report == nil || len(report.Windows) == 0 {
			t.Fatalf("failed to parse usage report with valid windows: code=%d err=%v", code, err)
		}
	}
}

func TestWorkerUsageEndpointSetupTokenVsOAuth(t *testing.T) {
	cfgDir := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", cfgDir)

	// 1. Setup-token volume returns inference_only immediately without invoking claude CLI.
	if err := os.WriteFile(filepath.Join(cfgDir, ".setup_token"), []byte("sk-ant-oat01-setupTokenForWorkerUsageTest12345\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	wh := NewWorkerHandler(WorkerConfig{DefaultMode: ModePrintFallback})
	defer wh.Close()
	mux := http.NewServeMux()
	wh.Register(mux)

	rec1 := httptest.NewRecorder()
	mux.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/_internal/usage", nil))
	if rec1.Code != http.StatusOK {
		t.Fatalf("setup-token /_internal/usage status = %d, body=%s", rec1.Code, rec1.Body.String())
	}
	var rep1 UsageReport
	if err := json.Unmarshal(rec1.Body.Bytes(), &rep1); err != nil {
		t.Fatal(err)
	}
	if rep1.UsageScope != "inference_only" {
		t.Fatalf("expected inference_only, got %+v", rep1)
	}

	// 2. Full OAuth volume (.credentials.json present) runs `claude -p /usage`.
	_ = os.Remove(filepath.Join(cfgDir, ".setup_token"))
	if err := os.WriteFile(filepath.Join(cfgDir, ".credentials.json"), []byte(`{"claudeAiOauth":{"accessToken":"sk-ant-oat01-full"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	binDir := t.TempDir()
	fakeClaude := filepath.Join(binDir, "claude")
	script := "#!/bin/sh\nprintf 'Current session: 37%% used · resets Oct 2 at 4:00pm (UTC)\\nCurrent week (all models): 55%% used · resets Oct 6 at 1:00pm (UTC)\\n'\n"
	if err := os.WriteFile(fakeClaude, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	wh2 := NewWorkerHandler(WorkerConfig{ClaudeBin: fakeClaude, DefaultMode: ModePrintFallback})
	defer wh2.Close()
	mux2 := http.NewServeMux()
	wh2.Register(mux2)

	rec2 := httptest.NewRecorder()
	mux2.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/_internal/usage", nil))
	if rec2.Code != http.StatusOK {
		t.Fatalf("oauth /_internal/usage status = %d, body=%s", rec2.Code, rec2.Body.String())
	}
	var rep2 UsageReport
	if err := json.Unmarshal(rec2.Body.Bytes(), &rep2); err != nil {
		t.Fatal(err)
	}
	if rep2.UsageScope != "full" || rep2.Quota5hUsedPct != 37 || rep2.Quota7dUsedPct != 55 {
		t.Fatalf("unexpected oauth usage report: %+v", rep2)
	}
}

func TestParseClaudeCLIUsageJSONWithExtraUsageAndFable(t *testing.T) {
	raw := `[{"type":"result","usage_report":{
		"five_hour":{"utilization":22.5,"resets_at":"2026-12-10T05:00:00Z"},
		"seven_day":{"utilization":64.0,"resets_at":"2026-12-15T00:00:00Z"},
		"seven_day_overage_included":{"utilization":15.0,"resets_at":"2026-12-15T00:00:00Z"},
		"extra_usage":{"is_enabled":true,"used_credits":1250,"monthly_limit":5000}
	}}]`
	rep, code, err := ParseClaudeCLIUsageOutput(raw, time.Now().UTC())
	if err != nil || code != http.StatusOK {
		t.Fatalf("ParseClaudeCLIUsageOutput JSON failed: code=%d err=%v", code, err)
	}
	if rep.Quota5hUsedPct != 22.5 || rep.Quota7dUsedPct != 64.0 {
		t.Fatalf("unexpected 5h/7d: %+v", rep)
	}
	if !rep.HasCredits || rep.CreditsBalance != "37.50" {
		t.Fatalf("expected HasCredits=true CreditsBalance=37.50, got %+v", rep)
	}
	foundFable := false
	for _, w := range rep.Windows {
		if w.Key == "seven_day_fable" && w.Model == "fable" && w.Utilization == 15 {
			foundFable = true
		}
	}
	if !foundFable {
		t.Fatalf("expected seven_day_fable window, got %+v", rep.Windows)
	}

	noLim, code, err := ParseClaudeCLIUsageOutput(`{"type":"result","usage_report":{"no_limits":true}}`, time.Now().UTC())
	if err != nil || code != http.StatusOK || noLim.UsageScope != "no_limits" {
		t.Fatalf("expected no_limits, got rep=%+v code=%d err=%v", noLim, code, err)
	}

	// Real Claude Code 2.1.x nested schema: usage_report.rate_limits.{limits[], extra_usage}
	nestedRaw := `[{"type":"result","usage_report":{"rate_limits":{
		"limits":[
			{"kind":"session","percent":31.5,"resets_at":"2026-12-10T05:00:00Z"},
			{"kind":"weekly_all","percent":72.0,"resets_at":"2026-12-15T00:00:00Z"},
			{"kind":"weekly_scoped","percent":18.0,"resets_at":"2026-12-15T00:00:00Z","scope":{"model":{"display_name":"Fable"}}}
		],
		"extra_usage":{"is_enabled":true,"used_credits":12.5,"monthly_limit":50.0,"currency":"USD"}
	}}}]`
	nRep, code, err := ParseClaudeCLIUsageOutput(nestedRaw, time.Now().UTC())
	if err != nil || code != http.StatusOK {
		t.Fatalf("nested usage_report failed: code=%d err=%v", code, err)
	}
	if nRep.Quota5hUsedPct != 31.5 || nRep.Quota7dUsedPct != 72.0 || !nRep.HasCredits || nRep.CreditsBalance != "37.50" {
		t.Fatalf("unexpected nested usage_report: %+v", nRep)
	}
	nestedNoLim, code, err := ParseClaudeCLIUsageOutput(`[{"type":"result","usage_report":{"rate_limits":{"limits":[]}}}]`, time.Now().UTC())
	if err != nil || code != http.StatusOK || nestedNoLim.UsageScope != "no_limits" {
		t.Fatalf("expected nested empty limits[] -> no_limits, got rep=%+v code=%d err=%v", nestedNoLim, code, err)
	}
}
