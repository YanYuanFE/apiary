package store

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestUsageRollupAndSummaryAndRequestLogs(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "usage.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// Seed rollups: two successful turns and one error turn.
	if err := st.RecordUsageRollupWithTiming(ctx, "acct-1", "key-1", "openai", "gpt-5.4", 1000, 200, 100, 900, 300, 200, false); err != nil {
		t.Fatalf("RecordUsageRollupWithTiming 1: %v", err)
	}
	if err := st.RecordUsageRollupWithTiming(ctx, "acct-1", "key-1", "openai", "gpt-5.4", 500, 100, 0, 500, 100, 200, false); err != nil {
		t.Fatalf("RecordUsageRollupWithTiming 2: %v", err)
	}
	if err := st.RecordUsageRollupWithTiming(ctx, "acct-2", "key-2", "anthropic", "claude-sonnet-4-6", 200, 0, 0, 0, 50, 429, true); err != nil {
		t.Fatalf("RecordUsageRollupWithTiming 3: %v", err)
	}
	if err := st.RecordUsageRollupWithTiming(ctx, "acct-2", "key-2", "anthropic", "claude-sonnet-4-6", 0, 0, 0, 0, 40, 200, true); err != nil {
		t.Fatalf("RecordUsageRollupWithTiming 4 (SSE error): %v", err)
	}

	summary, err := st.QueryUsageSummary(ctx, UsageQueryFilter{Period: "24h"})
	if err != nil {
		t.Fatalf("QueryUsageSummary: %v", err)
	}
	if summary.Totals.Requests != 4 {
		t.Fatalf("expected 4 requests, got %d", summary.Totals.Requests)
	}
	if summary.Totals.ErrorRequests != 2 {
		t.Fatalf("expected 2 error requests, got %d", summary.Totals.ErrorRequests)
	}
	if summary.Totals.Error429 != 1 || summary.Totals.ErrorOther != 1 {
		t.Fatalf("unexpected error breakdown: 429=%d other=%d", summary.Totals.Error429, summary.Totals.ErrorOther)
	}
	if summary.Totals.SuccessRate != 50 {
		t.Fatalf("expected success_rate 50, got %v", summary.Totals.SuccessRate)
	}
	if summary.Totals.InputTokens != 1700 || summary.Totals.OutputTokens != 300 || summary.Totals.CacheReadTokens != 1400 || summary.Totals.CacheCreationTokens != 100 {
		t.Fatalf("unexpected token totals: %+v", summary.Totals)
	}
	if len(summary.ByProvider) != 2 || len(summary.ByModel) != 2 || len(summary.ByAccount) != 2 || len(summary.ByGatewayKey) != 2 {
		t.Fatalf("unexpected group counts: prov=%d model=%d acct=%d key=%d", len(summary.ByProvider), len(summary.ByModel), len(summary.ByAccount), len(summary.ByGatewayKey))
	}

	// Filtered summary by provider.
	openaiSummary, err := st.QueryUsageSummary(ctx, UsageQueryFilter{Period: "24h", Provider: "openai"})
	if err != nil {
		t.Fatalf("QueryUsageSummary openai: %v", err)
	}
	if openaiSummary.Totals.Requests != 2 || openaiSummary.Totals.ErrorRequests != 0 {
		t.Fatalf("unexpected openai totals: %+v", openaiSummary.Totals)
	}
	if openaiSummary.Totals.AvgTTFTMs != 200 {
		t.Fatalf("expected weighted avg TTFT 200ms, got %v", openaiSummary.Totals.AvgTTFTMs)
	}

	// Request logs + only_errors filter.
	if err := st.RecordRequestLog(ctx, RequestLogRecord{
		RequestID:       "req-ok",
		AccountID:       "acct-1",
		GatewayKeyID:    "key-1",
		Provider:        "openai",
		Model:           "gpt-5.4",
		StatusCode:      200,
		InputTokens:     1000,
		OutputTokens:    200,
		CacheReadTokens: 900,
		LatencyMs:       1200,
		TTFTMs:          300,
	}); err != nil {
		t.Fatalf("RecordRequestLog ok: %v", err)
	}
	if err := st.RecordRequestLog(ctx, RequestLogRecord{
		RequestID:    "req-err",
		AccountID:    "acct-2",
		GatewayKeyID: "key-2",
		Provider:     "openai",
		Model:        "gpt-5.4",
		StatusCode:   200,
		LatencyMs:    400,
		TTFTMs:       120,
		ErrorCode:    "server_is_overloaded",
		ErrorMessage: "Our servers are currently overloaded.",
	}); err != nil {
		t.Fatalf("RecordRequestLog err: %v", err)
	}

	allLogs, total, err := st.QueryRequestLogs(ctx, RequestLogsFilter{Limit: 10})
	if err != nil {
		t.Fatalf("QueryRequestLogs all: %v", err)
	}
	if total != 2 || len(allLogs) != 2 {
		t.Fatalf("expected 2 logs, got total=%d len=%d", total, len(allLogs))
	}

	errLogs, errTotal, err := st.QueryRequestLogs(ctx, RequestLogsFilter{OnlyErrors: true, Limit: 10})
	if err != nil {
		t.Fatalf("QueryRequestLogs only_errors: %v", err)
	}
	if errTotal != 1 || len(errLogs) != 1 || errLogs[0].RequestID != "req-err" || errLogs[0].ErrorCode != "server_is_overloaded" {
		t.Fatalf("unexpected error logs: total=%d logs=%+v", errTotal, errLogs)
	}
}

func TestUsageTTFTExactAverageWithZeroSamplesAndBucketPadding(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "usage_ttft.db")
	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// 10 requests with 0 TTFT (pre-header failure) followed by 500ms and 100ms.
	for i := 0; i < 10; i++ {
		if err := st.RecordUsageRollupWithTiming(ctx, "acct-1", "key-1", "codex", "gpt-5.4", 0, 0, 0, 0, 0, 502, true); err != nil {
			t.Fatalf("zero ttft %d: %v", i, err)
		}
	}
	if err := st.RecordUsageRollupWithTiming(ctx, "acct-1", "key-1", "codex", "gpt-5.4", 100, 50, 0, 0, 500, 200, false); err != nil {
		t.Fatalf("ttft 500: %v", err)
	}
	if err := st.RecordUsageRollupWithTiming(ctx, "acct-1", "key-1", "codex", "gpt-5.4", 100, 50, 0, 0, 100, 200, false); err != nil {
		t.Fatalf("ttft 100: %v", err)
	}

	summary, err := st.QueryUsageSummary(ctx, UsageQueryFilter{Period: "24h"})
	if err != nil {
		t.Fatalf("QueryUsageSummary: %v", err)
	}
	if summary.Totals.AvgTTFTMs != 300 {
		t.Fatalf("expected exact AvgTTFTMs 300.0 (ignoring zero-TTFT rows), got %v", summary.Totals.AvgTTFTMs)
	}
	if len(summary.Series) != 24 {
		t.Fatalf("expected 24 padded hourly buckets for 24h period, got %d", len(summary.Series))
	}

	// Verify UTF-8 safe truncation on long Chinese error messages.
	longCN := strings.Repeat("上游服务器过载请稍后重试", 60)
	if err := st.RecordRequestLog(ctx, RequestLogRecord{
		RequestID:    "req-cn",
		Provider:     "codex",
		Model:        "gpt-5.4",
		StatusCode:   503,
		ErrorCode:    "overloaded",
		ErrorMessage: longCN,
	}); err != nil {
		t.Fatalf("RecordRequestLog cn: %v", err)
	}
	logs, _, err := st.QueryRequestLogs(ctx, RequestLogsFilter{Limit: 5})
	if err != nil {
		t.Fatalf("QueryRequestLogs cn: %v", err)
	}
	if len(logs) != 1 || !utf8.ValidString(logs[0].ErrorMessage) || len([]rune(logs[0].ErrorMessage)) != 512 {
		t.Fatalf("expected valid UTF-8 truncated to 512 runes, got valid=%v runes=%d", utf8.ValidString(logs[0].ErrorMessage), len([]rune(logs[0].ErrorMessage)))
	}
}
