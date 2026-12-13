package agybridge

import (
	"net/http"
	"testing"
)

func TestAgyQuotaVsTransientLimit(t *testing.T) {
	for _, tc := range []struct{ notice, code string }{
		{"Individual quota reached. Resets in 2h.", "agy_quota_reached"},
		{"RESOURCE_EXHAUSTED (code 429): AI credits balance is too low", "agy_credits_low"},
		{"RESOURCE_EXHAUSTED (code 429): Too many requests", "agy_rate_limited"},
		{"HTTP 429: rate limit, retry after 10s", "agy_rate_limited"},
		{"Quota exceeded for requests per minute", "agy_rate_limited"},
		{"MODEL_CAPACITY_EXHAUSTED", "agy_rate_limited"},
	} {
		got := detectAgyScreenNotice("⚠ " + tc.notice)
		if got == nil || got.Status != 429 || got.ErrCode != tc.code {
			t.Errorf("%q: got %+v, want 429 %s", tc.notice, got, tc.code)
		}
	}
}

func TestDetectAgyScreenNotice(t *testing.T) {
	// 1. Third-party quota reached with wrapped lines & Resets in duration.
	screen := "\x1b[33m⚠ agent executor error: generating and executing: transport error (ResourceExhausted, HTTP 429):\n" +
		"Third-party quota reached. Please switch to Gemini models or upgrade your subscription to increase your limits.\n" +
		"Resets in 152h20m17s.\x1b[0m\n" +
		"Error ID: 39886947-abc-1\n" +
		"────────────────────\n" +
		"How's the CLI experience so far? Help us improve:\n" +
		"[1] Good [2] Fine [3] Bad [0] Skip\n"

	se := detectAgyScreenNotice(screen)
	if se == nil {
		t.Fatal("expected quota screen notice to be detected")
	}
	if se.Status != http.StatusTooManyRequests || se.ErrCode != "agy_quota_reached" {
		t.Fatalf("expected 429 agy_quota_reached, got %d %s", se.Status, se.ErrCode)
	}
	wantSec := 152*3600 + 20*60 + 17
	if se.RetryAfterSeconds != wantSec {
		t.Fatalf("RetryAfterSeconds: got %d, want %d", se.RetryAfterSeconds, wantSec)
	}

	// 2. Content safety filter -> 400 content_filter.
	safety := "⚠ A response attempt was blocked by content safety filters.\nOutput retries exhausted after 4 attempts.\n"
	se2 := detectAgyScreenNotice(safety)
	if se2 == nil || se2.Status != http.StatusBadRequest || se2.ErrCode != "content_filter" {
		t.Fatalf("expected 400 content_filter, got %#v", se2)
	}

	// 3. Normal screen without warning returns nil.
	if se3 := detectAgyScreenNotice("Antigravity CLI 1.5.25\nType your message..."); se3 != nil {
		t.Fatalf("expected nil on normal screen, got %#v", se3)
	}
}
