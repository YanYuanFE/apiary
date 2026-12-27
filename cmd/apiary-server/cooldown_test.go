package main

import (
	"net/http"
	"testing"
	"time"
)

func TestAccountCooldownTrackerMagpieBackoff(t *testing.T) {
	tr := newAccountCooldownTracker()
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

	// 1. 429 follows Magpie rateRest: 1m -> 2m -> 4m -> 8m -> 16m -> 30m cap,
	//    never advancing while already resting, and resetting after 30m idle.
	dur, ok := tr.RecordFailure("acc-1", "grok", http.StatusTooManyRequests, now)
	if !ok || dur != time.Minute {
		t.Fatalf("first 429: expected 1m, got dur=%v ok=%v", dur, ok)
	}
	// Failing again inside active 1m rest does not advance the ladder or shorten the rest.
	dur, ok = tr.RecordFailure("acc-1", "grok", http.StatusTooManyRequests, now.Add(20*time.Second))
	if !ok || dur != time.Minute {
		t.Fatalf("in-cooldown 429 should keep 1m rung: got dur=%v ok=%v", dur, ok)
	}
	wantRate := []time.Duration{2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 16 * time.Minute, 30 * time.Minute, 30 * time.Minute}
	curRate := now.Add(20*time.Second + time.Minute + time.Second)
	for i, w := range wantRate {
		dur, ok = tr.RecordFailure("acc-1", "grok", http.StatusTooManyRequests, curRate)
		if !ok || dur != w {
			t.Fatalf("429 step %d: got %v, want %v", i, dur, w)
		}
		curRate = curRate.Add(dur + time.Second)
	}
	// After 30m idle past the last rest expiry, 429 starts back at 1m.
	dur, ok = tr.RecordFailure("acc-1", "grok", http.StatusTooManyRequests, curRate.Add(31*time.Minute))
	if !ok || dur != time.Minute {
		t.Fatalf("post-forget 429: got %v, want 1m", dur)
	}
	// Explicit Retry-After is honored up to the 30m cap.
	dur, ok = tr.RecordFailureWithWait("acc-1-wait", "grok", http.StatusTooManyRequests, 45*time.Minute, curRate)
	if !ok || dur != 30*time.Minute {
		t.Fatalf("429 retry-after cap: got %v, want 30m", dur)
	}

	// 1b. 503 stays fixed at 30s (or Retry-After capped at 10m) and never climbs a ladder.
	cur503 := now
	for i := 0; i < 4; i++ {
		dur, ok = tr.RecordFailure("acc-503", "sonnet", http.StatusServiceUnavailable, cur503)
		if !ok || dur != 30*time.Second {
			t.Fatalf("503 attempt %d: expected fixed 30s, got dur=%v ok=%v", i, dur, ok)
		}
		cur503 = cur503.Add(35 * time.Second)
	}

	// 2. 502 climbs 30s -> 60s -> 120s -> 240s -> 300s, but does NOT climb while still resting.
	dur, ok = tr.RecordFailure("acc-2", "opus", http.StatusBadGateway, now)
	if !ok || dur != 30*time.Second {
		t.Fatalf("first 502: got %v, want 30s", dur)
	}
	// Failing again 10s later (inside active 30s rest, e.g. from probe/retry) keeps 30s.
	dur, ok = tr.RecordFailure("acc-2", "opus", http.StatusBadGateway, now.Add(10*time.Second))
	if !ok || dur != 30*time.Second {
		t.Fatalf("in-cooldown 502 should not climb ladder: got %v, want 30s", dur)
	}
	// Failing after rest expires climbs to 60s -> 120s -> 240s -> 300s -> 300s.
	want := []time.Duration{60 * time.Second, 120 * time.Second, 240 * time.Second, 300 * time.Second, 300 * time.Second}
	cur := now.Add(45 * time.Second)
	for i, w := range want {
		dur, ok = tr.RecordFailure("acc-2", "opus", http.StatusBadGateway, cur)
		if !ok || dur != w {
			t.Fatalf("step %d: got %v, want %v", i, dur, w)
		}
		cur = cur.Add(dur + time.Second)
	}

	// 3. Success resets ladder back to 30s.
	tr.RecordSuccess("acc-2", "opus")
	dur, ok = tr.RecordFailure("acc-2", "opus", http.StatusBadGateway, cur)
	if !ok || dur != 30*time.Second {
		t.Fatalf("post-success 502: got %v, want 30s", dur)
	}

	// 4. 402 Payment Required (e.g. Grok exhausted balance) rests for 30m by default,
	//    and honors Codex's 5h chatgptCreditRest hint when supplied.
	dur, ok = tr.RecordFailure("acc-grok", "default", http.StatusPaymentRequired, cur)
	if !ok || dur != 30*time.Minute {
		t.Fatalf("402 payment required: got dur=%v ok=%v, want 30m", dur, ok)
	}
	dur, ok = tr.RecordFailureWithWait("acc-codex", "codex", http.StatusPaymentRequired, codexCreditExhaustedCooldown, cur)
	if !ok || dur != 5*time.Hour {
		t.Fatalf("codex 402 payment required: got dur=%v ok=%v, want 5h", dur, ok)
	}

	// 5. Plain 403 uses exponential backoff (never permanent ban) and UndoFailure reverts it cleanly.
	dur, ok = tr.RecordFailure("acc-grok-403", "default", http.StatusForbidden, cur)
	if !ok || dur != 30*time.Second {
		t.Fatalf("first plain 403: got dur=%v ok=%v, want 30s", dur, ok)
	}
	tr.UndoFailure("acc-grok-403", "default")
	dur, ok = tr.RecordFailure("acc-grok-403", "default", http.StatusForbidden, cur.Add(1*time.Second))
	if !ok || dur != 30*time.Second {
		t.Fatalf("post-undo plain 403 should restart at 30s, got dur=%v ok=%v", dur, ok)
	}

	// Overload belongs to one model. Do not also rest the whole quota pool.
	if _, ok := tr.RecordFailureWithWait("acc-codex-529", "gpt", 529, 371*time.Second, cur); ok {
		t.Fatal("529 caused duplicate pool rest")
	}
}
