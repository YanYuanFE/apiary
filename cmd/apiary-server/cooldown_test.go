package main

import (
	"net/http"
	"testing"
	"time"
)

func TestAccountCooldownTrackerMagpieBackoff(t *testing.T) {
	tr := newAccountCooldownTracker()
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

	// 1. Overload / 429 stays fixed at 30s and never climbs a ladder.
	for i := 0; i < 4; i++ {
		dur, ok := tr.RecordFailure("acc-1", "sonnet", http.StatusTooManyRequests, now)
		if !ok || dur != 30*time.Second {
			t.Fatalf("attempt %d: expected fixed 30s overload cooldown, got dur=%v ok=%v", i, dur, ok)
		}
		now = now.Add(35 * time.Second)
	}

	// 2. 502 climbs 30s -> 60s -> 120s -> 240s -> 300s, but does NOT climb while still resting.
	dur, ok := tr.RecordFailure("acc-2", "opus", http.StatusBadGateway, now)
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

	// 4. 402 Payment Required (e.g. Grok exhausted balance) rests for 30m.
	dur, ok = tr.RecordFailure("acc-grok", "default", http.StatusPaymentRequired, cur)
	if !ok || dur != 30*time.Minute {
		t.Fatalf("402 payment required: got dur=%v ok=%v, want 30m", dur, ok)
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

	// 6. 529 overloaded honors carried retry-after up to 10m cap (Magpie #9332).
	dur, ok = tr.RecordFailureWithWait("acc-codex-529", "default", 529, 371*time.Second, cur)
	if !ok || dur != 371*time.Second {
		t.Fatalf("529 with 371s retry-after: got dur=%v ok=%v, want 371s", dur, ok)
	}
	dur, ok = tr.RecordFailureWithWait("acc-codex-529-cap", "default", 529, 2*time.Hour, cur)
	if !ok || dur != 10*time.Minute {
		t.Fatalf("529 with 2h retry-after must cap at 10m: got dur=%v ok=%v", dur, ok)
	}
}
