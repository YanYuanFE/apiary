package claudelock

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestTakeAndStaleRecovery(t *testing.T) {
	lockPath := filepath.Join(t.TempDir(), "claude.json.lock")

	// Pre-create a stale lock older than stale duration.
	if err := os.Mkdir(lockPath, 0o755); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Minute)
	if err := os.Chtimes(lockPath, old, old); err != nil {
		t.Fatal(err)
	}

	release, err := Take(context.Background(), lockPath, 30*time.Second)
	if err != nil {
		t.Fatalf("expected stale lock takeover to succeed: %v", err)
	}
	defer release()

	// Concurrent acquire with short ctx must block until canceled.
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()
	if _, err := Take(ctx, lockPath, 30*time.Second); err == nil {
		t.Fatal("expected second concurrent acquire to fail")
	}
}
