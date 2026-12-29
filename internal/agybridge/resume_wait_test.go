package agybridge

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWaitAgyConversationResumedDelayedNotFound(t *testing.T) {
	home := t.TempDir()
	work := filepath.Join(t.TempDir(), "ws-delayed-miss")
	logPathDir := logDir(home)
	if err := os.MkdirAll(logPathDir, 0755); err != nil {
		t.Fatal(err)
	}
	logs := snapshotAgyLogs(home)
	convID := "11111111-2222-3333-4444-555555555555"
	logFile := filepath.Join(logPathDir, "agy-delayed.log")

	// Simulate CLI ready first, then flushing "Conversation <id> not found" 150ms later.
	if err := os.WriteFile(logFile, []byte("I1229 01:00:00.000 1 a.go:1] workspaceDirs=["+work+"]\n"), 0644); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(150 * time.Millisecond)
		f, err := os.OpenFile(logFile, os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			return
		}
		defer f.Close()
		_, _ = f.WriteString("W1229 01:00:00.150 1 a.go:1] Conversation " + convID + " not found, ignoring --conversation flag\n")
	}()

	known, resumed := waitAgyConversationResumed(context.Background(), home, work, convID, logs, nil, 1500*time.Millisecond)
	if !known || resumed {
		t.Fatalf("waitAgyConversationResumed() = (known=%v, resumed=%v), want (true, false)", known, resumed)
	}
}

func TestWaitAgyConversationResumedDelayedSuccessExitsEarly(t *testing.T) {
	home := t.TempDir()
	work := filepath.Join(t.TempDir(), "ws-delayed-ok")
	logPathDir := logDir(home)
	if err := os.MkdirAll(logPathDir, 0755); err != nil {
		t.Fatal(err)
	}
	logs := snapshotAgyLogs(home)
	convID := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	logFile := filepath.Join(logPathDir, "agy-ok.log")

	if err := os.WriteFile(logFile, []byte("I1229 01:00:00.000 1 a.go:1] workspaceDirs=["+work+"]\n"), 0644); err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		f, err := os.OpenFile(logFile, os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			return
		}
		defer f.Close()
		_, _ = f.WriteString("I1229 01:00:00.100 1 a.go:1] Resuming conversation " + convID + "\n")
	}()

	start := time.Now()
	known, resumed := waitAgyConversationResumed(context.Background(), home, work, convID, logs, nil, 2*time.Second)
	elapsed := time.Since(start)
	if !known || !resumed {
		t.Fatalf("waitAgyConversationResumed() = (known=%v, resumed=%v), want (true, true)", known, resumed)
	}
	if elapsed > 1*time.Second {
		t.Fatalf("waitAgyConversationResumed took %v, expected early return on log match", elapsed)
	}
}
