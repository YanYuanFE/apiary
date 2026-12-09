package agybridge

import (
	"database/sql"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	_ "modernc.org/sqlite"
)

func TestChunkPromptTextUTF8AndNewlines(t *testing.T) {
	// Multi-byte Chinese characters must never be split mid-rune.
	text := strings.Repeat("你好世界\n", 500)
	parts := chunkPromptText(text, 200)
	if len(parts) < 2 {
		t.Fatalf("expected multiple chunks, got %d", len(parts))
	}
	var rebuilt strings.Builder
	for i, p := range parts {
		if len(p) > 200 {
			t.Fatalf("chunk %d length %d > 200", i, len(p))
		}
		if !utf8.ValidString(p) {
			t.Fatalf("chunk %d is not valid UTF-8", i)
		}
		rebuilt.WriteString(p)
	}
	if rebuilt.String() != text {
		t.Fatalf("rebuilt text mismatch: got %d bytes, want %d bytes", rebuilt.Len(), len(text))
	}
}

func TestSeedStepsAndWriteSeededConversation(t *testing.T) {
	home := t.TempDir()
	workDir := t.TempDir()

	bigUser := strings.Repeat("line of oversized prompt content\n", 8000) // ~264KB > 180KB
	req := chatReq{
		Model: "gemini-4-carbon",
		Messages: []struct {
			Role       string `json:"role"`
			Content    any    `json:"content"`
			ToolCallID string `json:"tool_call_id"`
		}{
			{Role: "system", Content: "You are a concise assistant."},
			{Role: "user", Content: "first question"},
			{Role: "assistant", Content: "first answer"},
			{Role: "user", Content: bigUser},
		},
	}

	steps, finalPrompt, ok := buildSeedSteps(req, maxPasteBytes)
	if !ok {
		t.Fatal("expected buildSeedSteps to succeed")
	}
	if len(finalPrompt) > maxPasteBytes {
		t.Fatalf("finalPrompt %d bytes exceeds maxPasteBytes %d", len(finalPrompt), maxPasteBytes)
	}
	if len(steps) < 3 {
		t.Fatalf("expected at least 3 seeded steps (user + model + user chunk 1), got %d", len(steps))
	}
	if !strings.Contains(steps[0].Text, "You are a concise assistant.") {
		t.Fatalf("expected system instructions prepended to step 0, got %q", steps[0].Text)
	}
	if steps[1].Role != "model" || steps[1].Text != "first answer" {
		t.Fatalf("expected step 1 to be model reply, got %+v", steps[1])
	}
	if !strings.HasSuffix(steps[len(steps)-1].Text, agySeedGoesOn) {
		t.Fatalf("expected penultimate oversized user chunk to end with continuation marker")
	}

	convID, err := WriteSeededConversation(home, workDir, steps)
	if err != nil {
		t.Fatalf("WriteSeededConversation failed: %v", err)
	}
	dbPath := ConversationDBPath(home, convID)
	if _, err := os.Stat(dbPath); err != nil {
		t.Fatalf("seeded db missing: %v", err)
	}
	brainDir := filepath.Join(home, ".gemini", "antigravity-cli", "brain", convID)
	if _, err := os.Stat(brainDir); err != nil {
		t.Fatalf("seeded brain dir missing: %v", err)
	}

	lastIdx, known := LastStepIndex(dbPath)
	if !known || lastIdx != int64(len(steps)-1) {
		t.Fatalf("LastStepIndex = (%d, %v), want (%d, true)", lastIdx, known, len(steps)-1)
	}

	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var userVersion int
	if err := db.QueryRow("PRAGMA user_version").Scan(&userVersion); err != nil {
		t.Fatal(err)
	}
	if userVersion != 1 {
		t.Fatalf("PRAGMA user_version = %d, want 1", userVersion)
	}
}

func TestDetectAgyScreenNoticeMagpieParity(t *testing.T) {
	cases := []struct {
		name       string
		screen     string
		wantStatus int
		wantCode   string
		wantRetry  int
	}{
		{
			name:       "high traffic busy notice",
			screen:     "⚠ Our servers are experiencing high traffic right now. Please try again.\nError ID: abc-123",
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "agy_overloaded",
		},
		{
			name:       "authentication expired notice",
			screen:     "⚠ Authentication expired. Please log back in.",
			wantStatus: http.StatusUnauthorized,
			wantCode:   "agy_auth_failed",
		},
		{
			name:       "status notice 429 with reset after",
			screen:     "⚠ RESOURCE_EXHAUSTED (code 429): Your quota will reset after 2h7m3.5s\nOutput retries exhausted after 4 attempts",
			wantStatus: http.StatusTooManyRequests,
			wantCode:   "agy_quota_reached",
			wantRetry:  2*3600 + 7*60 + 4,
		},
		{
			name:       "status notice 404",
			screen:     "⚠ NOT_FOUND (code 404): Requested entity was not found.",
			wantStatus: http.StatusNotFound,
			wantCode:   "agy_upstream_error",
		},
		{
			name:       "status notice 400",
			screen:     "⚠ INVALID_ARGUMENT (code 400): Request contains an invalid argument.",
			wantStatus: http.StatusBadRequest,
			wantCode:   "agy_upstream_error",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			se := detectAgyScreenNotice(tc.screen)
			if se == nil {
				t.Fatalf("expected screen error, got nil")
			}
			if se.Status != tc.wantStatus {
				t.Fatalf("status = %d, want %d (msg=%q)", se.Status, tc.wantStatus, se.Message)
			}
			if se.ErrCode != tc.wantCode {
				t.Fatalf("code = %q, want %q", se.ErrCode, tc.wantCode)
			}
			if tc.wantRetry > 0 && se.RetryAfterSeconds != tc.wantRetry {
				t.Fatalf("retryAfter = %d, want %d", se.RetryAfterSeconds, tc.wantRetry)
			}
		})
	}
}

func TestDetectAgyPromptKindAndStripANSI(t *testing.T) {
	trustScreen := "Do you trust the contents of this project?\n> Yes, I trust this folder\n  No, exit"
	if got := detectAgyPromptKind(trustScreen); got != "trust" {
		t.Fatalf("trust prompt kind = %q, want trust", got)
	}

	approvalScreen := "● Run shell command\n> 1. Yes, allow once\n  2. No, deny this tool"
	if got := detectAgyPromptKind(approvalScreen); got != "approval" {
		t.Fatalf("approval prompt kind = %q, want approval", got)
	}

	readyWithANSI := "\x1b[38;5;244m?\x1b[0m \x1b[2mfor shortcuts\x1b[0m"
	if !strings.Contains(stripAgyANSI(readyWithANSI), readyMarker) {
		t.Fatalf("expected stripAgyANSI to uncover readyMarker, got %q", stripAgyANSI(readyWithANSI))
	}
	if got := detectAgyPromptKind(trustScreen + "\n" + readyWithANSI); got != "" {
		t.Fatalf("expected empty prompt kind once readyMarker is shown, got %q", got)
	}
}
