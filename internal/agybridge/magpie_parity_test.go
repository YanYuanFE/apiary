package agybridge

import (
	"context"
	"database/sql"
	"encoding/base64"
	"fmt"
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

func TestMediaExtractionWritePasteAndAttached(t *testing.T) {
	pngData := base64.StdEncoding.EncodeToString([]byte{0x89, 'P', 'N', 'G', 1, 2, 3})
	mp4Data := base64.StdEncoding.EncodeToString([]byte("fake-mp4-bytes"))
	jpgData := base64.StdEncoding.EncodeToString([]byte{0xff, 0xd8, 0xff, 0xe0})

	var media []agyMedia
	content := []any{
		map[string]any{"type": "text", "text": "Describe these:"},
		map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64," + pngData}},
		map[string]any{"type": "video_url", "video_url": map[string]any{"url": "data:video/mp4;base64," + mp4Data}},
		map[string]any{"type": "file", "file": map[string]any{"filename": "photo.jpg", "file_data": jpgData}},
	}
	text, err := extractMsgParts(content, &media)
	if err != nil {
		t.Fatalf("extractMsgParts failed: %v", err)
	}
	wantText := "Describe these:\n[Image 1]\n[Video 1]\n[Image 2]"
	if text != wantText {
		t.Fatalf("text = %q, want %q", text, wantText)
	}
	if len(media) != 3 {
		t.Fatalf("expected 3 media items, got %d", len(media))
	}

	dir := filepath.Join(t.TempDir(), "att")
	files, err := writeAgyMedia(dir, media)
	if err != nil {
		t.Fatalf("writeAgyMedia failed: %v", err)
	}
	if filepath.Base(files[0]) != "image-1.png" || filepath.Base(files[1]) != "video-1.mp4" || filepath.Base(files[2]) != "image-2.jpg" {
		t.Fatalf("unexpected written filenames: %v", files)
	}

	// Verify >20 files split into multiple bracketed pastes and quote spaces.
	var many []string
	for i := 0; i < 25; i++ {
		many = append(many, fmt.Sprintf("/tmp/my folder/img-%d.png", i))
	}
	pastes := agyAttachmentPastes(many)
	if len(pastes) != 2 {
		t.Fatalf("expected 2 paste batches for 25 files, got %d", len(pastes))
	}
	if !strings.HasPrefix(pastes[0], "\x1b[200~'/tmp/my folder/img-0.png'") || !strings.HasSuffix(pastes[0], "\x1b[201~") {
		t.Fatalf("unexpected paste batch formatting: %q", pastes[0][:80])
	}

	// Reject remote URL, PDF, and audio.
	for _, bad := range []any{
		[]any{map[string]any{"type": "image_url", "image_url": map[string]any{"url": "https://example.com/a.png"}}},
		[]any{map[string]any{"type": "file", "file": map[string]any{"filename": "doc.pdf", "file_data": pngData}}},
		[]any{map[string]any{"type": "input_audio", "input_audio": map[string]any{"format": "wav"}}},
	} {
		var m []agyMedia
		if _, err := extractMsgParts(bad, &m); err == nil {
			t.Fatalf("expected error for unsupported media %#v", bad)
		}
	}

	// countAgyAttached reads the latest attachment count across ANSI codes.
	screen := "\x1b[2m📎 1 media attached\x1b[0m\n...\n\x1b[32m📎 3 media attached\x1b[0m"
	if got := countAgyAttached(screen); got != 3 {
		t.Fatalf("countAgyAttached = %d, want 3", got)
	}
}

func TestAgySparePoolPutTakeEvictionAndClose(t *testing.T) {
	newReadyTerm := func(dir string) *agyLiveTerminal {
		term := &agyLiveTerminal{
			workDir:  dir,
			bootDone: make(chan struct{}),
		}
		term.alive.Store(true)
		close(term.bootDone)
		return term
	}

	var pool agySparePool
	t1 := newReadyTerm(t.TempDir())
	t2 := newReadyTerm(t.TempDir())
	t3 := newReadyTerm(t.TempDir())
	t4 := newReadyTerm(t.TempDir())

	if !pool.put("k1", t1) || !pool.put("k2", t2) || !pool.put("k3", t3) {
		t.Fatal("expected first 3 spares to fit")
	}
	// Putting a 4th spare evicts k1 (FIFO, maxAgySpares = 3).
	if !pool.put("k4", t4) {
		t.Fatal("expected 4th spare to be accepted after evicting oldest")
	}
	if got := pool.take(context.Background(), "k1"); got != nil {
		t.Fatal("expected k1 to have been evicted")
	}
	got2 := pool.take(context.Background(), "k2")
	if got2 != t2 {
		t.Fatalf("expected to take t2, got %v", got2)
	}
	if pool.take(context.Background(), "k2") != nil {
		t.Fatal("expected second take of k2 to return nil")
	}

	pool.closeAll()
	if t3.alive.Load() || t4.alive.Load() {
		t.Fatal("expected closeAll to clean up remaining spares")
	}
	if pool.put("k5", newReadyTerm(t.TempDir())) {
		t.Fatal("expected put after closeAll to return false")
	}
}
