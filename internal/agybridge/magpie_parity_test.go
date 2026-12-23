package agybridge

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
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
		Messages: []chatMessage{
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

func TestToolSchemaSanitizationBudgetAndToolChoice(t *testing.T) {
	rawTools := []any{
		map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        "run_command",
				"description": "Execute a shell command. Examples: ls -la",
				"parameters": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"cmd": map[string]any{
							"type":    []any{"string", "number", "null"},
							"pattern": `^(?!rm\s+-rf).*$`, // ECMA-262 negative lookahead invalid in RE2
							"items":   map[string]any{"type": "string"},
						},
						"tags": map[string]any{
							"type": "array", // missing items -> should get {"type":"string"}
						},
						"meta": map[string]any{
							"type":       "object",
							"properties": map[string]any{}, // empty open object -> additionalProperties: true
						},
						"code": map[string]any{
							"type": "integer",
							"enum": []any{1, 2, 3}, // non-string enum -> dropped with hint
						},
						"toolSummary": map[string]any{
							"type": "string",
						},
					},
					"required": []any{"cmd", "toolSummary", "nonexistent"},
				},
			},
		},
		map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        "other_tool",
				"description": "Another tool",
				"parameters":  map[string]any{"type": "object", "properties": map[string]any{}},
			},
		},
	}

	// tool_choice: "none" drops all tools.
	noneTools, err := parseOpenAIToolsWithChoice(rawTools, "none")
	if err != nil || len(noneTools) != 0 {
		t.Fatalf("tool_choice none = (%d, %v), want (0, nil)", len(noneTools), err)
	}

	// tool_choice: specific function filters to that tool only.
	selected, err := parseOpenAIToolsWithChoice(rawTools, map[string]any{
		"type":     "function",
		"function": map[string]any{"name": "run_command"},
	})
	if err != nil || len(selected) != 1 || selected[0].OrigName != "run_command" {
		t.Fatalf("tool_choice function = (%+v, %v)", selected, err)
	}
	if !selected[0].HasToolSummary {
		t.Fatal("expected HasToolSummary=true for run_command")
	}

	var schema map[string]any
	if err := json.Unmarshal(selected[0].InputSchema, &schema); err != nil {
		t.Fatal(err)
	}
	reqList, _ := schema["required"].([]any)
	if len(reqList) != 1 || reqList[0] != "cmd" {
		t.Fatalf("required = %#v, want [cmd] (toolSummary & nonexistent stripped)", reqList)
	}
	props := schema["properties"].(map[string]any)
	cmdProp := props["cmd"].(map[string]any)
	if _, hasPat := cmdProp["pattern"]; hasPat {
		t.Fatal("expected invalid RE2 lookahead pattern to be stripped")
	}
	if _, hasItems := cmdProp["items"]; hasItems {
		t.Fatal("expected stale items on non-array cmd to be stripped")
	}
	tagsProp := props["tags"].(map[string]any)
	if tagsProp["items"] == nil {
		t.Fatal("expected missing items on array property to be filled")
	}
	metaProp := props["meta"].(map[string]any)
	if metaProp["additionalProperties"] != true {
		t.Fatalf("expected empty open object to get additionalProperties=true, got %#v", metaProp)
	}
	codeProp := props["code"].(map[string]any)
	if _, hasEnum := codeProp["enum"]; hasEnum {
		t.Fatal("expected non-string enum to be stripped")
	}

	// 18K token budget trimming shrinks oversized descriptions without dropping tools.
	var huge []agyMCPTool
	bigDesc := strings.Repeat("Detailed tool usage documentation sentence. ", 400)
	for i := 0; i < 15; i++ {
		huge = append(huge, agyMCPTool{
			OrigName:    fmt.Sprintf("tool_%d", i),
			ShortName:   fmt.Sprintf("tool_%d", i),
			Description: bigDesc,
			InputSchema: json.RawMessage(`{"type":"object","title":"T","properties":{"x":{"type":"string","description":"` + strings.Repeat("prop desc. ", 150) + `"}}}`),
		})
	}
	if agyEstimateToolTokens(huge) <= agyToolTokenBudget {
		t.Fatalf("test fixture should exceed budget, got %d", agyEstimateToolTokens(huge))
	}
	fitted := fitAgyToolsBudget(huge, agyToolTokenBudget)
	if len(fitted) != len(huge) {
		t.Fatalf("expected all %d tools preserved, got %d", len(huge), len(fitted))
	}
	if tokens := agyEstimateToolTokens(fitted); tokens > agyToolTokenBudget {
		t.Fatalf("fitted tokens %d > budget %d", tokens, agyToolTokenBudget)
	}
}

func TestExtractAgyEffortAndTextCallsAndWorkDirForget(t *testing.T) {
	var r1 chatReq
	r1.Reasoning = &struct {
		Effort string `json:"effort"`
	}{Effort: "ultra"}
	if got := extractAgyEffort(r1, ""); got != "max" {
		t.Fatalf("ultra effort = %q, want max", got)
	}

	var r2 chatReq
	r2.Thinking = &struct {
		Type string `json:"type"`
	}{Type: "disabled"}
	if got := extractAgyEffort(r2, ""); got != "minimal" {
		t.Fatalf("thinking disabled effort = %q, want minimal", got)
	}

	if got := extractAgyEffort(chatReq{}, "off"); got != "minimal" {
		t.Fatalf("header off effort = %q, want minimal", got)
	}

	// Text tool call parsing & streaming holdback.
	offered := map[string]bool{"read_file": true}
	text := "Let me check that.\n[called read_file {\"path\":\"a.go\"} as c1]"
	prefix, calls, ok := parseAgyTextCalls(text, offered, true)
	if !ok || prefix != "Let me check that." || len(calls) != 1 || calls[0].Name != "read_file" {
		t.Fatalf("parseAgyTextCalls = (%q, %+v, %v)", prefix, calls, ok)
	}
	partial := "Hello world\n[called read"
	if idx := heldAgyTextCallIndex(partial); partial[:idx] != "Hello world" {
		t.Fatalf("heldAgyTextCallIndex held %q, want %q", partial[:idx], "Hello world")
	}

	// Trailing tool result with is_error and trailing user note.
	var r3 chatReq
	r3.Messages = []chatMessage{
		{Role: "user", Content: "run it"},
		{Role: "tool", ToolCallID: "call_1", Content: "exit 1", IsError: true},
		{Role: "user", Content: "please fix the error"},
	}
	tr := extractTrailingToolResults(r3)
	if len(tr) != 1 || !tr[0].IsError || !strings.Contains(tr[0].Content, "please fix the error") {
		t.Fatalf("extractTrailingToolResults = %+v", tr)
	}

	// allocateAgyWorkDir reuses a freed apiary-agy-turn-* dir path.
	dir1, err := allocateAgyWorkDir("")
	if err != nil {
		t.Fatal(err)
	}
	_ = os.RemoveAll(dir1)
	dir2, err := allocateAgyWorkDir(dir1)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir2)
	if dir2 != dir1 {
		t.Fatalf("expected workDir reuse %q, got %q", dir1, dir2)
	}

	// forgetAgyConversation removes seeded DB + brain folder.
	home := t.TempDir()
	cid, err := WriteSeededConversation(home, "", []agySeedStep{{Role: "user", Text: "hi"}})
	if err != nil {
		t.Fatal(err)
	}
	forgetAgyConversation(home, cid)
	if _, err := os.Stat(ConversationDBPath(home, cid)); !os.IsNotExist(err) {
		t.Fatalf("expected seeded DB to be removed by forgetAgyConversation")
	}

	// SettleHome atomically replaces an unreadable/read-only onboarding.json via tmp+rename.
	settleDir := t.TempDir()
	obFile := filepath.Join(settleDir, ".gemini", "antigravity-cli", "cache", "onboarding.json")
	if err := os.MkdirAll(filepath.Dir(obFile), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(obFile, []byte(`{}`), 0o400); err != nil {
		t.Fatal(err)
	}
	if err := SettleHome(settleDir); err != nil {
		t.Fatalf("SettleHome failed on read-only file: %v", err)
	}
	raw, err := os.ReadFile(obFile)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"onboardingComplete": true`) {
		t.Fatalf("unexpected settled onboarding.json: %s", string(raw))
	}
}

func TestDetectAgyStartupRefusalAndLogRefusal(t *testing.T) {
	// Raw #3501 without ⚠ prefix (e.g. from cli.log or startup screen).
	se := detectAgyStartupRefusal("2026-12-10 INFO starting\nPERMISSION_DENIED (code 403): You do not have a valid license of this product. Please visit support (#3501)\n2026-12-10 INFO idle\n")
	if se == nil || se.Status != 403 || se.ErrCode != "agy_license_invalid" {
		t.Fatalf("unexpected startup refusal: %+v", se)
	}
	if !strings.Contains(se.Message, "#3501") {
		t.Fatalf("expected matching line with #3501, got %q", se.Message)
	}

	// detectAgyLogRefusal scans newly created log files matching workDir basename.
	home := t.TempDir()
	logDir := filepath.Join(home, ".gemini", "antigravity-cli", "log")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(logDir, "old.log"), []byte("work=apiary-agy-turn-123 PERMISSION_DENIED (#3501)"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := snapshotAgyLogs(home)
	if got := detectAgyLogRefusal(home, "/tmp/apiary-agy-turn-123", before); got != nil {
		t.Fatalf("old log should be ignored, got %+v", got)
	}
	newLog := "cwd=/tmp/apiary-agy-turn-123\nPERMISSION_DENIED (code 403): You do not have a valid license of this product (#3501)\n"
	if err := os.WriteFile(filepath.Join(logDir, "cli-new.log"), []byte(newLog), 0o600); err != nil {
		t.Fatal(err)
	}
	got := detectAgyLogRefusal(home, "/tmp/apiary-agy-turn-123", before)
	if got == nil || got.Status != 403 || got.ErrCode != "agy_license_invalid" {
		t.Fatalf("expected log refusal 403 agy_license_invalid, got %+v", got)
	}
}

func TestDetectAgyEligibilityRefusalAndModelsFastFail(t *testing.T) {
	// Region / eligibility refusal matches Magpie's ELIGIBILITY pattern.
	se := detectAgyStartupRefusal("Error: Eligibility check failed: Your current account is not eligible for Antigravity, because it is not currently available in your location.\n")
	if se == nil || se.Status != 403 || se.ErrCode != "agy_not_eligible" {
		t.Fatalf("expected 403 agy_not_eligible, got %+v", se)
	}
	if !strings.Contains(se.Message, "not currently available in your location") {
		t.Fatalf("unexpected message: %q", se.Message)
	}

	// Transient network failures during eligibility check must NOT be classified as permanent refusal.
	if netErr := detectAgyStartupRefusal("Error: Eligibility check failed: Post https://cloudcode-pa.googleapis.com: EOF\n"); netErr != nil {
		t.Fatalf("network EOF must not be classified as refusal, got %+v", netErr)
	}

	// Glog diagnostic lines are stripped before eligibility classification.
	if diag := detectAgyStartupRefusal("W1212 08:00:00.123456 12345 cache.go:42] Eligibility check failed: not eligible\n"); diag != nil {
		t.Fatalf("glog diagnostic line must be ignored, got %+v", diag)
	}

	// handleModels returns HTTP 403 + error_code + empty models on eligibility refusal (no fake builtin models).
	home := t.TempDir()
	fakeBin := filepath.Join(t.TempDir(), "agy")
	script := "#!/bin/sh\necho 'Error: Eligibility check failed: Your current account is not eligible for Antigravity, because it is not currently available in your location.' >&2\nexit 1\n"
	if err := os.WriteFile(fakeBin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	h := NewWorkerHandler(Config{HomeDir: home, AgyBin: fakeBin})
	rec := httptest.NewRecorder()
	h.handleModels(rec, httptest.NewRequest(http.MethodGet, "/_internal/models?refresh=1", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("handleModels status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Source    string `json:"source"`
		Error     string `json:"error"`
		ErrorCode string `json:"error_code"`
		Models    []any  `json:"models"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if resp.Source != "error" || resp.ErrorCode != "agy_not_eligible" || len(resp.Models) != 0 {
		t.Fatalf("unexpected handleModels response: %+v", resp)
	}
}

func TestDetectAgyTurnLogRateLimitFastFail(t *testing.T) {
	// agy-tui 0.1.87: fail immediately on attempt 1 so a 429 retry ends in seconds.
	attempt1 := "I1213 16:29:35.765070 884 machine_generate.go:598] Run: attempt 1 failed (transport error (ResourceExhausted, HTTP 429): Resource has been exhausted (e.g. check quota).), retrying in 4s\n"
	if se := detectAgyRetryRateLimit(attempt1, false); se == nil || se.Status != http.StatusTooManyRequests || se.ErrCode != "agy_rate_limited" {
		t.Fatalf("expected 429 agy_rate_limited on attempt 1, got %+v", se)
	}

	// Multiple attempts return the latest matching detail.
	attempt2 := "I1213 16:29:40.271532 884 machine_generate.go:598] Run: attempt 2 failed (transport error (ResourceExhausted, HTTP 429): Resource has been exhausted (e.g. check quota).: RESOURCE_EXHAUSTED (code 429): Resource has been exhausted (e.g. check quota).), retrying in 5.084s\n"
	se := detectAgyRetryRateLimit(attempt1+attempt2, false)
	if se == nil || se.Status != http.StatusTooManyRequests || se.ErrCode != "agy_rate_limited" {
		t.Fatalf("expected 429 agy_rate_limited on attempt 2, got %+v", se)
	}

	// Offset isolation: a reused terminal must ignore prior turns' 429 retries and only trigger on new bytes.
	home := t.TempDir()
	logDir := filepath.Join(home, ".gemini", "antigravity-cli", "log")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatal(err)
	}
	before := snapshotAgyLogs(home)
	logPath := filepath.Join(logDir, "cli-turn.log")
	prior := "cwd=/tmp/apiary-agy-turn-reuse\n" + attempt1 + attempt2
	if err := os.WriteFile(logPath, []byte(prior), 0o600); err != nil {
		t.Fatal(err)
	}
	offsets := snapshotAgyLogOffsets(home, "/tmp/apiary-agy-turn-reuse", before)
	if got := detectAgyTurnLogRateLimit(home, "/tmp/apiary-agy-turn-reuse", before, offsets); got != nil {
		t.Fatalf("prior turn 429 must be ignored on reused terminal, got %+v", got)
	}
	if err := os.WriteFile(logPath, []byte(prior+attempt1+attempt2), 0o600); err != nil {
		t.Fatal(err)
	}
	got := detectAgyTurnLogRateLimit(home, "/tmp/apiary-agy-turn-reuse", before, offsets)
	if got == nil || got.Status != http.StatusTooManyRequests || got.ErrCode != "agy_rate_limited" {
		t.Fatalf("expected 429 agy_rate_limited on new turn attempt 2, got %+v", got)
	}
}

func TestAgyStalledRenewalDowngrades401To503(t *testing.T) {
	home := t.TempDir()
	acDir := filepath.Join(home, ".gemini", "antigravity-cli")
	logDir := filepath.Join(acDir, "log")
	if err := os.MkdirAll(logDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// Stored OAuth token has a valid refresh_token.
	if err := os.WriteFile(filepath.Join(acDir, "antigravity-oauth-token"), []byte(`{"token":{"refresh_token":"1//valid-refresh"}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Proxy 502 during token refresh causes agy to report 401 -> downgrade to 503 agy_renewal_stalled.
	before := snapshotAgyLogs(home)
	stalledLog := "cwd=/tmp/apiary-agy-turn-renew1\nW1213 16:00:00.000000 1 auth.go:10] token refresh failed: Post \"https://oauth2.googleapis.com/token\": Bad Gateway\nE1213 16:00:00.001000 1 auth.go:11] UNAUTHENTICATED (code 401): Authentication expired. Please log back in.\n"
	if err := os.WriteFile(filepath.Join(logDir, "cli-renew1.log"), []byte(stalledLog), 0o600); err != nil {
		t.Fatal(err)
	}
	se := detectAgyLogRefusal(home, "/tmp/apiary-agy-turn-renew1", before)
	if se == nil || se.Status != http.StatusServiceUnavailable || se.ErrCode != "agy_renewal_stalled" {
		t.Fatalf("expected 503 agy_renewal_stalled on proxy 502 during renewal, got %+v", se)
	}

	// 2. Real Google invalid_grant must remain 401 agy_auth_failed.
	before2 := snapshotAgyLogs(home)
	revokedLog := "cwd=/tmp/apiary-agy-turn-renew2\nW1213 16:00:01.000000 1 auth.go:10] token refresh failed: oauth2: \"invalid_grant\" Token has been expired or revoked\nE1213 16:00:01.001000 1 auth.go:11] UNAUTHENTICATED (code 401): Authentication expired.\n"
	if err := os.WriteFile(filepath.Join(logDir, "cli-renew2.log"), []byte(revokedLog), 0o600); err != nil {
		t.Fatal(err)
	}
	se2 := detectAgyLogRefusal(home, "/tmp/apiary-agy-turn-renew2", before2)
	if se2 == nil || se2.Status != http.StatusUnauthorized || se2.ErrCode != "agy_auth_failed" {
		t.Fatalf("expected 401 agy_auth_failed on invalid_grant, got %+v", se2)
	}

	// 3. Missing refresh_token in stored OAuth file must NOT downgrade 401 to 503.
	if err := os.WriteFile(filepath.Join(acDir, "antigravity-oauth-token"), []byte(`{"token":{"refresh_token":""}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	se3 := detectAgyLogRefusal(home, "/tmp/apiary-agy-turn-renew1", before)
	if se3 == nil || se3.Status != http.StatusUnauthorized || se3.ErrCode != "agy_auth_failed" {
		t.Fatalf("expected 401 when refresh_token is empty, got %+v", se3)
	}
}

func TestDetectAgyStartupRefusalIgnoresProseHTTP401(t *testing.T) {
	// Conversation/prose lines mentioning "HTTP 401" (e.g. echoed in cli.log)
	// must NOT be misclassified as 401 agy_auth_failed.
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{
			name: "chinese markdown prose mentioning HTTP 401",
			raw:  "- 消费:各 handler 调 `consumeDownloadTicket`(`download_ticket.go:203`)。底层是 `shared/reauth` 的 `ConsumeTicket`,一次性消费。失败时返回真实 HTTP 401。\n",
		},
		{
			name: "english prose mentioning code 401 and HTTP 401",
			raw:  "When the download ticket expires, the endpoint returns HTTP 401 (code 401) to the caller.\n",
		},
		{
			name: "glog info line logging user prompt containing HTTP 401",
			raw:  "I1223 01:50:57.123456 100 chat.go:42] prompt line: 失败时返回真实 HTTP 401\n",
		},
		{
			name: "unrelated error line followed by prose line mentioning HTTP 401",
			raw:  "E1223 01:50:57.000000 100 ui.go:10] transient redraw warning\n- 失败时返回真实 HTTP 401。\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if se := detectAgyStartupRefusal(tc.raw); se != nil {
				t.Fatalf("expected nil refusal for prose input, got %+v", se)
			}
		})
	}

	// Genuine 401 auth refusals in logs, stderr, and warning banners must still be detected.
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{
			name: "glog error line with HTTP 401",
			raw:  "E1223 01:50:57.123456 100 auth.go:18] request rejected with HTTP 401 Unauthorized\n",
		},
		{
			name: "stderr Error line with authentication failed",
			raw:  "Error: authentication failed: invalid OAuth token\n",
		},
		{
			name: "UNAUTHENTICATED status line",
			raw:  "UNAUTHENTICATED (code 401): token expired\n",
		},
		{
			name: "plain startup authentication expired prompt",
			raw:  "Authentication expired. Please log back in.\n",
		},
		{
			name: "wrapped startup authentication expired prompt",
			raw:  "Authentication expired.\nPlease log back in.\n",
		},
		{
			name: "glog error line with bare code 401",
			raw:  "E1223 01:50:57.123456 100 auth.go:18] code 401: invalid credentials\n",
		},
		{
			name: "warning banner with HTTP 401",
			raw:  "⚠ HTTP 401 Unauthorized\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			se := detectAgyStartupRefusal(tc.raw)
			if se == nil || se.Status != http.StatusUnauthorized || se.ErrCode != "agy_auth_failed" {
				t.Fatalf("expected 401 agy_auth_failed, got %+v", se)
			}
		})
	}
}
