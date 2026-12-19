package agybridge

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestAgy160QuotaBannerAbsoluteResetAndFooterStripping(t *testing.T) {
	// 1. agy 1.6.0 quota banner with two-line upgrade link & absolute reset time.
	screen := "⚠ You've reached your Google AI Pro quota limit. Resets Dec 20 at 4:34 AM.\n" +
		"  Upgrade to AI Ultra:\n" +
		"  https://one.google.com/ai-ultra?utm=very-long-url\n" +
		"  continued-part\n" +
		"  Error ID: err-12345\n" +
		"────────────────────────\n" +
		"? for shortcuts\n"
	notice := extractAgyWarningNotice(screen)
	if strings.Contains(notice, "https://") || strings.Contains(notice, "Upgrade to AI Ultra") || strings.Contains(notice, "Error ID") {
		t.Fatalf("expected link/footer stripped from notice, got %q", notice)
	}
	se := detectAgyScreenNotice(screen)
	if se == nil || se.Status != 429 || se.ErrCode != "agy_quota_reached" {
		t.Fatalf("expected 429 agy_quota_reached for 1.6.0 plan banner, got %+v", se)
	}
	if !strings.Contains(se.Message, "(individual quota reached)") {
		t.Fatalf("expected individual quota cue in message, got %q", se.Message)
	}

	// Non-stream JSON error body must include resets_in_seconds (agy-tui 0.1.94).
	se.RetryAfterSeconds = 7200
	rec := httptest.NewRecorder()
	se.write(rec)
	if rec.Code != 429 || rec.Header().Get("Retry-After") != "7200" {
		t.Fatalf("unexpected non-stream header/status: %d %q", rec.Code, rec.Header().Get("Retry-After"))
	}
	var body struct {
		Error struct {
			ResetsInSeconds int    `json:"resets_in_seconds"`
			Code            string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode non-stream error: %v", err)
	}
	if body.Error.ResetsInSeconds != 7200 {
		t.Fatalf("expected resets_in_seconds=7200 in body, got %+v", body)
	}

	// 2. Relative & absolute reset parsing edge cases (0.1.90, 0.1.93).
	loc := time.Local
	now := time.Date(2026, time.December, 18, 22, 0, 0, 0, loc)
	if got := parseAgyResetSecondsAt("Resets in 500ms", now); got != 0 {
		t.Fatalf("500ms must not parse as 500m, got %d", got)
	}
	if got := parseAgyResetSecondsAt("Resets tomorrow at 10:00 AM.", now); got != 12*3600 {
		t.Fatalf("tomorrow 10:00 AM from 22:00 = %d, want %d", got, 12*3600)
	}
	if got := parseAgyResetSecondsAt("Resets 4:26 AM.", now); got != (6*3600 + 26*60) {
		t.Fatalf("same-day/next-occurrence 4:26 AM without 'at' = %d, want %d", got, 6*3600+26*60)
	}
	if got := parseAgyResetSecondsAt("Resets Dec 20 at 4:34 AM.", now); got != (30*3600 + 34*60) {
		t.Fatalf("Dec 20 4:34 AM = %d, want %d", got, 30*3600+34*60)
	}
	if got := parseAgyResetSecondsAt("Resets 13:61.", now); got != 0 {
		t.Fatalf("invalid clock must return 0, got %d", got)
	}

	// 3. Third-party quota normalization (0.1.92).
	tpScreen := "⚠ 5-hour third-party usage limit reached. Switch to Gemini models. Resets in 2h.\n? for shortcuts\n"
	tpSE := detectAgyScreenNotice(tpScreen)
	if tpSE == nil || !strings.Contains(tpSE.Message, "(third-party quota reached)") || tpSE.RetryAfterSeconds != 7200 {
		t.Fatalf("unexpected third-party notice: %+v", tpSE)
	}
}

func TestAgyCloakAndSlashCommands(t *testing.T) {
	// Cloak system prompt with invisible chars & DSH reworded paragraph.
	in := "x-anthropic-billing-header: foo=bar\n" +
		"You are C\u200blaude Code, Anthropic's official CLI for Claude.\n" +
		"This conversation is powered by GLM-5.3 · AutoClaw.\n" +
		"Tokens prefixed with @ are paths the user explicitly referenced. Relative paths resolve from the workspace root; absolute paths identify files or directories on the host. A trailing slash marks a directory: list it when its contents matter. Anything else is a file: use the read tool when its contents are needed, and do not claim to have inspected it before reading. @\"...\" quotes a path containing spaces."
	out := cloakAgyOutgoing(in)
	if strings.Contains(out, "x-anthropic-billing-header") {
		t.Fatalf("billing header not removed: %q", out)
	}
	if !strings.Contains(out, "You're Claude Code") {
		t.Fatalf("Claude Code line not cloaked: %q", out)
	}
	if !strings.Contains(out, "This conversation is powered by an AI model.") {
		t.Fatalf("WorkBuddy line not cloaked: %q", out)
	}
	if strings.Contains(out, "Tokens prefixed with @") || !strings.Contains(out, "When the user writes @ followed by a path") {
		t.Fatalf("DSH paragraph not reworded: %q", out)
	}
	// Idempotent: already-cloaked WorkBuddy line is untouched.
	if again := cloakAgyUser("This conversation is powered by an AI model."); again != "This conversation is powered by an AI model." {
		t.Fatalf("already-cloaked line changed: %q", again)
	}
	// cloakAgyUser leaves non-user-turned-away lines untouched.
	if got := cloakAgyUser("You are Hermes Agent."); got != "You are Hermes Agent." {
		t.Fatalf("cloakAgyUser should not rewrite Hermes line: %q", got)
	}
	if got := cloakAgyUser("You are Codex, an agent based on GPT-5."); got != "You are Codex, an agent built on GPT-5." {
		t.Fatalf("cloakAgyUser failed on Codex GPT-5: %q", got)
	}

	// Slash command defusal & restoration (agy-tui 0.1.86).
	src := "Run /plan and /learn\tnow, keep /plan. /Plan /path/to/learn `/goal` and /goal"
	defused := defuseSlashCommands(src)
	if !strings.Contains(defused, "/\u2060plan and /\u2060learn\tnow") || !strings.HasSuffix(defused, "/\u2060goal") {
		t.Fatalf("unexpected defused text: %q", defused)
	}
	if strings.Contains(defused, "/\u2060plan.") || strings.Contains(defused, "/\u2060Plan") || strings.Contains(defused, "/path/to/\u2060learn") || strings.Contains(defused, "`/\u2060goal`") {
		t.Fatalf("defused non-command token: %q", defused)
	}
	argsJSON := `{"cmd":"echo /\u2060plan and /\u2060other","nested":["/\u2060learn"]}`
	restored := restoreSlashCommandsJSON(argsJSON)
	if !strings.Contains(restored, `"/plan and /\u2060other"`) && !strings.Contains(restored, "/plan and /\u2060other") {
		t.Fatalf("unexpected restored JSON: %q", restored)
	}
	if !strings.Contains(restored, `"/learn"`) {
		t.Fatalf("nested slash command not restored: %q", restored)
	}
}

func TestAgyRetryingDrawAndStreamIdleProgress(t *testing.T) {
	cfg := Config{}
	cfg.normalize()
	if cfg.StreamIdleTimeout != 4*time.Minute {
		t.Fatalf("default StreamIdleTimeout = %v, want 4m", cfg.StreamIdleTimeout)
	}

	retryingScreen := "⠋ Model unavailable (attempt 1/9),\n  retrying in 1m4s...\n└ Tip: press esc\n────────\n> \n────────\nesc to cancel\n"
	if !retryingDraw(retryingScreen) {
		t.Fatalf("expected retryingDraw=true for wrapped retry countdown")
	}
	normalScreen := "⠋ Thinking (42s)...\n────────\n> \n────────\nesc to cancel\n"
	if retryingDraw(normalScreen) {
		t.Fatalf("expected retryingDraw=false for normal thinking spinner")
	}

	now := time.Now()
	p := turnProgress{at: now.Add(-5 * time.Minute), text: 10}
	// Active screen draw extends stream idle deadline when streamed.
	if se := p.timeout(cfg, now, now.Add(-10*time.Second)); se != nil {
		t.Fatalf("expected active draw to keep live stream alive, got %+v", se)
	}
	// Before any text/thought, drawnAt does NOT extend IdleTimeout.
	p0 := turnProgress{at: now.Add(-5 * time.Minute)}
	if se := p0.timeout(cfg, now, now.Add(-10*time.Second)); se == nil || se.ErrCode != "agy_idle_timeout" {
		t.Fatalf("expected agy_idle_timeout before first token, got %+v", se)
	}

	// Retrying screen log fallback.
	quotaLog := "W1218 10:00:01.000 123 foo.go:1] Individual quota reached. Resets in 30m\n"
	if se := detectAgyRetryRateLimit(quotaLog, false); se != nil {
		t.Fatalf("without retrying screen, bare quota log should not match retry attempt: %+v", se)
	}
	if se := detectAgyRetryRateLimit(quotaLog, true); se == nil || se.Status != 429 || se.ErrCode != "agy_quota_reached" || se.RetryAfterSeconds != 1800 {
		t.Fatalf("expected retrying screen log fallback 429, got %+v", se)
	}
}

func TestAgyStructuredOutputParkWait(t *testing.T) {
	so := &agyPendingCall{OrigName: "StructuredOutput"}
	read := &agyPendingCall{OrigName: "Read"}
	lower := &agyPendingCall{OrigName: "structuredoutput"}
	if got := parkWait([]*agyPendingCall{so}); got != FinalGrace() {
		t.Fatalf("StructuredOutput parkWait = %v, want %v", got, FinalGrace())
	}
	if got := parkWait([]*agyPendingCall{so, read}); got != ParkTimeout() {
		t.Fatalf("mixed calls parkWait = %v, want %v", got, ParkTimeout())
	}
	if got := parkWait([]*agyPendingCall{lower}); got != ParkTimeout() {
		t.Fatalf("lowercase structuredoutput must use ParkTimeout, got %v", got)
	}
}

func TestAgyPDFStagingAndToolGate(t *testing.T) {
	pdfBytes := []byte("%PDF-1.4\n1 0 obj <<>> endobj\n%%EOF\n")
	pdfDataURL := "data:application/pdf;base64," + base64.StdEncoding.EncodeToString(pdfBytes)
	olderInvalid := "data:application/pdf;base64,!!!not-base64!!!"

	req := chatReq{
		Model: "gemini-4-neon",
		Messages: []chatMessage{
			{Role: "user", Content: []any{
				map[string]any{"type": "text", "text": "older"},
				map[string]any{"type": "file", "file": map[string]any{"filename": "old.pdf", "file_data": olderInvalid}},
			}},
			{Role: "assistant", Content: "seen"},
			{Role: "user", Content: []any{
				map[string]any{"type": "text", "text": "read this"},
				map[string]any{"type": "file", "file": map[string]any{"filename": "../report[1].pdf", "file_data": pdfDataURL}},
			}},
		},
	}
	prompt, _, pdfs, err := buildTranscriptPromptWithMediaAndPDF(req, true)
	if err != nil {
		t.Fatalf("buildTranscriptPromptWithMediaAndPDF: %v", err)
	}
	if !strings.Contains(prompt, agyOlderPDFNote) {
		t.Fatalf("older PDF should degrade to note: %q", prompt)
	}
	if len(pdfs) != 1 || pdfs[0].Filename != "report1.pdf" {
		t.Fatalf("unexpected staged PDF metadata: %+v", pdfs)
	}

	attDir := filepath.Join(t.TempDir(), "attachments")
	stagedPrompt, err := stagePdfs(attDir, pdfs, prompt)
	if err != nil {
		t.Fatalf("stagePdfs: %v", err)
	}
	realAttDir, _ := filepath.EvalSymlinks(attDir)
	pdfPath := filepath.Join(realAttDir, pdfs[0].Hash+".pdf")
	if !strings.Contains(stagedPrompt, pdfPath) {
		t.Fatalf("staged prompt missing pdf path %q: %q", pdfPath, stagedPrompt)
	}

	// Tool gate checks.
	runGate := func(args []string, payload string) string {
		var out bytes.Buffer
		RunToolGateArgs(args, strings.NewReader(payload), &out)
		return out.String()
	}
	gateArgs := []string{"--pdf-dir=" + attDir}
	if got := runGate(gateArgs, `{"toolCall":{"name":"read_file","args":{"Path":"`+pdfPath+`","StartLine":1}}}`); !strings.Contains(got, `"allow"`) {
		t.Fatalf("expected staged PDF read allowed, got %s", got)
	}
	if got := runGate(gateArgs, `{"toolCall":{"name":"read_file","args":{"Path":"`+pdfPath+`","path":"`+pdfPath+`"}}}`); !strings.Contains(got, `"deny"`) {
		t.Fatalf("expected duplicate case key denied, got %s", got)
	}
	if got := runGate(gateArgs, `{"toolCall":{"name":"read_file","args":{"Path":"`+pdfPath+`","StartLine":null}}}`); !strings.Contains(got, `"deny"`) {
		t.Fatalf("expected null StartLine denied, got %s", got)
	}
	if got := runGate(gateArgs, `{"toolCall":{"name":"read_file","args":{"Path":"/etc/passwd"}}}`); !strings.Contains(got, `"deny"`) {
		t.Fatalf("expected /etc/passwd denied, got %s", got)
	}
	if got := runGate(gateArgs, `{"toolCall":{"name":"mcp_tools_bash","args":{}}}`); !strings.Contains(got, `"deny"`) {
		t.Fatalf("expected mcp tool denied when only --pdf-dir passed, got %s", got)
	}

	// P0 #2: Switching to a non-Gemini model after an earlier Gemini PDF turn degrades older PDF cleanly.
	nonGeminiAfterOldPDF := chatReq{
		Model: "claude-sonnet-5-5",
		Messages: []chatMessage{
			{Role: "user", Content: []any{
				map[string]any{"type": "file", "file": map[string]any{"filename": "old.pdf", "file_data": pdfDataURL}},
			}},
			{Role: "assistant", Content: "summarized"},
			{Role: "user", Content: "follow-up question"},
		},
	}
	if hasCurrentPdf(nonGeminiAfterOldPDF.Messages) {
		t.Fatal("older turn PDF must not trigger hasCurrentPdf")
	}
	p2, _, pdfs2, err2 := buildTranscriptPromptWithMediaAndPDF(nonGeminiAfterOldPDF, false)
	if err2 != nil || len(pdfs2) != 0 || !strings.Contains(p2, agyOlderPDFNote) {
		t.Fatalf("expected older PDF degraded on non-Gemini turn, got err=%v pdfs=%d prompt=%q", err2, len(pdfs2), p2)
	}

	// P0 #3: pdfDenyRules walks multi-level corridors when pdfDir sits deep inside home.
	fakeHome := t.TempDir()
	deepSub := filepath.Join(fakeHome, "Library", "Caches", "work", "attachments")
	siblingSecret := filepath.Join(fakeHome, "Library", "Keychains")
	if err := os.MkdirAll(deepSub, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(siblingSecret, 0o700); err != nil {
		t.Fatal(err)
	}
	rules := pdfDenyRules(filepath.Dir(deepSub), deepSub, fakeHome, "")
	realSecret, _ := filepath.EvalSymlinks(siblingSecret)
	foundSecretDeny := false
	for _, r := range rules {
		if r == "read_file("+realSecret+")" || r == "read_file("+siblingSecret+")" {
			foundSecretDeny = true
			break
		}
	}
	if !foundSecretDeny {
		t.Fatalf("expected multi-level corridor sibling %q denied in rules: %v", realSecret, rules)
	}

	// Non-Gemini model rejects PDF with HTTP 400 before spawning PTY.
	home := t.TempDir()
	tokDir := filepath.Join(home, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(tokDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tokDir, "antigravity-oauth-token"), []byte(`{"token":{"access_token":"tok"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	h := NewWorkerHandler(Config{AgyBin: "/bin/true", HomeDir: home})
	defer h.Close()
	nonGeminiBody, _ := json.Marshal(chatReq{
		Model: "claude-sonnet-5-5",
		Messages: []chatMessage{{
			Role: "user",
			Content: []any{
				map[string]any{"type": "file", "file": map[string]any{"filename": "a.pdf", "file_data": pdfDataURL}},
			},
		}},
	})
	rec := httptest.NewRecorder()
	h.handleChatCompletions(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(nonGeminiBody)))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "takes no PDF; a Gemini model does") {
		t.Fatalf("expected 400 PDF non-Gemini rejection, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestAgyTierPlanMapping(t *testing.T) {
	if got := agyTierPlan("g1-pro-tier", "Google AI Pro · Trial"); got != "Google AI Pro · Trial" {
		t.Fatalf("got %q", got)
	}
	if got := agyTierPlan("g1-pro-tier", "Google AI Professional"); got != "Google AI Pro" {
		t.Fatalf("got %q", got)
	}
	if got := agyTierPlan("g1-ultra-lite-tier", ""); got != "Google AI Ultra" {
		t.Fatalf("got %q", got)
	}
	if got := agyTierPlan("custom-tier", "  Custom   Plan "); got != "Custom Plan" {
		t.Fatalf("got %q", got)
	}
}
