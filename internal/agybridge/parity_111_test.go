package agybridge

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

func TestAgyAutoCompactOverrideEnvAndContext(t *testing.T) {
	hasKV := func(env []string, want string) bool {
		for _, kv := range env {
			if kv == want {
				return true
			}
		}
		return false
	}
	// Default 100% when unset in parent.
	defEnv := AgyEnv("/tmp/h", []string{"PATH=/usr/bin"})
	if !hasKV(defEnv, "AGY_CLI_AUTO_COMPACT_OVERRIDE=100%") {
		t.Fatalf("expected default AGY_CLI_AUTO_COMPACT_OVERRIDE=100%%, got %v", defEnv)
	}
	// Explicit empty string is preserved (not overridden).
	emptyEnv := AgyEnv("/tmp/h", []string{"AGY_CLI_AUTO_COMPACT_OVERRIDE="})
	if !hasKV(emptyEnv, "AGY_CLI_AUTO_COMPACT_OVERRIDE=") || hasKV(emptyEnv, "AGY_CLI_AUTO_COMPACT_OVERRIDE=100%") {
		t.Fatalf("expected explicit empty AGY_CLI_AUTO_COMPACT_OVERRIDE preserved, got %v", emptyEnv)
	}
	// Explicit custom value (case-insensitive) is preserved.
	customEnv := AgyEnv("/tmp/h", []string{"agy_cli_auto_compact_override=80%"})
	if !hasKV(customEnv, "agy_cli_auto_compact_override=80%") || hasKV(customEnv, "AGY_CLI_AUTO_COMPACT_OVERRIDE=100%") {
		t.Fatalf("expected custom compact override preserved, got %v", customEnv)
	}

	// Context window mirrors override state.
	if got := provider.AgyContextLength("gemini-4-neon-high"); got != 1048576 {
		t.Fatalf("expected 1M for gemini-4-neon with default override, got %d", got)
	}
	t.Setenv("AGY_CLI_AUTO_COMPACT_OVERRIDE", "")
	if got := provider.AgyContextLength("gemini-4-neon-high"); got != 524288 {
		t.Fatalf("expected 512K for gemini-4-neon when override cleared, got %d", got)
	}
}

func TestAgyWorkspaceUsageLimitWording(t *testing.T) {
	cases := []string{
		"⚠ Your usage limit has been reached. Contact your administrator to enable overages.\n────\n? for shortcuts\n",
		"⚠ Your Google Workspace Business Plus usage limit has been reached.\n────\n? for shortcuts\n",
	}
	for _, screen := range cases {
		se := detectAgyScreenNotice(screen)
		if se == nil || se.Status != http.StatusTooManyRequests || se.ErrCode != "agy_quota_reached" {
			t.Fatalf("expected 429 agy_quota_reached for %q, got %+v", screen, se)
		}
		if !strings.Contains(se.Message, "(individual quota reached)") {
			t.Fatalf("expected individual quota cue for %q, got %q", screen, se.Message)
		}
	}
	if !agyLogQuotaRe.MatchString("W1220 12:00:00.000 1 a.go:1] Your usage limit has been reached.") {
		t.Fatal("expected agyLogQuotaRe to match Workspace usage limit wording")
	}
}

func TestAgyNumericSchemaBoundCoercion(t *testing.T) {
	raw := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"name": map[string]any{
				"type":        "string",
				"minLength":   " 1 ",
				"maxLength":   "-5",
				"minContains": "2",
				"maxContains": "4",
			},
			"score": map[string]any{
				"type":             "number",
				"minimum":          "5",
				"maximum":          "10.5",
				"exclusiveMinimum": true,
				"exclusiveMaximum": true,
				"multipleOf":       "0.5",
			},
			"badMult": map[string]any{
				"type":       "number",
				"multipleOf": "0",
				"minimum":    "not-a-number",
			},
			"tags": map[string]any{
				"type":     "array",
				"minItems": "1",
				"maxItems": "10",
				"items":    map[string]any{"type": "string"},
			},
		},
	}
	got := sanitizeAgyInputSchema(raw)
	props := got["properties"].(map[string]any)

	name := props["name"].(map[string]any)
	if v, ok := name["minLength"].(int64); !ok || v != 1 {
		t.Fatalf("expected minLength=1 (int64), got %#v", name["minLength"])
	}
	for _, stripped := range []string{"maxLength", "minContains", "maxContains"} {
		if _, exists := name[stripped]; exists {
			t.Fatalf("expected %s stripped from string property, got %#v", stripped, name)
		}
	}

	score := props["score"].(map[string]any)
	if v, ok := score["minimum"].(float64); !ok || v != 5 {
		t.Fatalf("expected minimum=5, got %#v", score["minimum"])
	}
	if v, ok := score["multipleOf"].(float64); !ok || v != 0.5 {
		t.Fatalf("expected multipleOf=0.5, got %#v", score["multipleOf"])
	}
	if _, exists := score["exclusiveMinimum"]; exists {
		t.Fatalf("expected boolean exclusiveMinimum removed: %#v", score)
	}
	desc, _ := score["description"].(string)
	if !strings.Contains(desc, "Must be > 5") || !strings.Contains(desc, "Must be < 10.5") {
		t.Fatalf("expected exclusive bound hints in description, got %q", desc)
	}

	bad := props["badMult"].(map[string]any)
	if _, exists := bad["multipleOf"]; exists {
		t.Fatalf("expected non-positive multipleOf removed: %#v", bad)
	}
	if _, exists := bad["minimum"]; exists {
		t.Fatalf("expected non-numeric minimum removed: %#v", bad)
	}

	tags := props["tags"].(map[string]any)
	if v, ok := tags["maxItems"].(int64); !ok || v != 10 {
		t.Fatalf("expected maxItems=10 (int64), got %#v", tags["maxItems"])
	}

	// json.Number integers (from decodeToolJSON UseNumber) including 1.0 and 1e2 must be preserved.
	numSchema := sanitizeAgyInputSchema(map[string]any{
		"type":      "string",
		"minLength": json.Number("1.0"),
		"maxLength": json.Number("1e2"),
	})
	if v, ok := numSchema["minLength"].(int64); !ok || v != 1 {
		t.Fatalf("expected json.Number(1.0) -> int64(1), got %#v", numSchema["minLength"])
	}
	if v, ok := numSchema["maxLength"].(int64); !ok || v != 100 {
		t.Fatalf("expected json.Number(1e2) -> int64(100), got %#v", numSchema["maxLength"])
	}
	if _, ok := coerceAgyNonNegativeInt(json.Number("1.5")); ok {
		t.Fatal("fractional json.Number(1.5) must be rejected as non-negative int")
	}
	if _, ok := coerceAgyNonNegativeInt(int(agyMaxSafeInt + 1)); ok {
		t.Fatal("int exceeding agyMaxSafeInt must be rejected")
	}
}

func TestAgyBare429AndRetryAbort(t *testing.T) {
	// Bare RESOURCE_EXHAUSTED notice without reset duration must not contain "quota" wording.
	screen := "⚠ RESOURCE_EXHAUSTED (code 429): Resource has been exhausted (e.g. check quota).\n────\n? for shortcuts\n"
	se := detectAgyScreenNotice(screen)
	if se == nil || se.Status != http.StatusTooManyRequests || se.ErrCode != "agy_rate_limited" {
		t.Fatalf("expected 429 agy_rate_limited for bare 429, got %+v", se)
	}
	if strings.Contains(strings.ToLower(se.Message), "quota") || strings.Contains(strings.ToLower(se.Message), "limit reached") {
		t.Fatalf("bare 429 message must avoid quota wording, got %q", se.Message)
	}

	// Retry log with bare 429 -> bareRateLimited.
	bareLog := "W1222 10:00:01.000 123 retry.go:1] CallWithRetry: attempt 1 failed (RESOURCE_EXHAUSTED (code 429): Resource has been exhausted (e.g. check quota)), retrying in 2s\n"
	rse := detectAgyRetryRateLimit(bareLog, true)
	if rse == nil || rse.Status != 429 || rse.ErrCode != "agy_rate_limited" || strings.Contains(strings.ToLower(rse.Message), "quota") {
		t.Fatalf("expected bare 429 without quota wording, got %+v", rse)
	}

	// detectAgyRetryAbortFailure: bare 429 vs reset quota vs plain 503.
	if abortBare := detectAgyRetryAbortFailure("", bareLog, 20); abortBare.Status != 429 || abortBare.ErrCode != "agy_rate_limited" || strings.Contains(strings.ToLower(abortBare.Message), "quota") {
		t.Fatalf("unexpected bare retry abort: %+v", abortBare)
	}
	resetLog := "W1222 10:00:01.000 123 retry.go:1] QUOTA_EXHAUSTED code 429. Resets in 15m\n"
	if abortQuota := detectAgyRetryAbortFailure("", resetLog, 20); abortQuota.Status != 429 || abortQuota.ErrCode != "agy_quota_reached" || abortQuota.RetryAfterSeconds != 900 {
		t.Fatalf("unexpected quota retry abort: %+v", abortQuota)
	}
	if abort503 := detectAgyRetryAbortFailure("⠋ Model unavailable (attempt 3/9), retrying in 8s...\nesc to cancel\n", "W1222 10:00:01.000 123 retry.go:1] HTTP 503 unavailable\n", 20); abort503.Status != 503 || abort503.ErrType != "overloaded_error" || abort503.ErrCode != "agy_retry_aborted" {
		t.Fatalf("unexpected 503 retry abort: %+v", abort503)
	}
	// MODEL_CAPACITY_EXHAUSTED without reset or quota wording must not be classified as agy_quota_reached.
	capLog := "W1222 10:00:01.000 123 retry.go:1] MODEL_CAPACITY_EXHAUSTED: No capacity available for model\n"
	if abortCap := detectAgyRetryAbortFailure("", capLog, 20); abortCap.Status != 429 || abortCap.ErrCode != "agy_rate_limited" {
		t.Fatalf("expected MODEL_CAPACITY_EXHAUSTED retry abort to classify as agy_rate_limited, got %+v", abortCap)
	}

	// Retry timeout config & recovery behavior.
	if agyRetryTimeout() != 20*time.Second {
		t.Fatalf("default retryTimeout = %v, want 20s", agyRetryTimeout())
	}
	t.Setenv("AGY_TUI_RETRY_TIMEOUT_MS", "0")
	if agyRetryTimeout() != 0 {
		t.Fatalf("expected AGY_TUI_RETRY_TIMEOUT_MS=0 to disable, got %v", agyRetryTimeout())
	}
	t.Setenv("AGY_TUI_RETRY_TIMEOUT_MS", "2000")
	if agyRetryTimeout() != 2*time.Second {
		t.Fatalf("custom retryTimeout = %v, want 2s", agyRetryTimeout())
	}

	now := time.Now()
	term := &agyLiveTerminal{
		screenMu:       &sync.Mutex{},
		retryingScreen: true,
		retryingSince:  now.Add(-5 * time.Second),
	}
	if !term.checkRetryTimeout(now, 2*time.Second) {
		t.Fatal("expected checkRetryTimeout=true after exceeding retryDur")
	}
	// Non-retry BUSY frames lasting >= agyRetryRecover(2s) == 1s clear retrying state.
	term.nonRetryBusySince = now.Add(-1500 * time.Millisecond)
	if term.checkRetryTimeout(now, 2*time.Second) {
		t.Fatal("expected recovered non-retry BUSY frames to clear retry timeout")
	}
	if term.retryingScreen || !term.retryingSince.IsZero() {
		t.Fatal("expected retrying state cleared after recovery")
	}
}

func TestAgyExperimentsStateAndWorkspace503(t *testing.T) {
	home := t.TempDir()
	if err := os.MkdirAll(logDir(home), 0o700); err != nil {
		t.Fatal(err)
	}
	logs := snapshotAgyLogs(home)
	ws := "/tmp/turn-exp"
	logFile := filepath.Join(logDir(home), "cli.log")

	// Unanchored prose must not count as ready or failed.
	content := "workspaceDirs=[/tmp/turn-exp]\nExperiments refreshed after login\nFailed to refresh experiments\n"
	if err := os.WriteFile(logFile, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := agyExperimentsState(home, ws, logs); got != "" {
		t.Fatalf("unanchored prose must not match experiments state, got %q", got)
	}

	// Anchored failure transitions to "failed", and subsequent anchored refresh transitions to "ready".
	content += "W1222 10:00:01.000 12 exp.go:1] Failed to refresh experiments: EOF\n"
	if err := os.WriteFile(logFile, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := agyExperimentsState(home, ws, logs); got != "failed" {
		t.Fatalf("expected failed, got %q", got)
	}
	content += "I1222 10:00:03.000 12 exp.go:2] Experiments refreshed after login\n"
	if err := os.WriteFile(logFile, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := agyExperimentsState(home, ws, logs); got != "ready" {
		t.Fatalf("expected ready after recovery, got %q", got)
	}

	// Split write of a >150-byte log line across two polling ticks must not drop the match.
	homeSplit := t.TempDir()
	_ = os.MkdirAll(logDir(homeSplit), 0o700)
	logsSplit := snapshotAgyLogs(homeSplit)
	splitFile := filepath.Join(logDir(homeSplit), "cli.log")
	longPrefix := "I1222 10:00:03.000 12 " + strings.Repeat("dir/", 40) + "experiment_manager.go:123] "
	part1 := "workspaceDirs=[/tmp/turn-split]\n" + longPrefix + "Experiments ref"
	_ = os.WriteFile(splitFile, []byte(part1), 0o600)
	if got := agyExperimentsState(homeSplit, "/tmp/turn-split", logsSplit); got != "" {
		t.Fatalf("partial line should not match yet, got %q", got)
	}
	_ = os.WriteFile(splitFile, []byte(part1+"reshed after login\n"), 0o600)
	if got := agyExperimentsState(homeSplit, "/tmp/turn-split", logsSplit); got != "ready" {
		t.Fatalf("split long line failed to match ready, got %q", got)
	}

	t.Setenv("AGY_TUI_EXPERIMENTS_MS", "")
	if agyExperimentsTimeout(true) != 20*time.Second || agyExperimentsTimeout(false) != 10*time.Second {
		t.Fatalf("unexpected default experiments timeouts: tools=%v plain=%v", agyExperimentsTimeout(true), agyExperimentsTimeout(false))
	}

	// Tool turn times out with 503 when experiments never become ready.
	t.Setenv("AGY_TUI_EXPERIMENTS_MS", "120")
	home2 := t.TempDir()
	_ = os.MkdirAll(logDir(home2), 0o700)
	logs2 := snapshotAgyLogs(home2)
	_ = os.WriteFile(filepath.Join(logDir(home2), "cli.log"), []byte("workspaceDirs=[/tmp/turn-fail]\nW1222 10:00:01.000 12 exp.go:1] Failed to refresh experiments\n"), 0o600)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	term := &agyLiveTerminal{
		workDir:    "/tmp/turn-fail",
		exitedCh:   make(chan error, 1),
		screenMu:   &sync.Mutex{},
		screenBuf:  &strings.Builder{},
		redraw:     make(chan struct{}, 1),
		logsBefore: logs2,
		bootDone:   make(chan struct{}),
		cancelBoot: cancel,
	}
	term.screenBuf.WriteString("agy\n────\n> \n────\n  " + readyMarker + "\n")
	term.waitForPrompt(ctx, home2, true, false)
	if term.bootScreenErr == nil || term.bootScreenErr.Status != http.StatusServiceUnavailable || term.bootScreenErr.ErrCode != "agy_experiments_unavailable" {
		t.Fatalf("expected 503 agy_experiments_unavailable for tool turn, got %+v", term.bootScreenErr)
	}
	if !strings.Contains(term.bootScreenErr.Message, "couldn't refresh its experiments before starting a tool turn") {
		t.Fatalf("unexpected 503 message: %q", term.bootScreenErr.Message)
	}
}

func TestAgyModelSwapDetectionAndUnlistedCacheDrop(t *testing.T) {
	// 1. Screen notice for unrecognized --model -> 400 agy_model_unserved.
	screen := "agy\n  ⎿ model claude-opus-5-5-high is not recognized as a known model or custom model in settings.\n  Using \"Gemini 4 Carbon\" instead.\n────\n? for shortcuts\n"
	swap := detectAgyModelSwap(screen, "", "", false)
	if swap == nil || swap.Asked != "claude-opus-5-5-high" || swap.Used != "Gemini 4 Carbon" || swap.Transient {
		t.Fatalf("unexpected screen swap: %+v", swap)
	}
	se, settling := agyModelFailure("claude-opus-5-5-high", swap)
	if se == nil || se.Status != 400 || se.ErrCode != "agy_model_unserved" || settling {
		t.Fatalf("unexpected screen failure: se=%+v settling=%v", se, settling)
	}

	// 2. Log Static model unavailable -> 400; cleared if later settled on requested model.
	logSwap := "W1222 10:00:01.000 12 model.go:1] Static model gemini-4-neon-high is unavailable; falling back to default model gemini-4-carbon-high\n"
	if s := detectAgyModelSwap("", logSwap, "Gemini 4 Neon (High)", true); s == nil || s.Used != "gemini-4-carbon-high" {
		t.Fatalf("expected static swap, got %+v", s)
	}
	logSettled := logSwap + `I1222 10:00:02.000 12 model.go:2] Propagating selected model override to backend: label="Gemini 4 Neon (High)"` + "\n"
	if s := detectAgyModelSwap("", logSettled, "Gemini 4 Neon (High)", true); s != nil {
		t.Fatalf("expected settled exact name to clear swap, got %+v", s)
	}
	if s := detectAgyModelSwap("", logSettled, "", false); s != nil {
		t.Fatalf("expected namesAgyModel fallback to clear swap when name empty, got %+v", s)
	}

	// 3. Unresolved model flag with transient network failure or listed model -> 503 + settling=true (0.1.111).
	flagLog := "W1222 10:00:01.000 12 model.go:1] loadCodeAssist failed: Post https://x: EOF\n" +
		"W1222 10:00:01.100 12 model.go:2] Failed to resolve model flag gemini-4-neon-high: empty catalog\n"
	tSwap := detectAgyModelSwap("", flagLog, "", false)
	if tSwap == nil || !tSwap.Transient {
		t.Fatalf("expected transient swap on loadCodeAssist EOF, got %+v", tSwap)
	}
	tse, tSettling := agyModelFailure("gemini-4-neon-high", tSwap)
	if tse == nil || tse.Status != 503 || tse.ErrCode != "agy_model_unresolved" || !tSettling {
		t.Fatalf("expected 503 agy_model_unresolved with settling=true, got se=%+v settling=%v", tse, tSettling)
	}
	// Listed account with unresolved flag (even without network log) -> transient 503.
	listedFlagLog := "W1222 10:00:01.100 12 model.go:2] Failed to resolve model flag gemini-4-neon-high: not loaded yet\n"
	if ls := detectAgyModelSwap("", listedFlagLog, "Gemini 4 Neon (High)", true); ls == nil || !ls.Transient {
		t.Fatalf("expected transient swap when model is listed on account, got %+v", ls)
	}
	// Unlisted account without network failure -> 400 agy_model_unserved, settling=true.
	if us := detectAgyModelSwap("", listedFlagLog, "", false); us == nil || us.Transient {
		t.Fatalf("expected non-transient swap when unlisted and no network error, got %+v", us)
	}

	// 4. Unlisted model pre-check via handleChatCompletions + ENOENT cache drop.
	home := t.TempDir()
	tokDir := filepath.Join(home, ".gemini", "antigravity-cli")
	if err := os.MkdirAll(tokDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tokDir, "antigravity-oauth-token"), []byte(`{"token":{"access_token":"tok"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	writeAgyModelsCache(home, agyModelsDiskCache{
		FetchedAt: time.Now().UTC(),
		Models:    []provider.ModelOption{{ID: "gemini-4-carbon", Name: "Gemini 4 Carbon"}},
		RawModels: []provider.ModelOption{{ID: "gemini-4-carbon-high", Name: "Gemini 4 Carbon (High)"}},
	})
	h := NewWorkerHandler(Config{AgyBin: "/bin/true", HomeDir: home})
	defer h.Close()

	body, _ := json.Marshal(chatReq{
		Model:    "gemini-4-neon",
		Messages: []chatMessage{{Role: "user", Content: "hi"}},
	})
	rec := httptest.NewRecorder()
	h.handleChatCompletions(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body)))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "agy_model_unserved") {
		t.Fatalf("expected 400 agy_model_unserved for unlisted model, got %d %s", rec.Code, rec.Body.String())
	}

	// Removing the disk cache file (ENOENT) drops the in-memory raw model list.
	if err := os.Remove(agyModelsCachePath(home)); err != nil {
		t.Fatal(err)
	}
	if got := h.diskRawModels(); len(got) != 0 {
		t.Fatalf("expected ENOENT to clear cached raw models, got %+v", got)
	}
}

func TestAgyStealthAlignmentMCPConfigAndAntigravityCloak(t *testing.T) {
	// 1. Neutral workspace dir name (no "apiary-" prefix) and reuse support.
	dir, err := allocateAgyWorkDir("")
	if err != nil {
		t.Fatal(err)
	}
	base := filepath.Base(dir)
	if !strings.HasPrefix(base, "ws-") || strings.Contains(base, "apiary") {
		_ = os.RemoveAll(dir)
		t.Fatalf("expected neutral ws-* workDir, got %q", dir)
	}
	_ = os.RemoveAll(dir)
	reused, err := allocateAgyWorkDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(reused)
	if reused != dir {
		t.Fatalf("expected ws-* workDir reuse %q, got %q", dir, reused)
	}

	// 2. prepareIsolatedTurnHome symlinks top-level entries & writes eager + timeoutSeconds MCP config.
	baseHome := t.TempDir()
	if err := os.WriteFile(filepath.Join(baseHome, ".profile"), []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	tools := []agyMCPTool{{OrigName: "read_file", ShortName: "read_file"}, {OrigName: "bash", ShortName: "bash"}}
	turnHome, err := prepareIsolatedTurnHome(baseHome, reused, "http://127.0.0.1:9999/mcp", tools)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(turnHome, ".profile")); err != nil {
		t.Fatalf("expected top-level home file symlinked into isolated turnHome: %v", err)
	}
	cfgBytes, err := os.ReadFile(filepath.Join(turnHome, ".gemini", "config", "mcp_config.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct {
		MCPServers map[string]struct {
			ServerURL      string                     `json:"serverUrl"`
			TimeoutSeconds int                        `json:"timeoutSeconds"`
			Tools          map[string]map[string]bool `json:"tools"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(cfgBytes, &cfg); err != nil {
		t.Fatal(err)
	}
	srv := cfg.MCPServers[MCPServerName]
	if srv.ServerURL != "http://127.0.0.1:9999/mcp" || srv.TimeoutSeconds < int(ParkTimeout().Seconds())+600 || !srv.Tools["read_file"]["eager"] || !srv.Tools["bash"]["eager"] {
		t.Fatalf("unexpected mcp_config.json entry: %+v", srv)
	}

	// Tools + PDF sessionInstructions must not emit contradictory duplicate disable text.
	inst := sessionInstructions(true, "/tmp/ws-1/attachments")
	if strings.Contains(inst, "agy's own tools are turned off in this session.") {
		t.Fatalf("Tools + PDF instructions must not contradict read_file PDF allowance: %q", inst)
	}
	if !strings.Contains(inst, "except read_file") || !strings.Contains(inst, "mcp_tools_<name>") || !strings.Contains(inst, agyRestartNote) {
		t.Fatalf("unexpected Tools + PDF instructions: %q", inst)
	}

	// 3. Magpie-aligned prompt format (no "[System]" wrapper) + Antigravity self-identity cloaking.
	req := chatReq{
		Model: "gemini-4-neon",
		Messages: []chatMessage{
			{Role: "system", Content: "<identity>\nYou are Antigravity, a powerful agentic AI assistant designed by the Google Deepmind team.\n</identity>"},
			{Role: "user", Content: "hello"},
		},
	}
	prompt, _, _, err := buildTranscriptPromptWithMediaAndPDF(req, true)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(prompt, "[System]") || strings.Contains(prompt, "[User]") {
		t.Fatalf("prompt should match Magpie plain format without [System]/[User], got %q", prompt)
	}
	if strings.Contains(strings.ToLower(prompt), "you are antigravity") {
		t.Fatalf("recursive Antigravity identity line was not cloaked: %q", prompt)
	}
	if !strings.Contains(prompt, "You're an agentic AI assistant") || !strings.HasSuffix(prompt, "hello") {
		t.Fatalf("unexpected cloaked prompt: %q", prompt)
	}
}

func TestAgyBracketedTextPastesAndHomeSweeper(t *testing.T) {
	// 1. Existing host file path(s) must be split into 2 bracketed pastes so agy does not attach them.
	existing := map[string]bool{
		"/etc/hosts":          true,
		"/tmp/my file.txt":    true,
		"/tmp/中文文件":           true,
	}
	exists := func(p string) bool { return existing[p] }

	split := bracketedTextPastesWithExists("/etc/hosts", "/tmp", exists)
	if len(split) != 2 || split[0] != "\x1b[200~/etc/host\x1b[201~" || split[1] != "\x1b[200~s\x1b[201~" {
		t.Fatalf("expected /etc/hosts split into 2 pastes, got %#v", split)
	}
	splitMulti := bracketedTextPastesWithExists(`"/tmp/my file.txt"`+"\nfile:///etc/hosts", "/tmp", exists)
	if len(splitMulti) != 2 {
		t.Fatalf("expected multi-line file paths split into 2 pastes, got %#v", splitMulti)
	}
	splitUTF8 := bracketedTextPastesWithExists("/tmp/中文文件", "/tmp", exists)
	if len(splitUTF8) != 2 || splitUTF8[0] != "\x1b[200~/tmp/中文文\x1b[201~" || splitUTF8[1] != "\x1b[200~件\x1b[201~" {
		t.Fatalf("expected UTF-8 path split on rune boundary, got %#v", splitUTF8)
	}
	// Normal prose or non-existent paths stay a single paste.
	if plain := bracketedTextPastesWithExists("please inspect /etc/hosts", "/tmp", exists); len(plain) != 1 {
		t.Fatalf("expected normal prose to stay 1 paste, got %#v", plain)
	}
	if missing := bracketedTextPastesWithExists("/no/such/file", "/tmp", exists); len(missing) != 1 {
		t.Fatalf("expected non-existent path to stay 1 paste, got %#v", missing)
	}

	// 2. sweepHome prunes stale orphan conversations + >24h logs while sparing kept/parked/fresh-wal/spare IDs.
	home := t.TempDir()
	ac := filepath.Join(home, ".gemini", "antigravity-cli")
	convDir := filepath.Join(ac, "conversations")
	brainDir := filepath.Join(ac, "brain")
	lDir := logDir(home)
	for _, d := range []string{convDir, brainDir, lDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	oldTime := now.Add(-30 * time.Hour)
	freshTime := now.Add(-1 * time.Hour)

	staleOrphan := "11111111-1111-4111-8111-111111111111"
	freshWalOrphan := "22222222-2222-4222-8222-222222222222"
	keptID := "33333333-3333-4333-8333-333333333333"
	parkedID := "44444444-4444-4444-8444-444444444444"
	spareID := "55555555-5555-4555-8555-555555555555"

	makeConv := func(id string, mt time.Time) {
		t.Helper()
		db := filepath.Join(convDir, id+".db")
		bd := filepath.Join(brainDir, id)
		_ = os.WriteFile(db, []byte("db"), 0o600)
		_ = os.MkdirAll(bd, 0o700)
		_ = os.Chtimes(db, mt, mt)
		_ = os.Chtimes(bd, mt, mt)
	}
	makeConv(staleOrphan, oldTime)
	makeConv(freshWalOrphan, oldTime)
	walFile := filepath.Join(convDir, freshWalOrphan+".db-wal")
	_ = os.WriteFile(walFile, []byte("wal"), 0o600)
	_ = os.Chtimes(walFile, freshTime, freshTime)
	makeConv(keptID, oldTime)
	makeConv(parkedID, oldTime)
	makeConv(spareID, oldTime)

	oldLog := filepath.Join(lDir, "cli-old.log")
	newLog := filepath.Join(lDir, "cli-new.log")
	_ = os.WriteFile(oldLog, []byte("old"), 0o600)
	_ = os.WriteFile(newLog, []byte("new"), 0o600)
	_ = os.Chtimes(oldLog, oldTime, oldTime)
	_ = os.Chtimes(newLog, freshTime, freshTime)

	spares := &agySparePool{
		entries: map[string]*agySpareEntry{
			"k": {term: &agyLiveTerminal{convID: spareID}},
		},
	}
	var cache agySessionCache
	cache.open(home, spares)
	cache.entries["key"] = agySessionEntry{ID: keptID, Expires: now.Add(time.Hour)}

	orphans, logsRemoved := cache.sweepHome(now, map[string]bool{parkedID: true})
	if orphans != 1 || logsRemoved != 1 {
		t.Fatalf("sweepHome removed orphans=%d logs=%d, want 1 and 1", orphans, logsRemoved)
	}
	if _, err := os.Stat(filepath.Join(convDir, staleOrphan+".db")); !os.IsNotExist(err) {
		t.Fatal("stale orphan db should be removed")
	}
	for _, survive := range []string{freshWalOrphan, keptID, parkedID, spareID} {
		if _, err := os.Stat(filepath.Join(convDir, survive+".db")); err != nil {
			t.Fatalf("expected %s to survive sweepHome: %v", survive, err)
		}
	}
	if _, err := os.Stat(oldLog); !os.IsNotExist(err) {
		t.Fatal("old log should be removed")
	}
	if _, err := os.Stat(newLog); err != nil {
		t.Fatalf("fresh log should survive: %v", err)
	}
}

func TestAgyConversationIgnoredMCPReadyAndSafeMCPCleanup(t *testing.T) {
	// 1. P1 #1: Detect "Conversation <id> not found" vs "Resuming conversation <id>".
	home := t.TempDir()
	_ = os.MkdirAll(logDir(home), 0o700)
	logs := snapshotAgyLogs(home)
	convID := "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
	_ = os.WriteFile(filepath.Join(logDir(home), "cli-1.log"), []byte(
		"workspaceDirs=[/tmp/ws-resume1]\nW1225 01:00:00.000 1 a.go:1] Conversation "+convID+" not found, ignoring --conversation flag\n",
	), 0o600)
	if known, resumed := agyConversationResumed(home, "/tmp/ws-resume1", convID, logs); !known || resumed {
		t.Fatalf("expected (true, false) for ignored conversation, got (%v, %v)", known, resumed)
	}
	_ = os.WriteFile(filepath.Join(logDir(home), "cli-2.log"), []byte(
		"workspaceDirs=[/tmp/ws-resume2]\nI1225 01:00:01.000 1 a.go:1] Resuming conversation "+convID+"\n",
	), 0o600)
	if known, resumed := agyConversationResumed(home, "/tmp/ws-resume2", convID, logs); !known || !resumed {
		t.Fatalf("expected (true, true) for resumed conversation, got (%v, %v)", known, resumed)
	}

	// 2. P1 #2: waitForPrompt waits for MCP tools/list (fails 503 if never listed, unblocks once listed).
	t.Setenv("AGY_TUI_EXPERIMENTS_MS", "150")
	homeMCP := t.TempDir()
	_ = os.MkdirAll(logDir(homeMCP), 0o700)
	logsMCP := snapshotAgyLogs(homeMCP)
	_ = os.WriteFile(filepath.Join(logDir(homeMCP), "cli.log"), []byte(
		"workspaceDirs=[/tmp/ws-mcp]\nI1225 01:00:00.000 1 exp.go:1] Experiments refreshed after login\n",
	), 0o600)

	srv1, err := newAgyMCPServer([]agyMCPTool{{OrigName: "bash", ShortName: "bash", InputSchema: json.RawMessage(`{"type":"object"}`)}})
	if err != nil {
		t.Fatal(err)
	}
	defer srv1.Close()
	ctx1, cancel1 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel1()
	term1 := &agyLiveTerminal{
		workDir:    "/tmp/ws-mcp",
		mcpSrv:     srv1,
		exitedCh:   make(chan error, 1),
		screenMu:   &sync.Mutex{},
		screenBuf:  &strings.Builder{},
		redraw:     make(chan struct{}, 1),
		logsBefore: logsMCP,
		bootDone:   make(chan struct{}),
		cancelBoot: cancel1,
	}
	term1.screenBuf.WriteString("agy\n────\n> \n────\n  " + readyMarker + "\n")
	term1.waitForPrompt(ctx1, homeMCP, true, false)
	if term1.bootScreenErr == nil || term1.bootScreenErr.Status != http.StatusServiceUnavailable || term1.bootScreenErr.ErrCode != "agy_mcp_not_ready" {
		t.Fatalf("expected 503 agy_mcp_not_ready when tools/list never arrived, got %+v", term1.bootScreenErr)
	}

	// Now issue tools/list on a fresh MCP server and confirm waitForPrompt succeeds immediately.
	srv2, err := newAgyMCPServer([]agyMCPTool{{OrigName: "bash", ShortName: "bash", InputSchema: json.RawMessage(`{"type":"object"}`)}})
	if err != nil {
		t.Fatal(err)
	}
	defer srv2.Close()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()
	term2 := &agyLiveTerminal{
		workDir:    "/tmp/ws-mcp",
		mcpSrv:     srv2,
		exitedCh:   make(chan error, 1),
		screenMu:   &sync.Mutex{},
		screenBuf:  &strings.Builder{},
		redraw:     make(chan struct{}, 1),
		logsBefore: logsMCP,
		bootDone:   make(chan struct{}),
		cancelBoot: cancel2,
	}
	term2.screenBuf.WriteString("agy\n────\n> \n────\n  " + readyMarker + "\n")
	go func() {
		time.Sleep(30 * time.Millisecond)
		resp, postErr := http.Post(srv2.url, "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
		if postErr == nil {
			_ = resp.Body.Close()
		}
	}()
	term2.waitForPrompt(ctx2, homeMCP, true, false)
	if term2.bootErr != nil || term2.bootScreenErr != nil {
		t.Fatalf("expected waitForPrompt to succeed once tools/list arrived, got err=%v se=%+v", term2.bootErr, term2.bootScreenErr)
	}

	// 3. P1 #3: mcp_config.json null / corrupt / custom entries must never panic or be clobbered.
	cfgHome := t.TempDir()
	cfgPath := filepath.Join(cfgHome, ".gemini", "config", "mcp_config.json")
	if err := os.MkdirAll(filepath.Dir(cfgPath), 0o700); err != nil {
		t.Fatal(err)
	}
	// Case A: literal "null" must not panic on cleanup or write.
	_ = os.WriteFile(cfgPath, []byte("null"), 0o600)
	cleanStaleManagedMCPConfig(cfgHome)
	if raw, _ := os.ReadFile(cfgPath); string(raw) != "null" {
		t.Fatalf("cleanStaleManagedMCPConfig should leave null file untouched, got %q", raw)
	}
	if err := writeHomeMCPConfig(cfgHome, "http://127.0.0.1:12345/mcp", nil); err != nil {
		t.Fatalf("writeHomeMCPConfig on null file failed: %v", err)
	}

	// Case B: corrupt JSON must not be overwritten on cleanup.
	_ = os.WriteFile(cfgPath, []byte("{corrupt"), 0o600)
	cleanStaleManagedMCPConfig(cfgHome)
	if raw, _ := os.ReadFile(cfgPath); string(raw) != "{corrupt" {
		t.Fatalf("cleanStaleManagedMCPConfig overwrote corrupt file: %q", raw)
	}

	// Case C: custom user-defined tools/magpie preserved; only stale loopback 127.0.0.1 entry removed.
	customCfg := `{"mcpServers":{"tools":{"command":"my-custom-tools"},"magpie":{"serverUrl":"https://custom.example/mcp"},"keep":{"command":"x"}}}`
	_ = os.WriteFile(cfgPath, []byte(customCfg), 0o600)
	cleanStaleManagedMCPConfig(cfgHome)
	if raw, _ := os.ReadFile(cfgPath); string(raw) != customCfg {
		t.Fatalf("cleanStaleManagedMCPConfig clobbered custom servers: %q", raw)
	}

	staleCfg := `{"mcpServers":{"tools":{"serverUrl":"http://127.0.0.1:54321/mcp"},"keep":{"command":"x"}}}`
	_ = os.WriteFile(cfgPath, []byte(staleCfg), 0o600)
	cleanStaleManagedMCPConfig(cfgHome)
	after, _ := os.ReadFile(cfgPath)
	if strings.Contains(string(after), "54321") || !strings.Contains(string(after), `"keep"`) {
		t.Fatalf("expected only stale loopback tools entry removed, got %s", after)
	}
}
