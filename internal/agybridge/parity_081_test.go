package agybridge

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/apiary-dev/apiary/internal/provider"
)

func liveTestDB(t *testing.T, text string, status int) string {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "conv.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE steps (idx INTEGER,step_type INTEGER,status INTEGER,step_payload BLOB)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO steps VALUES(1,15,?,?)`, status, EncodePlannerPayload(text, "")); err != nil {
		t.Fatal(err)
	}
	return dbPath
}

func TestUnifiedCredentialTracks(t *testing.T) {
	home := t.TempDir()
	file := TokenFilePath(home)
	legacyRaw := []byte(`{"id_token_email":"a@example.org","token":{"refresh_token":"ok"}}`)
	if err := ImportOAuthToken(home, legacyRaw); err != nil {
		t.Fatal(err)
	}
	jwt := "x." + base64.RawURLEncoding.EncodeToString([]byte(`{"email":"b@example.org"}`)) + ".x"
	unified := []byte(fmt.Sprintf(`{"unified":true,"id_token":"%s","token":{"expiry":"2099-01-01T00:00:00Z"}}`, jwt))
	for _, variant := range []string{string(unified), "go-keyring-base64:" + base64.StdEncoding.EncodeToString(unified), "go-keyring-encoded:" + hex.EncodeToString(unified)} {
		if err := ImportOAuthToken(home, []byte(variant)); err != nil {
			t.Fatal(err)
		}
		if ExtractEmailFromHome(home) != "b@example.org" || !agyCannotRenew(home) || !CredentialsRecentlyUpdated(home, time.Minute) {
			t.Fatal("wrong active slot")
		}
		// Importing unified credentials must remove the stale legacy slot so a Hive cannot fall back to an older identity.
		if _, err := os.Stat(file); !os.IsNotExist(err) {
			t.Fatalf("expected stale legacy slot removed on unified import, got err=%v", err)
		}
		dir := usageOnlyDir(home, t.TempDir(), time.Now())
		for _, suffix := range []string{"-unified", "-unified-session"} {
			if src, err := os.Readlink(filepath.Join(dir, "antigravity-cli", filepath.Base(file)+suffix)); err != nil || src != file+suffix {
				t.Fatalf("usage slot %q: %s, %v", suffix, src, err)
			}
		}
	}
	// Importing legacy credentials must likewise remove the stale unified slot and marker.
	if err := ImportOAuthToken(home, legacyRaw); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(file + "-unified"); !os.IsNotExist(err) {
		t.Fatalf("expected stale unified slot removed on legacy import, got err=%v", err)
	}
	// Simulate an agy home directory that externally contains both slots to verify slot selection & fallback.
	if err := writePrivateFile(file+"-unified", unified); err != nil {
		t.Fatal(err)
	}
	if err := writePrivateFile(file+"-unified-session", nil); err != nil {
		t.Fatal(err)
	}
	dir := usageOnlyDir(home, t.TempDir(), time.Now())
	for _, suffix := range []string{"", "-unified", "-unified-session"} {
		if src, err := os.Readlink(filepath.Join(dir, "antigravity-cli", filepath.Base(file)+suffix)); err != nil || src != file+suffix {
			t.Fatalf("dual-slot usage %q: %s, %v", suffix, src, err)
		}
	}
	if err := os.Remove(file + "-unified-session"); err != nil {
		t.Fatal(err)
	}
	if ExtractEmailFromHome(home) != "a@example.org" || agyCannotRenew(home) {
		t.Fatal("legacy not selected")
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if ExtractEmailFromHome(home) != "b@example.org" {
		t.Fatal("missing slot fallback failed")
	}
	if err := os.Mkdir(file, 0700); err != nil {
		t.Fatal(err)
	}
	if _, err := readToken(home); err == nil {
		t.Fatal("unreadable primary selected the other identity")
	}
	if err := ClearCredentials(home); err != nil {
		t.Fatal(err)
	}
	if _, err := readToken(home); !os.IsNotExist(err) {
		t.Fatalf("sign-out: %v", err)
	}
	env := strings.Join(AgyEnv(home, []string{"AGY_CLI_FORCE_FILE_TOKEN_STORAGE=0", "MAGPIE_TOKEN=x"}), "\n")
	if strings.Count(env, "AGY_CLI_FORCE_FILE_TOKEN_STORAGE=") != 1 || !strings.Contains(env, "AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1") || strings.Contains(env, "MAGPIE_") {
		t.Fatal("unexpected agy env")
	}
}

func TestACPEligibilityOnly(t *testing.T) {
	for _, tt := range []struct {
		refusal, tier string
		probe, accept bool
	}{
		{"Error: Eligibility check failed: not eligible", "paid", true, true},
		{"Error: Eligibility check failed: not eligible", " ", true, false},
		{"Authentication expired. Please log back in", "paid", false, false},
		{"Eligibility check failed: Verify your account to continue.", "paid", false, false},
	} {
		home := t.TempDir()
		bin := filepath.Join(home, "agy")
		script := `#!/bin/sh
if [ "$1" != acp ]; then echo '` + tt.refusal + `' >&2; exit 1; fi
[ "$AGY_CLI_FORCE_FILE_TOKEN_STORAGE" = 1 ] || exit 2
read -r req
echo '{"id":1,"result":{"agentCapabilities":{"loadSession":true,"sessionCapabilities":{"close":{}}}}}'
read -r req
echo '{"id":2,"result":{"sessionId":"x","_meta":{"antigravity":{"tier":{"id":"` + tt.tier + `"}}},"configOptions":[{"category":"model","options":[{"options":[{"value":"gemini-4-neon-low"}]}]}],"models":{"availableModels":[{"modelId":"gemini-4-neon-high"},{"id":"gemini-4-neon-low"}]}}}'
read -r req
echo "$req" > "$HOME/probe"
echo '{"id":3,"result":{}}'
`
		if err := os.WriteFile(bin, []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
		h := NewWorkerHandler(Config{HomeDir: home, AgyBin: bin})
		defer h.Close()
		models, err := h.fetchModels(t.Context(), true)
		b, _ := os.ReadFile(filepath.Join(home, "probe"))
		if strings.Contains(string(b), "session/close") != tt.probe || (err == nil) != tt.accept {
			t.Fatalf("%+v probe=%s models=%v err=%v", tt, b, models, err)
		}
		if tt.accept && (len(models) != 1 || models[0].ID != "gemini-4-neon" || models[0].ContextLength != 1048576) {
			t.Fatal(models)
		}
	}
	if provider.AgyContextLength("agy/Gemini-4-Neon-XHigh") != 1048576 || provider.AgyContextLength("gemini-4-carbon") != 1048576 {
		t.Fatal("context length")
	}
	t.Setenv("AGY_CLI_AUTO_COMPACT_OVERRIDE", "")
	if provider.AgyContextLength("agy/Gemini-4-Neon-XHigh") != 524288 {
		t.Fatal("context length with empty compact override")
	}
}

func TestStartupBannerAndNoticeStatus(t *testing.T) {
	raw := "⚠ Eligibility Check\n ⎿ Eligibility check failed: Your current account is not eligible for Antigravity\n────\n>\n────\n ? for shortcuts"
	se := detectAgyScreenNotice(raw)
	var check eligibilityCheck
	now := time.Now()
	if se == nil || !check.pending(raw, se, now) || !check.pending(raw, se, now.Add(7*time.Second)) || check.pending(raw, se, now.Add(8*time.Second)) {
		t.Fatalf("grace: %+v", se)
	}
	if check.pending(readyMarker, nil, now) || !check.since.IsZero() {
		t.Fatal("cleared overlay")
	}
	modal := "Auto is now the default agent mode"
	if !startupNotice(modal) || startupNotice(modal+readyMarker) || startupNotice(modal+busyMarker) {
		t.Fatal("wrong startup overlay")
	}
	for _, tc := range []struct {
		text        string
		code, reset int
	}{
		{"Usage limit reached. Resets in 2h15m.", 429, 8100},
		{"24-hour usage limit reached. Resets in 6d2h.", 429, 525600},
		{"7-day usage limit reached. Resets in 1d.", 429, 86400},
		{"1-month premium third-party model usage limit reached. Resets in 7d.", 429, 604800},
		{"24-hour usage limit reached. Resets in 6d2h.\nError ID: abc\nand then the model went on", 0, 0},
		{"Quota limit reached. Upgrade to a Google AI plan for higher usage limits.", 429, 0},
		{"5-hour usage limit reached. Resets in 4h10m.", 429, 15000},
		{"agent executor error: generating and executing: RESOURCE_EXHAUSTED (code 429): Your quota will reset after 1h5m.", 429, 3900},
		{"agent executor error: generating and executing: UNAVAILABLE (code 503): No capacity available", 503, 0},
		{"agent executor error: generating and executing: INVALID_ARGUMENT (code 400): failed", 400, 0},
		{"agent executor error: quota", 0, 0},
		{"5-hours of work left before the usage limit reached", 0, 0},
	} {
		got := detectAgyScreenNotice("⚠ " + tc.text + "\n────")
		if got == nil && tc.code != 0 || got != nil && (got.Status != tc.code || got.RetryAfterSeconds != tc.reset) {
			t.Fatalf("%s: %+v", tc.text, got)
		}
	}
	err := detectAgyScreenNotice("⚠ Eligibility Check\n ⎿ Eligibility check failed: Verify your account to continue.\n https://accounts.google.com/\ncheck?x=1\n────")
	if err == nil || err.Status != 403 || !strings.Contains(err.Message, "https://accounts.google.com/check?x=1") {
		t.Fatalf("lost link %+v", err)
	}
}

func TestStartupOverlayPTY(t *testing.T) {
	for _, tt := range []struct {
		redraw string
		status int
	}{
		{"printf '\\033[2J\\033[H? for shortcuts\\n'; sleep 2", 0},
		{"exit 1", 403},
	} {
		home := t.TempDir()
		bin := filepath.Join(home, "agy")
		script := `#!/bin/sh
case "$1" in --help|--version) exit 0;; esac
stty raw -echo
printf 'Auto is now the default agent mode\r\n'
dd bs=1 count=1 of="$HOME/key" 2>/dev/null
printf '\033[2J\033[H⚠ Eligibility Check\r\n ⎿ Eligibility check failed: not eligible\r\n────\r\n>\r\n────\r\n ? for shortcuts'
sleep .18
` + tt.redraw
		if err := os.WriteFile(bin, []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
		h := NewWorkerHandler(Config{HomeDir: home, AgyBin: bin, StartWait: 2 * time.Second})
		defer h.Close()
		term, err := h.launchAgyTerminal("gemini-4-neon", "", "", nil, false)
		if err != nil {
			t.Fatal(err)
		}
		defer term.cleanup()
		<-term.bootDone
		if term.bootStatus != tt.status {
			t.Fatalf("boot %d %v: %s", term.bootStatus, term.bootErr, term.screen())
		}
		if tt.status == 0 {
			key, err := os.ReadFile(filepath.Join(term.workDir, ".turn-home", "key"))
			if err != nil || string(key) != "\x1b" {
				t.Fatalf("Esc not delivered: %q %v", key, err)
			}
		}
	}
}

func TestToolSchemaTranscriptBatch(t *testing.T) {
	var raw []any
	if err := json.Unmarshal([]byte(`[{"type":"function","function":{"name":"run_command","parameters":{"type":"OBJECT","properties":{"cmd":{"type":"STRING"},"explanation":{"type":"STRING"},"toolAction":{"type":"STRING"},"waitForPreviousTools":{"type":"BOOLEAN"}},"required":["cmd","toolSummary"]}}}]`), &raw); err != nil {
		t.Fatal(err)
	}
	tools, err := parseOpenAIToolsWithChoice(raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	schema := string(tools[0].InputSchema)
	if !strings.Contains(schema, `"toolSummary":{"type":"string"}`) || !strings.Contains(schema, `"required":["cmd"]`) || strings.Contains(schema, "STRING") {
		t.Fatal(schema)
	}
	if ShortToolName(strings.Repeat("a", 54)) != strings.Repeat("a", 54) || len(ShortToolName(strings.Repeat("b", 80))) != 54 {
		t.Fatal("MCP room")
	}
	srv, err := newAgyMCPServer(tools)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	if got := srv.restoreArgs("run_command", `{"toolSummary":""}`, nil); !strings.Contains(got, "Run command") {
		t.Fatal(got)
	}
	home := t.TempDir()
	db := liveTestDB(t, "first", 3)
	file := transcriptFile(home, db)
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		t.Fatal(err)
	}
	row := `{"type":"PLANNER_RESPONSE","status":"DONE","step_index":1,"tool_calls":[{"name":"mcp_magpie_run_command","args":{"cmd":"a","explanation":"a real","toolAction":"xyz","waitForPreviousTools":false,"toolSummary":"summary a"}},{"name":"mcp_tools_run_command","args":{"cmd":"b","toolSummary":"summary b"}}]}`
	if err := os.WriteFile(file, []byte(row), 0600); err != nil {
		t.Fatal(err)
	}
	c1 := &agyPendingCall{OrigName: "run_command", Arguments: `{"cmd":"a"}`}
	c2 := &agyPendingCall{OrigName: "run_command", Arguments: `{"cmd":"b"}`}
	for _, parallel := range []bool{true, false} {
		c1.Arguments = `{"cmd":"a"}`
		c2.Arguments = `{"cmd":"b"}`
		p := &parkedAgyTurn{parallelTools: parallel, mcpSrv: srv}
		if parallel {
			srv.parkCh <- c1
		}
		got := p.collectCalls(t.Context(), home, func() string { return db }, c2, 4)
		if !parallel {
			if len(got) != 1 || !p.holding() {
				t.Fatal("serial calls not retained")
			}
			p.stepBase = 1
			got = append(got, p.collectCalls(t.Context(), home, func() string { return db }, c1, 4)...)
		}
		if len(got) != 2 || p.holding() || !strings.Contains(got[0].Arguments, "summary b") || !strings.Contains(got[1].Arguments, "summary a") || !strings.Contains(got[1].Arguments, `"waitForPreviousTools":false`) || !strings.Contains(got[1].Arguments, "a real") || !strings.Contains(got[1].Arguments, "xyz") {
			t.Fatalf("%+v %+v", c1, c2)
		}
	}
}

func TestSteerBudgetImagesAndSerialDelivery(t *testing.T) {
	call := &agyPendingCall{OrigName: "read", CallID: "a", ResultCh: make(chan agyToolResult, 1)}
	body := strings.Repeat("文", 3413)
	for _, tt := range []struct {
		last string
		over bool
	}{{"", false}, {"x", true}} {
		r := agyIncomingToolResult{blocks: []toolBlock{{Text: body}, {Text: tt.last}}}
		reply, part := splitResult(r, call, 0)
		if (part.text != "") != tt.over || tt.over && (!strings.HasSuffix(part.text, body+"\n"+tt.last) || reply.Blocks[0] != outputFollows) {
			t.Fatal("UTF8 limit or LF accounting")
		}
	}
	payload := strings.Repeat("😀", 110000) + "tail"
	chunks := steerMessages(payload)
	if len(chunks) < 3 {
		t.Fatal("not split")
	}
	for i, s := range chunks {
		if len(s) > maxPasteBytes || !utf8.ValidString(s) {
			t.Fatalf("invalid piece %d", i)
		}
		chunks[i] = strings.TrimSuffix(strings.TrimPrefix(s, continuesFrom), agySeedGoesOn)
	}
	if strings.Join(chunks, "") != payload {
		t.Fatal("lost bytes")
	}
	var req chatReq
	if err := json.Unmarshal([]byte(`{"messages":[{"role":"tool","tool_call_id":"a","content":[{"type":"text","text":"result"},{"type":"image_url","image_url":{"url":"data:image/png;base64,YWJj"}}]},{"role":"user","content":"now what?"}]}`), &req); err != nil {
		t.Fatal(err)
	}
	res := extractTrailingToolResults(req)
	reply, part := splitResult(res[0], call, 2)
	if len(part.media) != 1 || !strings.HasSuffix(part.text, "[Image 3]") || strings.Join(reply.Blocks, "|") != "result|"+imageFollows+"|[User message after the tool result]|now what?" {
		t.Fatalf("%+v %+v", reply, part)
	}
	p := &parkedAgyTurn{pendingCalls: map[string]*agyPendingCall{"a": call}, pendingOrder: []*agyPendingCall{call}, remaining: []transcriptCall{{Name: "other"}}}
	if !p.deliver(t.Context(), t.TempDir(), res, map[string]string{"a": "a"}) || len(p.held) != 1 {
		t.Fatal("serial result not held")
	}
	if got := <-call.ResultCh; got.Blocks[1] != imageFollows {
		t.Fatal(got)
	}
	call.CallID = "b"
	p.pendingOrder = []*agyPendingCall{call}
	p.pendingCalls = map[string]*agyPendingCall{"b": call}
	p.remaining = nil
	if p.deliver(t.Context(), t.TempDir(), []agyIncomingToolResult{{CallID: "b", Content: "ok"}}, map[string]string{"b": "b"}) || len(call.ResultCh) > 0 {
		t.Fatal("unconfirmed steer must replay before sending last MCP result")
	}
}

func TestSteerPTYConfirmation(t *testing.T) {
	// Pipe the actual bracketed pastes and emulate the PTY's redraws.
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	term := &agyLiveTerminal{ptmx: w, screenMu: &sync.Mutex{}, screenBuf: &strings.Builder{}, redraw: make(chan struct{}, 1)}
	term.alive.Store(true)
	draw := func(s string) {
		term.screenMu.Lock()
		term.screenBuf.Reset()
		term.screenBuf.WriteString(s)
		term.screenMu.Unlock()
		select {
		case term.redraw <- struct{}{}:
		default:
		}
	}
	draw(busyMarker)
	call := &agyPendingCall{OrigName: "read", CallID: "a", ResultCh: make(chan agyToolResult, 1)}
	p := &parkedAgyTurn{term: term, ptmx: w, pendingOrder: []*agyPendingCall{call}, pendingCalls: map[string]*agyPendingCall{"a": call}}
	body := strings.Repeat("A", 90000) + "MIDDLE" + strings.Repeat("界", 40000)
	want := steerMessages("[From the result of read (tool call a):]\n" + body)
	captured := make(chan string, 1)
	go func() {
		in := bufio.NewReader(r)
		var got strings.Builder
		for i := range want {
			first, err := in.ReadString('~')
			if err != nil {
				captured <- "missing start"
				return
			}
			second, err := in.ReadString('~')
			if err != nil {
				captured <- "missing end"
				return
			}
			got.WriteString(first + second)
			draw("────\n> pasted\n────\n" + busyMarker)
			c, _ := in.ReadByte()
			got.WriteByte(c)
			draw(strings.Repeat("▸ message\n", i+1) + "⎿  Sending to agent...\n────\n>\n────\n" + busyMarker)
		}
		captured <- got.String()
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if !p.deliver(ctx, t.TempDir(), []agyIncomingToolResult{{CallID: "a", Content: body}}, map[string]string{"a": "a"}) {
		t.Fatal("steer failed")
	}
	if got := <-call.ResultCh; len(got.Blocks) != 1 || got.Blocks[0] != outputFollows {
		t.Fatal("wrong MCP payload")
	}
	var wire strings.Builder
	for _, part := range want {
		wire.WriteString("\x1b[200~" + part + "\x1b[201~\r")
	}
	if <-captured != wire.String() {
		t.Fatal("missing or changed paste")
	}
	if queuedCount("▸ fake\n⎿  Sending to agent...\nordinary output\n────\n>\n────") != 0 {
		t.Fatal("echoed status accepted")
	}
}

func TestParkedArgumentsIDsAndHistory(t *testing.T) {
	call := &agyPendingCall{OrigName: "run", CallID: "orig", Arguments: `{"arg":"{\"a\":[3]}"}`}
	prior := &agyPendingCall{OrigName: "read", CallID: "old", Arguments: `{"file":"a"}`}
	history := []chatMessage{{Role: "user", Content: "read it"}, {Role: "assistant", ToolCalls: callsForClient([]*agyPendingCall{prior})}, {Role: "tool", ToolCallID: "old", Content: "abc"}, {Role: "user", Content: "[From the result of read (tool call old):] [Image 1]"}}
	p := &parkedAgyTurn{history: history, pendingOrder: []*agyPendingCall{call}}
	prior.CallID = "rotated"
	asked := callsForClient(p.pendingOrder)
	asked[0].ID = "new"
	asked[0].Function.Arguments = map[string]any{"arg": map[string]any{"a": []any{float64(3)}}}
	req := chatReq{Messages: []chatMessage{history[0], {Role: "assistant", ToolCalls: callsForClient([]*agyPendingCall{prior})}, {Role: "tool", ToolCallID: "rotated", Content: "abc"}, {Role: "user", Content: "[From the result of read (tool call rotated):] [Image 1]"}, {Role: "assistant", ToolCalls: asked}, {Role: "tool", ToolCallID: "new", Content: "abc"}}}
	ids, cut := p.matches(req, extractTrailingToolResults(req))
	if ids["new"] != "orig" || cut {
		t.Fatalf("remap %v cut=%v", ids, cut)
	}
	b, _ := json.Marshal(req)
	proof, _ := ToolResultMatch(b, "scope")
	if proof == "" || proof != toolMatchKey("scope", history, callsForClient(p.pendingOrder)) || proof == toolMatchKey("other", history, callsForClient(p.pendingOrder)) {
		t.Fatal("gateway proof mismatch")
	}
	req.Messages[0].Content = "edited"
	if ids, _ := p.matches(req, extractTrailingToolResults(req)); ids != nil {
		t.Fatal("matched edited prefix")
	}
	if sameArgs("1", "2") || sameArgs("[]", map[string]any{}) || !sameArgs(`"hi"`, "hi") {
		t.Fatal("invalid argument equivalence")
	}
	req.Messages = []chatMessage{{Role: "assistant", ToolCalls: callsForClient(p.pendingOrder)}, {Role: "tool", ToolCallID: "orig", Content: "done"}}
	if ids, _ := p.matches(req, extractTrailingToolResults(req)); ids != nil {
		t.Fatal("compacted history without held calls must replay")
	}
	p.remaining = []transcriptCall{{Name: "pending"}}
	if ids, cut := p.matches(req, extractTrailingToolResults(req)); ids == nil || !cut {
		t.Fatal("cut while still holding generation")
	}
	if got := buildTranscriptPrompt(req); !strings.Contains(got, "called run") || !strings.Contains(got, "done") {
		t.Fatal(got)
	}
}

func TestSessionRestartAndLentSnapshot(t *testing.T) {
	home := t.TempDir()
	id, err := WriteSeededConversation(home, t.TempDir(), []agySeedStep{{Role: "user", Text: "hello"}, {Role: "model", Text: "first"}})
	if err != nil {
		t.Fatal(err)
	}
	db := ConversationDBPath(home, id)
	marker := filepath.Join(brainDir(home, id), "marker")
	if err := os.WriteFile(marker, []byte("before"), 0600); err != nil {
		t.Fatal(err)
	}
	k1, k2 := strings.Repeat("a", 64), strings.Repeat("b", 64)
	var initial, restarted, restored agySessionCache
	initial.open(home, nil)
	initial.PutWithWorkDir(k1, id, "workspace", time.Now())
	restarted.open(home, nil)
	if got, work, ok := restarted.checkout(t.Context(), k1, home, time.Now()); !ok || got != id || work != "workspace" {
		t.Fatal("restart failed")
	}
	if _, _, ok := restarted.checkout(t.Context(), k1, home, time.Now()); ok {
		t.Fatal("double claim")
	}
	if err := os.WriteFile(marker, []byte("after"), 0600); err != nil {
		t.Fatal(err)
	}
	conn, err := sql.Open("sqlite", db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec("DELETE FROM steps"); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	restarted.Put(k2, id, time.Now())
	restarted.release(id)
	restored.open(home, nil)
	if got, _, ok := restored.checkout(t.Context(), k1, home, time.Now()); !ok || got != id {
		t.Fatal("lent checkpoint missing")
	}
	restored.release(id)
	if data, _ := os.ReadFile(marker); string(data) != "before" {
		t.Fatal("brain not restored")
	}
	if step, ok := LastStepIndex(db); !ok || step < 1 {
		t.Fatalf("store not restored: %d %t", step, ok)
	}
	if _, _, ok := restored.checkout(t.Context(), k2, home, time.Now()); ok {
		t.Fatal("later branch should be invalidated")
	}
}

func TestProgressStatusAndCancellation(t *testing.T) {
	home := t.TempDir()
	h := NewWorkerHandler(Config{HomeDir: home, IdleTimeout: 350 * time.Millisecond, StreamIdleTimeout: 320 * time.Millisecond, Keepalive: 120 * time.Millisecond})
	defer h.Close()
	p := &parkedAgyTurn{exitedCh: make(chan error, 1), dbPath: liveTestDB(t, "part", 8), baseKnown: true}
	rec := httptest.NewRecorder()
	h.driveTurnLoop(t.Context(), rec, "model", true, p)
	s := rec.Body.String()
	for _, want := range []string{`"content":"part"`, ": working", `"status":504`, `"code":"agy_stream_idle_timeout"`, "data: [DONE]"} {
		if !strings.Contains(s, want) {
			t.Fatalf("missing %s: %s", want, s)
		}
	}
	if strings.Contains(s, `"delta":{}`) || strings.Contains(s, `"finish_reason":"stop"`) {
		t.Fatal("false stop")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	rec = httptest.NewRecorder()
	h.driveTurnLoop(ctx, rec, "model", false, &parkedAgyTurn{})
	if rec.Code != 504 || !strings.Contains(rec.Body.String(), "agy_turn_timeout") {
		t.Fatal(rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	h.driveTurnLoop(t.Context(), rec, "model", false, &parkedAgyTurn{})
	if rec.Code != 504 || !strings.Contains(rec.Body.String(), "agy_idle_timeout") {
		t.Fatal(rec.Code, rec.Body.String())
	}
	ctx, cancel = context.WithCancel(t.Context())
	cancel()
	p = &parkedAgyTurn{}
	rec = httptest.NewRecorder()
	h.driveTurnLoop(ctx, rec, "model", true, p)
	if !p.closed || rec.Body.Len() != 0 {
		t.Fatal("cancel failed")
	}
}

func TestProgressBytesAndRetries(t *testing.T) {
	dbPath := liveTestDB(t, "first", 3)
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	payload := appendProtoBytes(EncodePlannerPayload("second", "thought"), 22, []byte(strings.Repeat("x", 1299)))
	if _, err = db.Exec("INSERT INTO steps VALUES(2,15,8,?)", payload); err != nil {
		t.Fatal(err)
	}
	step, err := ReadLiveReply(dbPath, -1)
	if err != nil || step == nil || step.Text != "first\n\nsecond" || !strings.Contains(step.Thinking, "trying again") || step.PayloadBytes < 1300 {
		t.Fatalf("%+v %v", step, err)
	}
	now := time.Now()
	var progress turnProgress
	progress.observe(step, now)
	cfg := Config{}
	cfg.normalize()
	for i := 1; i <= 5; i++ {
		step.PayloadBytes += 10000
		next := now.Add(time.Duration(i) * 90 * time.Second)
		progress.observe(step, next)
		if progress.timeout(cfg, next, time.Time{}) != nil {
			t.Fatal("argument bytes were ignored")
		}
	}
	after, err := ReadLiveReplyWithCursors(dbPath, 1, -1)
	if err != nil || after.Text != "second" || after.Thinking != "thought" {
		t.Fatalf("crossed tool cursor %+v %v", after, err)
	}
}

func TestPostToolIsolationAndRuntimeError(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, ".gemini", "antigravity-cli", "log")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, "cli.log"), []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	old := "workspace-one\nAuthentication expired. Please log back in\nattempt 2 failed RESOURCE_EXHAUSTED\n"
	write(old)
	turn := &parkedAgyTurn{workDir: "/tmp/workspace-one", term: &agyLiveTerminal{}, screenMu: &sync.Mutex{}, screenBuf: &strings.Builder{}}
	turn.screenBuf.WriteString("⚠ Usage limit reached. Resets in 2h\n────")
	turn.markStart(home)
	if se := turn.failure(home, turn.screen(), false); se != nil {
		t.Fatalf("stale failure %+v", se)
	}
	write(old + "RESOURCE_EXHAUSTED (code 429): Your quota will reset after 1h5m")
	if se := turn.failure(home, "⚠ agent executor error: model stream error\nOutput retries exhausted after 4 attempts", true); se == nil || se.Status != 429 || se.RetryAfterSeconds != 3900 {
		t.Fatalf("log fallback: %+v", se)
	}
	h := NewWorkerHandler(Config{HomeDir: home})
	defer h.Close()
	for _, notice := range []string{"", "⚠ Usage limit reached. Resets in 30m."} {
		p := &parkedAgyTurn{dbPath: liveTestDB(t, "partial", 8), baseKnown: true, exitedCh: make(chan error, 1), screenMu: &sync.Mutex{}, screenBuf: &strings.Builder{}}
		p.screenBuf.WriteString(notice)
		p.exitedCh <- io.EOF
		rec := httptest.NewRecorder()
		h.driveTurnLoop(t.Context(), rec, "model", true, p)
		if notice != "" {
			if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"status":429`) || !strings.Contains(rec.Body.String(), `"resets_in_seconds":1800`) || !strings.HasSuffix(rec.Body.String(), "data: [DONE]\n\n") {
				t.Fatal(rec.Code, rec.Body.String())
			}
		} else if s := rec.Body.String(); !strings.Contains(s, `"status":502`) || strings.Contains(s, `"finish_reason":"stop"`) {
			t.Fatal(s)
		}
	}
}

func TestLogOwnershipAndPartialHeaders(t *testing.T) {
	home := t.TempDir()
	logs := snapshotAgyLogs(home)
	if err := os.MkdirAll(logDir(home), 0700); err != nil {
		t.Fatal(err)
	}
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(logDir(home), name+".log"), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	ws := "/tmp/turn-1"
	write("other", "workspaceDirs=[/tmp/turn-11]\n"+ws+"\nExperiments refreshed after login\n")
	write("ours", "workspaceDirs=[/tmp/turn-")
	if agyExperimentsReady(home, ws, logs) || readAgyTurnLogs(home, ws, logs) != "" {
		t.Fatal("foreign workspace log")
	}
	header := "workspaceDirs=[/tmp/turn-1]\nI Experiments refreshed after login\n"
	write("ours", header)
	offsets := snapshotAgyLogOffsets(home, ws, logs)
	if !agyExperimentsReady(home, ws, logs) || !agyExperimentsReady(home, ws, logs) {
		t.Fatal("missed refreshed experiments")
	}
	write("ours", header+"new turn")
	if got := readAgyLogDelta(home, ws, logs, offsets); got != "new turn" {
		t.Fatal(got)
	}
}

func TestSignedOutAndCredentialReplacement(t *testing.T) {
	home := t.TempDir()
	h := NewWorkerHandler(Config{HomeDir: home, AgyBin: filepath.Join(home, "no-cli")})
	defer h.Close()
	for _, fn := range []func(http.ResponseWriter, *http.Request){h.handleChatCompletions, h.handleUsage} {
		w := httptest.NewRecorder()
		fn(w, httptest.NewRequest("POST", "/", strings.NewReader("{}")))
		if w.Code != 401 || !strings.Contains(w.Body.String(), "agy_auth_failed") {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	first := []byte(`{"id_token_email":"first@example.org"}`)
	if err := ImportOAuthToken(home, first); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sessionIndexPath(home), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ImportOAuthToken(home, first); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sessionIndexPath(home)); err != nil {
		t.Fatal(err)
	}
	if err := ImportOAuthToken(home, []byte(`{"unified":true,"id_token_email":"second@example.org"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(sessionIndexPath(home)); !os.IsNotExist(err) {
		t.Fatal("old identity kept its routes")
	}
}

func TestStrictPrefixAndParkedHandoff(t *testing.T) {
	history := func(args any, content any) []chatMessage {
		call := chatToolCall{ID: "id"}
		call.Function.Name = "read"
		call.Function.Arguments = map[string]any{"x": args}
		return []chatMessage{{Role: "user", Content: content}, {Role: "assistant", ToolCalls: []chatToolCall{call}}}
	}
	key := func(args any) string { return historyKey("scope", "m", history(args, "go"), false) }
	a, b := givenArgs(`{"id":9007199254740992}`), givenArgs(`{"id":9007199254740993}`)
	if sameArgs(a, b) || key(a) == key(b) {
		t.Fatal("large integer identifiers collided")
	}
	if key("1.0") == key("1") || key(`"{\"a\":1}"`) == key(map[string]any{"a": 1}) {
		t.Fatal("distinct tools shared cache key")
	}
	if !equalHistory(history("a", "go"), history("a", []any{map[string]any{"type": "text", "text": "go"}})) {
		t.Fatal("text block normalization")
	}
	home := t.TempDir()
	if err := ImportOAuthToken(home, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	h := NewWorkerHandler(Config{HomeDir: home, AgyBin: filepath.Join(home, "no-cli")})
	h.modelsFetched = time.Now()
	defer h.Close()
	p := &parkedAgyTurn{sessionID: "agysess_test", history: history("old", "go")[:1]}
	cs := []*agyPendingCall{{CallID: "a", OrigName: "read", Arguments: "{}"}, {CallID: "b", OrigName: "read", Arguments: "{}"}}
	if !h.parkTurn(p, cs) {
		t.Fatal("park failed")
	}
	for _, header := range []string{"X-Apiary-Live-Only", "X-Apiary-Join-Wakeup"} {
		req := httptest.NewRequest("POST", "/", strings.NewReader(`{"messages":[{"role":"tool","tool_call_id":"a","content":"partial"}]}`))
		req.Header.Set("X-Apiary-Session-Id", p.sessionID)
		req.Header.Set(header, "1")
		rec := httptest.NewRecorder()
		h.handleChatCompletions(rec, req)
		if rec.Code != 400 || rec.Header().Get("X-Apiary-Keep-Parked") != "1" || h.parked[p.sessionID] != p {
			t.Fatal(rec.Code, rec.Body.String())
		}
	}
	req := chatReq{Messages: []chatMessage{{Role: "assistant", ToolCalls: callsForClient(cs)}, {Role: "tool", ToolCallID: "a", Content: "1"}, {Role: "tool", ToolCallID: "b", Content: "2"}}}
	if got := h.claimParkedTurn(t.Context(), p.sessionID, "", "", "", req, extractTrailingToolResults(req)); got != nil || h.parked[p.sessionID] != nil || !p.closed {
		t.Fatal("superseded session leaked")
	}
}

func TestEightCallbacksAndDelayedPlanner(t *testing.T) {
	home := t.TempDir()
	db := liveTestDB(t, "old dispatch", stepStatusCompleted)
	file := transcriptFile(home, db)
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		t.Fatal(err)
	}
	srv, err := newAgyMCPServer([]agyMCPTool{{OrigName: "read", ShortName: "read"}})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	var entries []string
	var first *agyPendingCall
	for i := 0; i < 8; i++ {
		args := fmt.Sprintf(`{"x":%d}`, i)
		entries = append(entries, fmt.Sprintf(`{"name":"mcp_tools_read","args":%s}`, args))
		c := &agyPendingCall{OrigName: "read", Arguments: args}
		if i == 0 {
			first = c
		} else {
			srv.parkCh <- c
		}
	}
	body := `{"type":"PLANNER_RESPONSE","status":"DONE","step_index":1,"tool_calls":[` + strings.Join(entries, ",") + `]}`
	if err := os.WriteFile(file, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	p := &parkedAgyTurn{parallelTools: true, mcpSrv: srv, dbPath: db}
	if got := p.collectCalls(t.Context(), home, func() string { return db }, first, 8); len(got) != 8 || p.holding() {
		t.Fatalf("split batch %d", len(got))
	}
	// Simulate the same dispatch being flushed to both stores after delivery.
	p.awaitPlanner = true
	if old, err := p.currentReply(home); old != nil || err != nil || p.stepBase != 1 {
		t.Fatal("leaked old answer", old, err)
	}
	conn, err := sql.Open("sqlite", db)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Exec("INSERT INTO steps VALUES(2,15,8,?)", EncodePlannerPayload("new", "")); err != nil {
		t.Fatal(err)
	}
	if step, err := p.currentReply(home); err != nil || step == nil || step.Done || step.Text != "new" {
		t.Fatal("lost streaming step", step, err)
	}
	if _, err := conn.Exec("DELETE FROM steps WHERE idx=2"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(body+"\n"+`{"type":"PLANNER_RESPONSE","status":"DONE","step_index":2,"content":"new answer"}`), 0600); err != nil {
		t.Fatal(err)
	}
	if got := p.transcriptAnswer(home, readyMarker, &turnProgress{}); got != "new answer" {
		t.Fatal(got)
	}
}

func TestBrokenCheckpointKeepsLatest(t *testing.T) {
	home := t.TempDir()
	id, err := WriteSeededConversation(home, t.TempDir(), []agySeedStep{{Role: "user", Text: "hello"}, {Role: "model", Text: "first"}})
	if err != nil {
		t.Fatal(err)
	}
	k1, k2 := strings.Repeat("a", 64), strings.Repeat("b", 64)
	var c agySessionCache
	c.open(home, nil)
	c.Put(k1, id, time.Now())
	if _, _, ok := c.checkout(t.Context(), k1, home, time.Now()); !ok {
		t.Fatal("checkout")
	}
	c.Put(k2, id, time.Now())
	c.release(id)
	dir := filepath.Join(snapshotRoot(home), id)
	// A failed index replacement must leave the active branch untouched.
	index := sessionIndexPath(home)
	marker := filepath.Join(brainDir(home, id), "latest")
	if err := os.WriteFile(marker, []byte("latest"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(index, index+".bak"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(index, 0700); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := c.checkout(t.Context(), k1, home, time.Now()); ok {
		t.Fatal("restored without durable invalidation")
	}
	if _, err := os.Stat(marker); err != nil || c.entries[k2].ID != id || c.entries[k1].ID != id {
		t.Fatal("modified active branch before index update", err)
	}
	if err := os.Remove(index); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(index+".bak", index); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "conversation.db"), []byte("invalid database"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, ok := c.checkout(t.Context(), k1, home, time.Now()); ok {
		t.Fatal("accepted corrupt snapshot")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("orphaned snapshot")
	}
	var fresh agySessionCache
	fresh.open(home, nil)
	if _, _, ok := fresh.checkout(t.Context(), k2, home, time.Now()); !ok {
		t.Fatal("lost latest branch")
	}
	fresh.release(id)
	fresh.open(home, nil)
	fresh.saveLocked(time.Now().Add(2 * agySessionReuseTTL))
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("expired snapshot")
	}
}

func TestCompletedToolPrefixAndWorkerClose(t *testing.T) {
	home := t.TempDir()
	id, err := WriteSeededConversation(home, t.TempDir(), []agySeedStep{{Role: "user", Text: "read"}, {Role: "model", Text: "ok"}})
	if err != nil {
		t.Fatal(err)
	}
	prefix := func(value any) sessionPrefix {
		decl := chatToolCall{ID: "a"}
		decl.Function.Name = "run"
		decl.Function.Arguments = map[string]any{"p": value}
		req := chatReq{Messages: []chatMessage{{Role: "user", Content: "read"}, {Role: "assistant", ToolCalls: []chatToolCall{decl}}, {Role: "tool", ToolCallID: "a", Content: "ok"}}}
		return chatPrefix("scope", "model", req, false, "done")
	}
	var c agySessionCache
	c.open(home, nil)
	c.putPrefix(prefix(map[string]any{"private_id": 1}), id, "", time.Now())
	if b, err := os.ReadFile(sessionIndexPath(home)); err != nil || strings.Contains(string(b), "private_id") {
		t.Fatal("persisted tool arguments", err)
	}
	if _, _, ok := c.checkoutPrefix(t.Context(), prefix(`"{\"private_id\":1}"`), home, time.Now(), false); ok {
		t.Fatal("double-encoded object matched")
	}
	if got, _, ok := c.checkoutPrefix(t.Context(), prefix(`{"private_id":1}`), home, time.Now(), false); !ok || got != id {
		t.Fatal("lost equivalent tool history")
	}
	c.close()
	if err := os.Remove(sessionIndexPath(home)); err != nil {
		t.Fatal(err)
	}
	c.release(id)
	c.Put(strings.Repeat("x", 64), id, time.Now())
	if _, err := os.Stat(sessionIndexPath(home)); !os.IsNotExist(err) {
		t.Fatal("old worker recreated the index")
	}
}

func TestOnlyAccountRefusalsDisableRetry(t *testing.T) {
	for code, want := range map[string]string{"agy_forbidden": "", "agy_verification_required": "false", "agy_license_invalid": "false", "agy_account_disabled": "false", "agy_not_eligible": "false"} {
		rec := httptest.NewRecorder()
		(&agyScreenError{Status: 403, ErrCode: code}).write(rec)
		if rec.Header().Get("X-Should-Retry") != want {
			t.Fatal(code, rec.Header())
		}
	}
}

func TestSanitizePasteBlocksBracketedEscapeAndControlChars(t *testing.T) {
	// Nested \x1b[201\x1b[201~~ must not survive sanitization, nor C0/DEL/C1 CSI runes.
	payload := "ok\x1b[201\x1b[201~~\x03\x7f\u009b201~after\r\nline2"
	got := sanitizePaste(payload)
	if strings.ContainsAny(got, "\x1b\x03\x7f\u009b\r") {
		t.Fatalf("control runes survived sanitizePaste: %q", got)
	}
	if !strings.Contains(got, "ok") || !strings.Contains(got, "line2") {
		t.Fatalf("unexpected sanitized output: %q", got)
	}
	if slash := sanitizePaste("/exit"); !strings.HasPrefix(slash, " /exit") {
		t.Fatalf("leading slash command must be neutralized: %q", slash)
	}
}

func TestSweepSnapshotsReapsStaleStagingDirs(t *testing.T) {
	home := t.TempDir()
	root := snapshotRoot(home)
	if err := os.MkdirAll(root, 0700); err != nil {
		t.Fatal(err)
	}
	staleTake := filepath.Join(root, ".take-stale")
	freshStage := filepath.Join(root, ".stage-fresh")
	for _, d := range []string{staleTake, freshStage} {
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-30 * time.Minute)
	if err := os.Chtimes(staleTake, old, old); err != nil {
		t.Fatal(err)
	}
	var c agySessionCache
	c.open(home, nil)
	c.mu.Lock()
	c.sweepSnapshotsLocked()
	c.mu.Unlock()
	if _, err := os.Stat(staleTake); !os.IsNotExist(err) {
		t.Fatalf("expected stale .take-* dir removed, got err=%v", err)
	}
	if _, err := os.Stat(freshStage); err != nil {
		t.Fatalf("expected fresh .stage-* dir preserved, got err=%v", err)
	}
}

func TestBootScreenErrorPreservesRetryAfterAndNoRetry(t *testing.T) {
	rec429 := httptest.NewRecorder()
	(&agyScreenError{Status: 429, ErrCode: "agy_quota_exhausted", Message: "exhausted", RetryAfterSeconds: 180}).write(rec429)
	if rec429.Code != 429 || rec429.Header().Get("Retry-After") != "180" || !strings.Contains(rec429.Body.String(), `"type":"rate_limit_error"`) {
		t.Fatalf("expected 429 with Retry-After=180 and rate_limit_error, got code=%d hdr=%v body=%s", rec429.Code, rec429.Header(), rec429.Body.String())
	}
	rec403 := httptest.NewRecorder()
	(&agyScreenError{Status: 403, ErrCode: "agy_verification_required", Message: "verify"}).write(rec403)
	if rec403.Code != 403 || rec403.Header().Get("X-Should-Retry") != "false" || !strings.Contains(rec403.Body.String(), `"type":"permission_error"`) {
		t.Fatalf("expected 403 with X-Should-Retry=false and permission_error, got code=%d hdr=%v body=%s", rec403.Code, rec403.Header(), rec403.Body.String())
	}
	rec502 := httptest.NewRecorder()
	(&agyScreenError{Status: 502, ErrCode: "agy_exited_early", Message: "exited"}).write(rec502)
	if rec502.Code != 502 || !strings.Contains(rec502.Body.String(), `"type":"api_error"`) {
		t.Fatalf("expected 502 with api_error fallback, got code=%d body=%s", rec502.Code, rec502.Body.String())
	}
}

func TestLoginSessionCancelAfterExitDoesNotBlock(t *testing.T) {
	exited := make(chan struct{})
	close(exited)
	start := time.Now()
	waitLoginExit(exited, 2*time.Second)
	if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
		t.Fatalf("closed exited channel should return immediately, took %s", elapsed)
	}
}
