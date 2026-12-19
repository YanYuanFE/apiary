package agybridge

import (
	"bytes"
	"database/sql"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func TestMain(m *testing.M) {
	if len(os.Args) >= 2 && os.Args[1] == "--agy-tool-gate" {
		RunToolGateArgs(os.Args[2:], os.Stdin, os.Stdout)
		return
	}
	_ = os.Setenv("AGY_TUI_EXPERIMENTS_MS", "1")
	os.Exit(m.Run())
}

func TestDefaultAgentFilesAndToolShortName(t *testing.T) {
	dir := t.TempDir()
	home := t.TempDir()
	settingsJSON, err := WriteDefaultAgentFiles(dir, home, true)
	if err != nil {
		t.Fatalf("WriteDefaultAgentFiles: %v", err)
	}
	if !strings.Contains(settingsJSON, `"read_file(*)"`) || !strings.Contains(settingsJSON, `"mcp(tools/*)"`) {
		t.Fatalf("unexpected inline settings JSON: %s", settingsJSON)
	}
	for _, p := range []string{
		filepath.Join(dir, "AGENTS.md"),
		filepath.Join(dir, ".agents", "skills.json"),
		filepath.Join(dir, ".agents", "hooks.json"),
		filepath.Join(dir, ".agents", "tool-gate.sh"),
	} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("expected file %s: %v", p, err)
		}
	}
	skillsRaw, _ := os.ReadFile(filepath.Join(dir, ".agents", "skills.json"))
	if !strings.Contains(string(skillsRaw), `"exclude":[`) {
		t.Fatalf("skills.json must use {\"exclude\":[...]}, got %s", string(skillsRaw))
	}
	// Verify tool-gate.sh allows mcp_tools_* and denies built-in tools with exit 0.
	gatePath := filepath.Join(dir, ".agents", "tool-gate.sh")
	allowCmd := exec.Command(gatePath)
	allowCmd.Stdin = strings.NewReader(`{"toolCall":{"name":"mcp_tools_search"}}`)
	allowOut, err := allowCmd.Output()
	if err != nil || !strings.Contains(string(allowOut), `"decision":"allow"`) {
		t.Fatalf("expected allow exit 0, got err=%v out=%s", err, string(allowOut))
	}
	denyCmd := exec.Command(gatePath)
	denyCmd.Stdin = strings.NewReader(`{"toolCall":{"name":"read_file"}}`)
	denyOut, err := denyCmd.Output()
	if err != nil || !strings.Contains(string(denyOut), `"decision":"deny"`) {
		t.Fatalf("expected deny exit 0, got err=%v out=%s", err, string(denyOut))
	}

	// ShortToolName keeps short clean names and hashes long MCP plugin names into <= 54 chars.
	if got := ShortToolName("read_file"); got != "read_file" {
		t.Fatalf("expected read_file unchanged, got %q", got)
	}
	longName := "mcp__plugin_super_long_enterprise_connector_server__query_all_financial_records_by_org"
	short := ShortToolName(longName)
	if len("mcp_"+MCPServerName+"_"+short) > MaxAgyToolNameLen {
		t.Fatalf("shortened tool name exceeds 64 chars: %d (%q)", len("mcp_"+MCPServerName+"_"+short), short)
	}
}

func TestLiveSQLiteProtobufReadAndUsageParse(t *testing.T) {
	home := t.TempDir()
	convDir := ConversationsDir(home)
	if err := os.MkdirAll(convDir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(convDir, "conv-1.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE steps (idx INTEGER, step_type INTEGER, status INTEGER, step_payload BLOB)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE trajectory_metadata_blob (id TEXT PRIMARY KEY, data BLOB)`); err != nil {
		t.Fatal(err)
	}
	wsDir := t.TempDir()
	if _, err := db.Exec(`INSERT INTO trajectory_metadata_blob VALUES ('main', ?)`, EncodeTrajectoryMetadata(wsDir)); err != nil {
		t.Fatal(err)
	}
	payload := EncodePlannerPayload("Final answer", "Step-by-step thought")
	if _, err := db.Exec(`INSERT INTO steps VALUES (1, 15, 3, ?)`, payload); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	found := FindConversationDBForWorkspace(home, wsDir, nil)
	if found != dbPath {
		t.Fatalf("expected %s, got %s", dbPath, found)
	}
	if other := FindConversationDBForWorkspace(home, t.TempDir(), nil); other != "" {
		t.Fatalf("unrelated workspace must not claim DB, got %s", other)
	}
	step, err := ReadLiveReply(found, -1)
	if err != nil || step == nil {
		t.Fatalf("ReadLiveReply failed: %v %+v", err, step)
	}
	if step.Text != "Final answer" || step.Thinking != "Step-by-step thought" || !step.Done {
		t.Fatalf("unexpected live step: %+v", step)
	}

	rawUsage := []byte(`{
		"status": "SUCCESS",
		"windows": [
			{"name": "Claude Opus 5.5", "model": "claude-opus-5-5", "family": "Claude", "pool": "Claude & GPT", "used": 66.4, "span": 604800, "resetsAt": "2026-12-10T09:00:00Z"},
			{"name": "5 hours", "pool": "Gemini", "used": 12.5, "span": 18000, "resetsAt": "2026-12-05T15:00:00Z"}
		]
	}`)
	rep, err := ParseUsageJSON(rawUsage)
	if err != nil {
		t.Fatalf("ParseUsageJSON: %v", err)
	}
	if rep.Quota7dUsedPct != 66.4 || rep.Quota5hUsedPct != 12.5 || len(rep.Windows) != 2 || rep.Windows[0].Pool != "Claude & GPT" {
		t.Fatalf("unexpected usage report: %+v", rep)
	}
}

func TestWorkerHandlerInteractivePTYAndConcurrentIsolation(t *testing.T) {
	home := t.TempDir()
	if err := ImportOAuthToken(home, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	convDir := ConversationsDir(home)
	if err := os.MkdirAll(convDir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Build a tiny Go-compiled or python3-free fake `agy` using sqlite3? We can compile a tiny
	// Go helper binary or write a small python3 script if available; better yet, use Go's own
	// `go run`? No, fast & zero-external-dep: write two pre-built SQLite DBs? Wait — each turn
	// gets a dynamic temp workDir! We can use python3 (standard on macOS/Linux) OR a tiny helper.
	// Here we write a tiny Go helper binary once via `go build`? Even faster: test via `TestMain`
	// or re-exec `os.Args[0]` with an env var (`APIARY_FAKE_AGY_HELPER=1`)!
	// Wait: let's check if python3 exists; actually re-execing our own test binary doesn't even need python3!
	// Instead, let's test the real DB isolation directly + fake agy with python3 if present, or pure shell + sqlite?
	// Let's write a tiny python3 script? Better: pre-seed DBs by replacing placeholder? No, protobuf length varies!
	// Simplest & 100% portable: compile a tiny helper using Go or use python3. Actually, we can build a tiny
	// fake `agy` that invokes `go`? No, python3 is always on macOS/Linux, AND we can pass the exact hex payload!
	// Wait: we can pass `X-Apiary-Session-Id` for the existing-conversation test AND test `FindConversationDBForWorkspace`
	// with two concurrent DBs! Let's test BOTH:
	// (a) Concurrent PTY turns bound via explicit conversation IDs with pre-existing steps (stepBase cursor isolation)
	// (b) Concurrent workspace-bound DB discovery via FindConversationDBForWorkspace.

	makeConvDB := func(convID, workDir string, oldText, newText string) {
		dbPath := filepath.Join(convDir, convID+".db")
		db, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = db.Exec(`CREATE TABLE steps (idx INTEGER, step_type INTEGER, status INTEGER, step_payload BLOB)`)
		_, _ = db.Exec(`CREATE TABLE trajectory_metadata_blob (id TEXT PRIMARY KEY, data BLOB)`)
		if workDir != "" {
			_, _ = db.Exec(`INSERT INTO trajectory_metadata_blob VALUES ('main', ?)`, EncodeTrajectoryMetadata(workDir))
		}
		if oldText != "" {
			_, _ = db.Exec(`INSERT INTO steps VALUES (0, 15, 3, ?)`, EncodePlannerPayload(oldText, ""))
		}
		if newText != "" {
			_, _ = db.Exec(`INSERT INTO steps VALUES (1, 15, 3, ?)`, EncodePlannerPayload(newText, "Thought "+convID))
		}
		_ = db.Close()
	}

	// Verify strict workspace-bound DB discovery between two concurrent workDirs.
	wsA := t.TempDir()
	wsB := t.TempDir()
	makeConvDB("ws-conv-a", wsA, "", "Reply for A")
	makeConvDB("ws-conv-b", wsB, "", "Reply for B")
	if got := FindConversationDBForWorkspace(home, wsA, nil); filepath.Base(got) != "ws-conv-a.db" {
		t.Fatalf("wsA got wrong DB: %q", got)
	}
	if got := FindConversationDBForWorkspace(home, wsB, nil); filepath.Base(got) != "ws-conv-b.db" {
		t.Fatalf("wsB got wrong DB: %q", got)
	}

	// Now test two concurrent PTY turns on the same WorkerHandler using distinct --conversation IDs
	// and pre-existing step 0 so each turn MUST read only its own DB and only idx > stepBase.
	makeConvDB("turn-a", "", "stale A history", "")
	makeConvDB("turn-b", "", "stale B history", "")
	seedA := filepath.Join(t.TempDir(), "after-a.db")
	seedB := filepath.Join(t.TempDir(), "after-b.db")
	for _, s := range []struct {
		path, text, think string
	}{
		{seedA, "Hello A only!", "Think A"},
		{seedB, "Hello B only!", "Think B"},
	} {
		db, err := sql.Open("sqlite", s.path)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = db.Exec(`CREATE TABLE steps (idx INTEGER, step_type INTEGER, status INTEGER, step_payload BLOB)`)
		_, _ = db.Exec(`INSERT INTO steps VALUES (0, 15, 3, ?)`, EncodePlannerPayload("stale", ""))
		_, _ = db.Exec(`INSERT INTO steps VALUES (1, 15, 3, ?)`, EncodePlannerPayload(s.text, s.think))
		_ = db.Close()
	}
	_ = hex.EncodeToString(nil)

	fakeAgy := filepath.Join(t.TempDir(), "agy")
	script := `#!/bin/sh
if [ "$1" = "usage" ]; then
  echo '{"status":"SUCCESS","windows":[{"name":"Gemini","pool":"Gemini","used":22.0,"span":18000,"resetsAt":"2026-12-06T00:00:00Z"}]}'
  exit 0
fi
CONV=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--conversation" ]; then
    CONV="$2"
    shift 2
    continue
  fi
  shift
done
printf '\033[>c'
printf 'agy ready\n? for shortcuts\n'
IFS= read -r _line
if [ "$CONV" = "turn-a" ]; then
  cp "` + seedA + `" "$HOME/.gemini/antigravity-cli/conversations/turn-a.db"
elif [ "$CONV" = "turn-b" ]; then
  cp "` + seedB + `" "$HOME/.gemini/antigravity-cli/conversations/turn-b.db"
fi
sleep 0.4
`
	if err := os.WriteFile(fakeAgy, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	h := NewWorkerHandler(Config{
		AgyBin:      fakeAgy,
		HomeDir:     home,
		MaxActive:   2,
		StartWait:   5 * time.Second,
		TurnTimeout: 10 * time.Second,
	})
	defer h.Close()

	mux := http.NewServeMux()
	h.Register(mux)

	var wg sync.WaitGroup
	resA := httptest.NewRecorder()
	resB := httptest.NewRecorder()
	wg.Add(2)
	go func() {
		defer wg.Done()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			bytes.NewBufferString(`{"model":"claude-opus-5-5","stream":true,"messages":[{"role":"user","content":"hi A"}]}`))
		req.Header.Set("X-Apiary-Session-Id", "turn-a")
		mux.ServeHTTP(resA, req)
	}()
	go func() {
		defer wg.Done()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			bytes.NewBufferString(`{"model":"gemini-4-hydrogen","stream":false,"messages":[{"role":"user","content":"hi B"}]}`))
		req.Header.Set("X-Apiary-Session-Id", "turn-b")
		mux.ServeHTTP(resB, req)
	}()
	wg.Wait()

	if resA.Code != http.StatusOK || !strings.Contains(resA.Body.String(), "Hello A only!") || strings.Contains(resA.Body.String(), "Hello B") || strings.Contains(resA.Body.String(), "stale") {
		t.Fatalf("turn-a leaked or failed: code=%d body=%s", resA.Code, resA.Body.String())
	}
	if resB.Code != http.StatusOK || !strings.Contains(resB.Body.String(), "Hello B only!") || strings.Contains(resB.Body.String(), "Hello A") || strings.Contains(resB.Body.String(), "stale") {
		t.Fatalf("turn-b leaked or failed: code=%d body=%s", resB.Code, resB.Body.String())
	}

	// /_internal/usage
	req3 := httptest.NewRequest(http.MethodGet, "/_internal/usage", nil)
	rec3 := httptest.NewRecorder()
	mux.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK || !strings.Contains(rec3.Body.String(), `"quota_5h_used_pct":22`) {
		t.Fatalf("unexpected usage output: %d %s", rec3.Code, rec3.Body.String())
	}
}

func TestParseUsageJSONCommandGroups(t *testing.T) {
	raw := []byte(`{
		"status": "SUCCESS",
		"command": {
			"name": "usage",
			"data": {
				"groups": [
					{
						"displayName": "Gemini models",
						"buckets": [
							{
								"bucketId": "gemini_5h",
								"window": "5h",
								"remainingFraction": 0.82,
								"resetTime": "2026-12-06T08:00:00Z"
							},
							{
								"bucketId": "gemini_weekly",
								"window": "weekly",
								"remaining": {"case": "remainingFraction", "value": 0.65},
								"reset_time": "2026-12-12T00:00:00Z"
							}
						]
					},
					{
						"display_name": "Claude and GPT models",
						"buckets": [
							{
								"bucket_id": "claude_7d",
								"display_name": "7 days",
								"remaining_fraction": 0.34,
								"resetTime": "2026-12-11T12:00:00Z"
							},
							{
								"bucket_id": "disabled_bucket",
								"disabled": true,
								"remaining_fraction": 0.0
							}
						]
					}
				]
			}
		}
	}`)
	rep, err := ParseUsageJSON(raw)
	if err != nil {
		t.Fatalf("ParseUsageJSON failed: %v", err)
	}
	if rep.UsageScope != "full" {
		t.Fatalf("UsageScope = %q, want full", rep.UsageScope)
	}
	if len(rep.Windows) != 3 {
		t.Fatalf("len(Windows) = %d, want 3: %+v", len(rep.Windows), rep.Windows)
	}
	if rep.Windows[0].Name != "Gemini · 5 hours" || rep.Windows[0].Key != "5h" || rep.Windows[0].Utilization != 18 {
		t.Fatalf("unexpected window[0]: %+v", rep.Windows[0])
	}
	if rep.Windows[1].Name != "Gemini · 7 days" || rep.Windows[1].Key != "7d" || rep.Windows[1].Utilization != 35 {
		t.Fatalf("unexpected window[1]: %+v", rep.Windows[1])
	}
	if rep.Windows[2].Name != "Claude & GPT · 7 days" || rep.Windows[2].Key != "7d" || rep.Windows[2].Utilization != 66 {
		t.Fatalf("unexpected window[2]: %+v", rep.Windows[2])
	}
	if rep.Quota5hUsedPct != 18 || rep.Quota7dUsedPct != 66 {
		t.Fatalf("unexpected summary pcts: 5h=%v 7d=%v", rep.Quota5hUsedPct, rep.Quota7dUsedPct)
	}
}
