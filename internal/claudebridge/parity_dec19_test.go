package claudebridge

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestClaudeDroppedMCPPrefixResolution(t *testing.T) {
	longClientMCP := "mcp__very_long_server_name_exceeding_fifty_two_characters__run_action"
	tools := []mcpTool{
		{Name: "mcp__github__list_issues", InputSchema: json.RawMessage(`{"type":"object"}`)},
		{Name: longClientMCP, InputSchema: json.RawMessage(`{"type":"object"}`)},
	}
	turn := CanonicalTurn{Tools: tools}
	turn.configureTools(nil)
	s := &TUISession{SessionID: "s1"}
	s.setToolNames(turn.Tools)

	if name, ok := s.clientToolName("mcp__tools__github__list_issues"); !ok || name != "mcp__github__list_issues" {
		t.Fatalf("failed to recover dropped mcp__ prefix: got (%q, %v)", name, ok)
	}
	if name, ok := s.clientToolName("mcp__tools__" + strings.TrimPrefix(longClientMCP, "mcp__")); !ok || name != longClientMCP {
		t.Fatalf("failed to recover dropped mcp__ prefix for hashed long tool: got (%q, %v)", name, ok)
	}

	// callbackName also accepts dropped mcp__ for anticipated sibling calls.
	s.anticipated = map[string]expectedCall{
		"call_1": {name: "mcp__github__list_issues"},
	}
	if name, ok := s.callbackName("call_1", "mcp__tools__github__list_issues"); !ok || name != "mcp__github__list_issues" {
		t.Fatalf("callbackName failed for dropped mcp__ prefix: got (%q, %v)", name, ok)
	}

	// toolInputTrace.batch recovers sibling declaration with dropped mcp__ prefix.
	var trace toolInputTrace
	trace.record("m1", ToolCallEvent{CallID: "c1", Name: "mcp__tools__github__list_issues", Arguments: json.RawMessage(`{"q":1}`)})
	trace.record("m1", ToolCallEvent{CallID: "c2", Name: "mcp__tools__github__list_issues", Arguments: json.RawMessage(`{"q":2}`)})
	ready, waiting, _ := trace.batch([]ToolCallEvent{{CallID: "c1", Name: "mcp__github__list_issues", Arguments: json.RawMessage(`{"q":1}`)}}, s.toolNames, lateMessage{})
	if len(ready) != 2 || len(waiting) != 0 || ready[1].Name != "mcp__github__list_issues" {
		t.Fatalf("expected sibling recovered with client name, got ready=%+v waiting=%+v", ready, waiting)
	}
}

func TestClaudeSafeguardsAndRefusalClassification(t *testing.T) {
	// 1. Print fallback stream-json with safeguards text -> 400 safeguards.
	stream := `{"type":"assistant","message":{"model":"<synthetic>","stop_reason":"refusal","content":[{"type":"text","text":"Unable to fulfill"}]}}` + "\n" +
		`{"type":"result","is_error":true,"result":"API Error: Anthropic safeguards flagged this message. See https://www.anthropic.com/legal/aup"}` + "\n"
	out := parsePrintStreamOutput(t.Context(), strings.NewReader(stream), nil)
	if out.APIStatus != http.StatusBadRequest || claudeFailureCode(&out.TurnResult) != "safeguards" {
		t.Fatalf("expected 400 safeguards, got status=%d code=%s", out.APIStatus, claudeFailureCode(&out.TurnResult))
	}

	// 2. Synthetic refusal without safeguards wording -> 400 refusal.
	stream2 := `{"type":"assistant","message":{"model":"<synthetic>","stop_reason":"refusal","content":[{"type":"text","text":"Refused"}]}}` + "\n" +
		`{"type":"result","is_error":true,"api_error_status":400,"result":"Refused"}` + "\n"
	out2 := parsePrintStreamOutput(t.Context(), strings.NewReader(stream2), func(s string) { t.Errorf("synthetic leaked: %s", s) })
	if out2.APIStatus != http.StatusBadRequest || claudeFailureCode(&out2.TurnResult) != "refusal" {
		t.Fatalf("expected 400 refusal, got status=%d code=%s", out2.APIStatus, claudeFailureCode(&out2.TurnResult))
	}
}

func TestClaudeCompactionRefusesTools(t *testing.T) {
	// 1. Plain /compact turn keeps tools declared for prompt-cache prefix while refusing execution.
	body := `{"model":"claude-sonnet-4-5","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"Your task is to create a detailed summary of the conversation so far. Respond with TEXT ONLY. Do NOT call any tools."}]}`
	turn := parseCanonicalTurn("/v1/messages", []byte(body))
	if !turn.refuseTools || len(turn.Tools) != 1 || !strings.Contains(turn.System, "call no tool") || !strings.Contains(turn.Prompt, "<system_instructions>") {
		t.Fatalf("expected compaction to refuse tools, keep tools for cache, and use <system_instructions>: %+v", turn)
	}

	// 2. /compact immediately following tool_result (P0 #5).
	afterTool := `{"model":"claude-sonnet-4-5","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[
		{"role":"user","content":"hi"},
		{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"Bash","input":{}}]},
		{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"ok"},{"type":"text","text":"Your task is to create a detailed summary of the conversation so far."}]}
	]}`
	turn2 := parseCanonicalTurn("/v1/messages", []byte(afterTool))
	if !turn2.refuseTools || !strings.Contains(turn2.System, "call no tool") {
		t.Fatalf("expected compaction after tool_result to refuse tools: %+v", turn2)
	}

	// 3. Compaction MCP refusal message vs tool_choice: none refusal message (P1 #8).
	s := &TUISession{SessionID: "compact-1", refuseTools: true, refuseReason: turn.refuseReason, acceptingTools: true}
	s.waitingTurn.Store(true)
	h := &WorkerHandler{tuiPool: &TUISessionPool{sessions: map[string]*TUISession{"compact-1": s}}}
	rec := httptest.NewRecorder()
	h.handleMCPCall(rec, httptest.NewRequest(http.MethodPost, "/_internal/mcp-call?session_id=compact-1", strings.NewReader(`{"name":"mcp__tools__Bash","arguments":{}}`)))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"isError":true`) || !strings.Contains(rec.Body.String(), "summary") {
		t.Fatalf("expected HTTP 200 MCP isError summary refusal on compacting session, got %d %s", rec.Code, rec.Body.String())
	}

	noneTurn := parseCanonicalTurn("/v1/messages", []byte(`{"tool_choice":"none","tools":[{"name":"Bash","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"}]}`))
	if !noneTurn.refuseTools || strings.Contains(noneTurn.refuseReason, "summary") {
		t.Fatalf("tool_choice=none should not tell model to summarize: %q", noneTurn.refuseReason)
	}
}

func TestClaudeFollowupWordsAndErrorImages(t *testing.T) {
	// User words + screenshot after tool_result go to turn.latest + turn.followupImages, NOT MCP tool_result.
	req := `{"messages":[
		{"role":"user","content":"start"},
		{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"Bash","input":{}}]},
		{"role":"user","content":[
			{"type":"tool_result","tool_use_id":"t1","is_error":true,"content":[
				{"type":"text","text":"failed"},
				{"type":"image","source":{"type":"base64","media_type":"image/png","data":"YWJj"}}
			]},
			{"type":"text","text":"here is my screenshot"},
			{"type":"image","source":{"type":"base64","media_type":"image/png","data":"ZGVm"}}
		]}
	]}`
	turn := parseCanonicalTurn("/v1/messages", []byte(req))
	if turn.latest != "here is my screenshot" {
		t.Fatalf("expected user text in turn.latest, got %q", turn.latest)
	}
	if len(turn.followupImages) != 1 || turn.followupImages[0].Base64Data != "ZGVm" {
		t.Fatalf("expected user screenshot in followupImages, got %+v", turn.followupImages)
	}
	if len(turn.ToolResults) != 1 {
		t.Fatalf("expected 1 tool result, got %d", len(turn.ToolResults))
	}
	// Error tool_result carrying image must downgrade isError=false and prepend error note (1a2df1b6e).
	var payload struct {
		IsError bool             `json:"isError"`
		Content []map[string]any `json:"content"`
	}
	if err := json.Unmarshal(turn.ToolResults[0].Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.IsError {
		t.Fatalf("expected isError=false when tool_result contains image: %s", turn.ToolResults[0].Payload)
	}
	if len(payload.Content) != 2 || !strings.HasPrefix(payload.Content[0]["text"].(string), "[the tool call ended in an error]\n") {
		t.Fatalf("unexpected normalized error+image payload: %s", turn.ToolResults[0].Payload)
	}

	// OpenAI chat/completions image_url after role: "tool" (P0 #7).
	oaiReq := `{"messages":[
		{"role":"user","content":"start"},
		{"role":"assistant","tool_calls":[{"id":"t1","function":{"name":"Bash","arguments":"{}"}}]},
		{"role":"tool","tool_call_id":"t1","content":"ok"},
		{"role":"user","content":[
			{"type":"text","text":"look at this"},
			{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,Z2hp"}}
		]}
	]}`
	oaiTurn := parseCanonicalTurn("/v1/chat/completions", []byte(oaiReq))
	if oaiTurn.latest != "look at this" || len(oaiTurn.followupImages) != 1 || oaiTurn.followupImages[0].Base64Data != "Z2hp" {
		t.Fatalf("expected OpenAI post-tool image_url in followupImages, got latest=%q imgs=%+v", oaiTurn.latest, oaiTurn.followupImages)
	}
}

func TestClaudeNoApiaryBrandingAndArtifactDisabled(t *testing.T) {
	t.Setenv("APIARY_PROVIDER", "claude_code")
	t.Setenv("APIARY_WORKER_SOCK", "/tmp/w.sock")
	t.Setenv("CLAUDE_CODE_DISABLE_ARTIFACT", "0")
	env := cleanTUIEnv()
	hasDisableArtifact := false
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(strings.ToUpper(k), "APIARY_") {
			t.Fatalf("leaked APIARY_ env to Claude Code: %s", kv)
		}
		if k == "CLAUDE_CODE_DISABLE_ARTIFACT" {
			if v != "1" {
				t.Fatalf("expected CLAUDE_CODE_DISABLE_ARTIFACT=1, got %q", v)
			}
			hasDisableArtifact = true
		}
	}
	if !hasDisableArtifact {
		t.Fatal("missing CLAUDE_CODE_DISABLE_ARTIFACT=1 in cleanTUIEnv")
	}

	dir := t.TempDir()
	scriptPath, _, _, err := stageTapFiles(dir)
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Base(scriptPath) != "claude-tap.js" {
		t.Fatalf("unexpected tap script name: %s", scriptPath)
	}
	tapBytes, _ := os.ReadFile(scriptPath)
	if strings.Contains(strings.ToLower(string(tapBytes)), "apiary") {
		t.Fatalf("tap.js should not contain apiary branding")
	}
	mcpPath, _, err := WriteMCPConfig(dir, "/bin/true", "http://127.0.0.1:1/cb", []mcpTool{{Name: "Read"}})
	if err != nil {
		t.Fatal(err)
	}
	mcpBytes, _ := os.ReadFile(mcpPath)
	var mcpCfg struct {
		MCPServers map[string]any `json:"mcpServers"`
	}
	if err := json.Unmarshal(mcpBytes, &mcpCfg); err != nil {
		t.Fatal(err)
	}
	if _, ok := mcpCfg.MCPServers["tools"]; !ok || len(mcpCfg.MCPServers) != 1 {
		t.Fatalf("mcp.json should expose only neutral 'tools' server, got: %s", mcpBytes)
	}
}

func TestClaudeOneOffSnapshotEvictionAndPartialTrailingLine(t *testing.T) {
	dir := t.TempDir()
	p := &TUISessionPool{idleTTL: time.Hour}
	now := time.Now()
	p.snapshots = map[turnKey]*transcriptSnapshot{}

	// Add 10 multi-turn snapshots and 10 one-off snapshots; one-offs must cap at maxOneOffSnapshots (8)
	// without evicting any multi-turn snapshots.
	for i := 0; i < 10; i++ {
		p.snapshots[turnKey{byte(i + 1)}] = &transcriptSnapshot{data: []byte("m"), expires: now.Add(time.Duration(i+1) * time.Minute), oneOff: false}
	}
	for i := 0; i < 10; i++ {
		p.snapshots[turnKey{byte(i + 100)}] = &transcriptSnapshot{data: []byte("o"), expires: now.Add(time.Duration(i+1) * time.Minute), oneOff: true}
	}
	p.pruneSnapshotsLocked(now)
	multi, oneOff := 0, 0
	for _, s := range p.snapshots {
		if s.oneOff {
			oneOff++
		} else {
			multi++
		}
	}
	if multi != 10 || oneOff != maxOneOffSnapshots {
		t.Fatalf("expected 10 multi + %d oneOff, got %d multi + %d oneOff", maxOneOffSnapshots, multi, oneOff)
	}

	// saveSnapshot salvages confirmed transcript even with an incomplete trailing metadata line.
	txPath := filepath.Join(dir, "tx.jsonl")
	raw := "{\"type\":\"assistant\"}\n{\"type\":\"last-prompt\",\"partial\""
	if err := os.WriteFile(txPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	s := &TUISession{SessionID: "s2", TranscriptPath: txPath, TranscriptUUID: "u1", IsRealClaude: true, nextTurn: turnKey{99}}
	p.saveSnapshot(s, false)
	if snap := p.snapshots[turnKey{99}]; snap == nil || string(snap.data) != "{\"type\":\"assistant\"}\n" {
		t.Fatalf("expected partial trailing line truncated, got %+v", snap)
	}
}

func TestCompactionInstructionBoundaries(t *testing.T) {
	if isCompactionPrompt("", "Your task is to create a detailed summary of the conversation between Alice and Bob.") {
		t.Fatal("ordinary summary treated as compaction")
	}
	ask := "You are performing a CONTEXT CHECKPOINT COMPACTION."
	if !isCompactionPrompt("You are a context summarization agent.", "hello") || isCompactionPrompt("", strings.Repeat("x", 2049)+ask) || isCompactionPrompt("", []any{map[string]any{"type": "tool_result", "text": ask}}) || !isCompactionPrompt("", []any{map[string]any{"type": "text", "text": strings.Repeat("x", 3000)}, map[string]any{"type": "input_text", "text": ask}}) {
		t.Fatal("incorrect summary boundary")
	}
}

func TestToolScreenshotFallbackReplaysHistory(t *testing.T) {
	script := filepath.Join(t.TempDir(), "claude")
	if err := os.WriteFile(script, []byte("#!/bin/sh\ninput=$(cat)\ncase \"$input\" in *policy*previous*answer*) echo '{\"type\":\"assistant\",\"text\":\"replayed\"}';; *) exit 1;; esac\n"), 0700); err != nil {
		t.Fatal(err)
	}
	h := NewWorkerHandler(WorkerConfig{ClaudeBin: script, MaxActive: 1})
	defer h.Close()
	turn := parseCanonicalTurn("/v1/messages", []byte(`{"system":"policy","messages":[{"role":"user","content":"previous"},{"role":"assistant","content":[{"type":"tool_use","name":"echo","id":"tool","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"tool","content":"answer"},{"type":"text","text":"my screenshot"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"aGk="}}]}]}`))
	if len(turn.followupImages) != 1 {
		t.Fatal(turn)
	}
	turn.resumeReady = func() error { return errImageNotTaken }
	w := httptest.NewRecorder()
	if _, fallback := h.respondFromTUITurn(t.Context(), w, turn, "test", &TUISession{}, nil, true); !fallback {
		t.Fatal(w.Body.String())
	}
	h.replayScreenshot(t.Context(), w, turn, nil, "test", false)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "replayed") {
		t.Fatal(w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	h.replayScreenshot(t.Context(), w, turn, nil, "test", true)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "tool_batch_aborted") {
		t.Fatal(w.Code, w.Body.String())
	}
}
