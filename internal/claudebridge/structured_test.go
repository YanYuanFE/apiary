package claudebridge

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const schemaFixture = `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"id":{"type":"integer"}},"required":["id"]}`

func TestInteractiveStructuredOutput(t *testing.T) {
	turn := parseCanonicalTurn("/v1/messages", []byte(`{"stream":true,"tools":[{"name":"StructuredOutput","input_schema":{"type":"object"}}],"output_config":{"format":{"type":"json_schema","schema":`+schemaFixture+`}},"messages":[{"role":"user","content":"answer"}]}`))
	if turn.ToolError != "" || turn.structured == nil {
		t.Fatal(turn.ToolError, turn.outputError)
	}
	tools := turn.interactiveTools()
	if len(tools) != 2 || tools[1].Name != "StructuredOutput2" || strings.Contains(string(tools[1].InputSchema), "$schema") {
		t.Fatal(tools)
	}
	s := &TUISession{SessionID: "x", IsRealClaude: true, txEventCh: make(chan transcriptEvent, 4)}
	h := &WorkerHandler{tuiPool: &TUISessionPool{sessions: map[string]*TUISession{"x": s}}}
	s.setToolNames(tools)
	turn.resumeReady = func() error {
		for _, args := range []string{`{"id":"bad"}`, `{"id":9007199254740993}`} {
			rec := httptest.NewRecorder()
			h.handleMCPCall(rec, httptest.NewRequest("POST", "/_internal/mcp-call?session_id=x", strings.NewReader(`{"name":"mcp__tools__StructuredOutput2","arguments":`+args+`}`)))
			var reply struct{ IsError bool }
			if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &reply) != nil || reply.IsError != strings.Contains(args, "bad") {
				t.Fatal(rec.Code, rec.Body.String())
			}
		}
		s.txEventCh <- transcriptEvent{kind: "text", text: "draft"}
		s.txEventCh <- transcriptEvent{kind: "done"}
		return nil
	}
	rec := httptest.NewRecorder()
	parked, _ := h.respondFromTUITurn(t.Context(), rec, turn, "x", s, nil, true)
	if parked || rec.Code != 200 || !strings.Contains(rec.Body.String(), "9007199254740993") || strings.Contains(rec.Body.String(), "draft") || strings.Contains(rec.Body.String(), "tool_use") {
		t.Fatal(rec.Body.String())
	}
}

func TestPrintStructuredOutput(t *testing.T) {
	dir := t.TempDir()
	cli := filepath.Join(dir, "mock")
	for _, valid := range []bool{true, false} {
		value := `{"id":9007199254740993}`
		if !valid {
			value = `{"id":"bad"}`
		}
		script := fmt.Sprintf(`#!/bin/sh
case "$*" in *--json-schema*) ;; *) exit 1 ;; esac
echo '{"type":"assistant","text":"draft"}'
echo '{"type":"result","result":"ignore","structured_output":%s}'
`, value)
		if err := os.WriteFile(cli, []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
		h := NewWorkerHandler(WorkerConfig{ClaudeBin: cli, DefaultMode: ModePrintFallback})
		rec := httptest.NewRecorder()
		h.handleMessages(rec, httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{"stream":true,"response_format":{"type":"json_schema","json_schema":{"name":"demo","schema":`+schemaFixture+`}},"messages":[{"role":"user","content":"hi"}]}`)))
		h.Close()
		if valid && (rec.Code != 200 || !strings.Contains(rec.Body.String(), "9007199254740993")) || !valid && rec.Code != 502 || strings.Contains(rec.Body.String(), "draft") {
			t.Fatal(rec.Code, rec.Body.String())
		}
	}
	for _, schema := range []string{`{"$ref":"file:///example.json"}`, `{"type":"unknown"}`, `null`} {
		turn := parseCanonicalTurn("/v1/responses", []byte(`{"text":{"format":{"type":"json_schema","schema":`+schema+`}},"input":"ok"}`))
		if turn.outputError == nil {
			t.Fatalf("accepted schema %s", schema)
		}
	}
}

func TestCheckpointSurvivesBusyAndCancelledTurn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "session.jsonl")
	key := turnKey{1}
	s := &TUISession{SessionID: "x", TranscriptPath: path, IsRealClaude: true, nextTurn: key}
	p := &TUISessionPool{sessions: map[string]*TUISession{"x": s}, idleTTL: time.Minute}
	const confirmed = "{\"type\":\"assistant\"}\n"
	if err := os.WriteFile(path, []byte(confirmed), 0600); err != nil {
		t.Fatal(err)
	}
	p.saveSnapshot(s, false)
	if live, snap := p.takeContinuation(key); live != s || snap != nil {
		t.Fatal("live session not taken")
	}
	if err := os.WriteFile(path, []byte(confirmed+"{\"type\":\"user\"}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if live, snap := p.takeContinuation(key); live != nil || snap == nil || string(snap.data) != confirmed {
			t.Fatal("wrong checkpoint", snap)
		}
		delete(p.sessions, "x")
	}
}

func TestToolFollowupQueuedBeforeDelivery(t *testing.T) {
	pool := NewSlotPool(1, 2, time.Minute)
	pc, err := pool.Park("call", "x", nil)
	if err != nil {
		t.Fatal(err)
	}
	_, lease, finish, err := pool.claimBatch([]ToolResultInput{{ToolUseID: "call", Payload: []byte("result")}}, "x")
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	select {
	case <-pc.resultCh:
		t.Fatal("result was delivered early")
	default:
	}
	f, err := os.CreateTemp(t.TempDir(), "pty")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	s := &TUISession{ptmx: f}
	if err := s.queueFollowup(t.Context(), "also summarize", nil); err != nil {
		t.Fatal(err)
	}
	finish(true)
	if result, err := pc.Wait(t.Context()); err != nil || string(result) != "result" {
		t.Fatal(result, err)
	}
	if b, err := os.ReadFile(f.Name()); err != nil || string(b) != "also summarize\r" {
		t.Fatal(string(b), err)
	}
}
