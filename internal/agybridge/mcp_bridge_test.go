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
)

func TestAgyMCPToolParkAndResumeCycle(t *testing.T) {
	tools, err := parseOpenAIToolsWithChoice([]any{
		map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        "get_weather",
				"description": "Lookup city weather",
				"parameters":  map[string]any{"type": "object", "properties": map[string]any{"city": map[string]any{"type": "string"}}},
			},
		},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(tools) != 1 || tools[0].OrigName != "get_weather" {
		t.Fatalf("unexpected parsed tools: %+v", tools)
	}

	mcpSrv, err := newAgyMCPServer(tools)
	if err != nil {
		t.Fatal(err)
	}
	defer mcpSrv.Close()

	// 1. Verify tools/list returns the declared tool.
	listResp, err := http.Post(mcpSrv.url, "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	if err != nil {
		t.Fatal(err)
	}
	var listOut struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	_ = json.NewDecoder(listResp.Body).Decode(&listOut)
	listResp.Body.Close()
	if len(listOut.Result.Tools) != 1 || listOut.Result.Tools[0].Name != "get_weather" {
		t.Fatalf("unexpected tools/list: %+v", listOut)
	}

	// 2. Simulate agy invoking tools/call in background while driveTurnLoop is running.
	h := NewWorkerHandler(Config{HomeDir: t.TempDir()})
	defer h.Close()

	turn := &parkedAgyTurn{
		sessionID: "agysess_test1",
		mcpSrv:    mcpSrv,
		exitedCh:  make(chan error, 1),
		screenMu:  &sync.Mutex{},
		screenBuf: &strings.Builder{},
	}

	toolCallDone := make(chan string, 1)
	go func() {
		r, err := http.Post(mcpSrv.url, "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_weather","arguments":{"city":"Tokyo"}}}`))
		if err != nil {
			toolCallDone <- "ERR:" + err.Error()
			return
		}
		defer r.Body.Close()
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		toolCallDone <- buf.String()
	}()

	// Turn 1: driveTurnLoop parks when MCP receives tools/call and emits OpenAI tool_calls.
	rec1 := httptest.NewRecorder()
	h.driveTurnLoop(context.Background(), rec1, "claude-opus-5-5", false, turn)
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn 1 expected 200, got %d: %s", rec1.Code, rec1.Body.String())
	}
	callID := rec1.Header().Get("X-Apiary-Tool-Call-Id")
	sessID := rec1.Header().Get("X-Apiary-Session-Id")
	if callID == "" || sessID != "agysess_test1" {
		t.Fatalf("missing park headers: callID=%q sessID=%q", callID, sessID)
	}
	if !strings.Contains(rec1.Body.String(), `"finish_reason":"tool_calls"`) || !strings.Contains(rec1.Body.String(), `"get_weather"`) {
		t.Fatalf("unexpected turn 1 body: %s", rec1.Body.String())
	}

	// Late/mismatched callback ID must NOT hijack or evict the parked session.
	if stale := h.claimParkedTurn(context.Background(), sessID, "", "", "", chatReq{}, []agyIncomingToolResult{{CallID: "call_stale_from_prev_turn", Content: "old"}}); stale != nil {
		t.Fatal("stale tool_call_id should not claim active parked turn")
	}

	// Turn 2: caller resumes with tool result -> MCP tools/call unblocks with result.
	claimed := h.claimParkedTurn(context.Background(), sessID, "", "", "", chatReq{}, []agyIncomingToolResult{{CallID: callID, Content: "Sunny, 24C"}})
	if claimed != turn {
		t.Fatalf("expected to claim parked turn")
	}
	select {
	case mcpReply := <-toolCallDone:
		if !strings.Contains(mcpReply, "Sunny, 24C") {
			t.Fatalf("unexpected MCP tools/call reply: %s", mcpReply)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for MCP tools/call to unblock after resume")
	}

	// Simulate final reply text + process exit on resumed turn.
	turn.dbPath = liveTestDB(t, "It is sunny and 24C in Tokyo.", stepStatusCompleted)
	turn.baseKnown = true
	file := transcriptFile(h.cfg.HomeDir, turn.dbPath)
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(`{"type":"PLANNER_RESPONSE","status":"DONE","step_index":1,"content":"It is sunny and 24C in Tokyo."}`), 0600); err != nil {
		t.Fatal(err)
	}
	turn.exitedCh <- nil
	rec2 := httptest.NewRecorder()
	h.driveTurnLoop(context.Background(), rec2, "claude-opus-5-5", false, turn)
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), "It is sunny and 24C in Tokyo.") {
		t.Fatalf("unexpected turn 2 response: %d %s", rec2.Code, rec2.Body.String())
	}

	// Verify Close() rejects any new parkTurn attempts.
	h.Close()
	if h.parkTurn(&parkedAgyTurn{sessionID: "agysess_after_close"}, []*agyPendingCall{{CallID: "c1"}}) {
		t.Fatal("expected parkTurn to return false after Close()")
	}
}

func TestDecodeStepUsageProtobuf(t *testing.T) {
	// Build field 9 (model_usage) with subfields 2=43091, 3=2899, 5=8749, 6=26.
	var usageInner []byte
	appendVarint := func(dst []byte, fieldNum, val uint64) []byte {
		var tmp [20]byte
		n := 0
		tag := (fieldNum << 3) | 0
		for tag >= 0x80 {
			tmp[n] = byte(tag) | 0x80
			tag >>= 7
			n++
		}
		tmp[n] = byte(tag)
		n++
		for val >= 0x80 {
			tmp[n] = byte(val) | 0x80
			val >>= 7
			n++
		}
		tmp[n] = byte(val)
		n++
		return append(dst, tmp[:n]...)
	}
	usageInner = appendVarint(usageInner, 2, 43091)
	usageInner = appendVarint(usageInner, 3, 2899)
	usageInner = appendVarint(usageInner, 4, 26)
	usageInner = appendVarint(usageInner, 5, 8749)
	meta := appendProtoBytes(nil, 9, usageInner)

	inTok, outTok, ccTok, crTok := decodeStepUsage(meta)
	if inTok != 43091 || outTok != 2899 || ccTok != 26 || crTok != 8749 {
		t.Fatalf("unexpected decoded usage: in=%d out=%d cc=%d cr=%d", inTok, outTok, ccTok, crTok)
	}
}
