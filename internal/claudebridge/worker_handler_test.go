package claudebridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWorkerHandlerExecutesMockClaudeBinary(t *testing.T) {
	dir := t.TempDir()
	fakeClaude := filepath.Join(dir, "claude")
	script := "#!/bin/sh\necho '{\"type\":\"assistant\",\"text\":\"hello from fake claude\"}'\n"
	if err := os.WriteFile(fakeClaude, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	h := NewWorkerHandler(WorkerConfig{
		ClaudeBin:   fakeClaude,
		DefaultMode: ModePrintFallback,
		MaxActive:   2,
		MaxParked:   4,
	})
	mux := http.NewServeMux()
	h.Register(mux)

	// Health check reports claude_ok=true.
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"claude_ok":true`) {
		t.Fatalf("unexpected healthz: %d %s", rec.Code, rec.Body.String())
	}

	// Streaming /v1/messages returns SSE data from fake claude binary.
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude-sonnet-4-5","stream":true,"messages":[{"role":"user","content":"say hi"}]}`))
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "hello from fake claude") {
		t.Fatalf("unexpected streaming response: %d %s", rec.Code, rec.Body.String())
	}
	h.Close()
}

func TestWorkerHandlerTUISessionMCPParkAndWakeupLoop(t *testing.T) {
	dir := t.TempDir()
	// Mock interactive TUI process that reads lines and echoes responses without exiting.
	fakeTUI := filepath.Join(dir, "claude-tui")
	script := "#!/bin/sh\nwhile IFS= read -r line; do\n  printf 'reply:%s\\n' \"$line\"\ndone\n"
	if err := os.WriteFile(fakeTUI, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	h := NewWorkerHandler(WorkerConfig{
		ClaudeBin:   fakeTUI,
		DefaultMode: ModeInteractiveTUI,
		MaxActive:   2,
		MaxParked:   4,
		IdleWindow:  250 * time.Millisecond,
	})
	defer h.Close()

	mux := http.NewServeMux()
	h.Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// 1. First turn starts the persistent PTY session.
	req1, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","stream":false,"messages":[{"role":"user","content":"ping1"}]}`))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("X-Apiary-Session-Id", "sess-e2e-1")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	var body1 map[string]any
	_ = json.NewDecoder(resp1.Body).Decode(&body1)
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK || body1["stop_reason"] != "end_turn" {
		t.Fatalf("unexpected turn 1 response: status=%d body=%+v", resp1.StatusCode, body1)
	}

	// 2. Trigger an in-pod /_internal/mcp-call while a second turn is waiting -> should park and emit tool_use.
	mcpDone := make(chan string, 1)
	go func() {
		time.Sleep(60 * time.Millisecond)
		r, err := http.Post(srv.URL+"/_internal/mcp-call?session_id=sess-e2e-1",
			"application/json",
			bytes.NewBufferString(`{"name":"get_weather","arguments":{"city":"Tokyo"}}`))
		if err != nil {
			mcpDone <- "ERR:" + err.Error()
			return
		}
		defer r.Body.Close()
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(r.Body)
		mcpDone <- buf.String()
	}()

	// Send turn 2 with empty prompt so it waits for the tool call event from the same PTY session.
	req2, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","stream":false,"messages":[{"role":"user","content":""}]}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-Apiary-Session-Id", "sess-e2e-1")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("turn 2 failed: %v", err)
	}
	callID := resp2.Header.Get("X-Apiary-Tool-Call-Id")
	var body2 map[string]any
	_ = json.NewDecoder(resp2.Body).Decode(&body2)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || body2["stop_reason"] != "tool_use" || callID == "" {
		t.Fatalf("expected tool_use with X-Apiary-Tool-Call-Id, got status=%d callID=%q body=%+v", resp2.StatusCode, callID, body2)
	}

	active, parked := h.Pool().Stats()
	if active != 0 || parked != 1 {
		t.Fatalf("expected active=0 parked=1 while waiting for tool_result, got active=%d parked=%d", active, parked)
	}

	// 3. Caller delivers tool_result -> wakes up /_internal/mcp-call with exact result payload.
	toolResReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","stream":false,"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"`+callID+`","content":"Sunny 22C"},{"type":"text","text":"summarize-weather"}]}]}`))
	toolResReq.Header.Set("Content-Type", "application/json")
	toolResReq.Header.Set("X-Apiary-Session-Id", "sess-e2e-1")
	resp3, err := http.DefaultClient.Do(toolResReq)
	if err != nil {
		t.Fatalf("turn 3 wakeup failed: %v", err)
	}
	var body3 struct{ Content []struct{ Text string } }
	_ = json.NewDecoder(resp3.Body).Decode(&body3)
	_ = resp3.Body.Close()
	if len(body3.Content) == 0 || !strings.Contains(body3.Content[0].Text, "summarize-weather") {
		t.Fatalf("follow-up was not submitted to the TUI: %+v", body3)
	}
	if resp3.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on tool_result wakeup, got %d", resp3.StatusCode)
	}

	select {
	case mcpPayload := <-mcpDone:
		if !strings.Contains(mcpPayload, "Sunny 22C") || strings.Contains(mcpPayload, "summarize-weather") {
			t.Fatalf("expected mcp-call to receive Sunny 22C, got %q", mcpPayload)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for parked /_internal/mcp-call to wake up")
	}

	active, parked = h.Pool().Stats()
	if active != 0 || parked != 0 {
		t.Fatalf("expected active=0 parked=0 after wakeup completes, got active=%d parked=%d", active, parked)
	}
	if h.tuiPool.Get("sess-e2e-1") != nil {
		t.Fatal("completed tool turn kept a process without a reusable conversation prefix")
	}
}

// TestHelperMockTranscriptClaude acts as a realistic Claude Code v2.x interactive TUI subprocess
// when invoked with APIARY_MOCK_TRANSCRIPT_CLAUDE=1: sends DSR \x1b[6n, waits for \x1b[1;1R,
// prints the TUI prompt chrome, parses --session-id, reads Bracketed Paste turns, and appends
// structured assistant + turn_duration rows to $CLAUDE_CONFIG_DIR/projects/<escaped-cwd>/<uuid>.jsonl.
func TestHelperMockTranscriptClaude(t *testing.T) {
	if os.Getenv("APIARY_MOCK_TRANSCRIPT_CLAUDE") != "1" {
		return
	}
	var sessionUUID string
	for i := 0; i < len(os.Args)-1; i++ {
		if os.Args[i] == "--session-id" || os.Args[i] == "--resume" {
			sessionUUID = os.Args[i+1]
		}
	}
	cwd, _ := os.Getwd()
	if realCwd, err := filepath.EvalSymlinks(cwd); err == nil && realCwd != "" {
		cwd = realCwd
	}
	cfgDir := claudeConfigDirFromEnv()
	projDir := filepath.Join(cfgDir, "projects", escapeClaudeProjectDir(cwd))
	_ = os.MkdirAll(projDir, 0o755)
	txPath := filepath.Join(projDir, sessionUUID+".jsonl")
	for _, arg := range os.Args {
		if arg == "--resume" {
			b, err := os.ReadFile(txPath)
			if err != nil || !bytes.Contains(b, []byte("transcript-reply")) {
				os.Exit(1)
			}
		}
	}

	// 1. Query cursor position (Ink DSR) and wait for \x1b[1;1R from Apiary PTY host.
	_, _ = os.Stdout.WriteString("\x1b[6n")
	inBuf := make([]byte, 4096)
	var acc bytes.Buffer
	for !bytes.Contains(acc.Bytes(), []byte("\x1b[1;1R")) {
		n, err := os.Stdin.Read(inBuf)
		if n > 0 {
			acc.Write(inBuf[:n])
		}
		if err != nil {
			os.Exit(0)
		}
	}
	acc.Reset()

	// 2. Render interactive prompt chrome so waitReady succeeds.
	_, _ = os.Stdout.WriteString("────────────────────────\n❯ \n? for shortcuts\n")

	// 3. Loop reading Bracketed Paste submissions (\x1b[200~ ... \x1b[201~) + Enter (\r) and writing JSONL transcript events.
	var stagedImages []string
	var pendingPrompt string
	imgIdx := 0
	for {
		n, err := os.Stdin.Read(inBuf)
		if n > 0 {
			acc.Write(inBuf[:n])
			for {
				data := acc.String()
				start := strings.Index(data, "\x1b[200~")
				end := strings.Index(data, "\x1b[201~")
				if start >= 0 && end > start {
					pasted := strings.TrimSpace(data[start+len("\x1b[200~") : end])
					rest := data[end+len("\x1b[201~"):]
					acc.Reset()
					acc.WriteString(rest)
					if imgBytes, rerr := os.ReadFile(pasted); rerr == nil && strings.Contains(filepath.Base(pasted), "image-") {
						imgIdx++
						stagedImages = append(stagedImages, string(imgBytes))
						_, _ = fmt.Fprintf(os.Stdout, "[Image #%d]\n", imgIdx)
						continue
					}
					pendingPrompt = pasted
					continue
				}
				if strings.Contains(data, "\r") && (pendingPrompt != "" || len(stagedImages) > 0) {
					acc.Reset()
					f, ferr := os.OpenFile(txPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
					if ferr == nil {
						imgSummary := ""
						if len(stagedImages) > 0 {
							imgSummary = " images=" + strings.Join(stagedImages, "+")
						}
						reply := fmt.Sprintf("transcript-reply(%s%s)", pendingPrompt, imgSummary)
						pendingPrompt = ""
						stagedImages = nil
						row1, _ := json.Marshal(map[string]any{
							"type": "assistant",
							"message": map[string]any{
								"id":      fmt.Sprintf("msg_%d", time.Now().UnixNano()),
								"model":   "claude-sonnet-4-5",
								"content": []map[string]any{{"type": "text", "text": reply}},
								"usage":   map[string]any{"input_tokens": 18, "output_tokens": 9},
							},
						})
						row2 := []byte(`{"type":"system","subtype":"turn_duration","durationMs":42}`)
						_, _ = f.Write(append(row1, '\n'))
						_, _ = f.Write(append(row2, '\n'))
						_ = f.Close()
					}
				}
				break
			}
		}
		if err != nil {
			os.Exit(0)
		}
	}
}

func TestWorkerHandlerTranscriptTUISessionAndProtocols(t *testing.T) {
	cfgDir := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", cfgDir)
	t.Setenv("APIARY_FORCE_TRANSCRIPT_TUI", "1")
	t.Setenv("APIARY_MOCK_TRANSCRIPT_CLAUDE", "1")

	testExe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	wrapper := filepath.Join(t.TempDir(), "claude-real-mock")
	script := fmt.Sprintf("#!/bin/sh\nstty raw -echo 2>/dev/null || true\nexec %q -test.run=^TestHelperMockTranscriptClaude$ -- \"$@\"\n", testExe)
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	h := NewWorkerHandler(WorkerConfig{
		ClaudeBin:   wrapper,
		DefaultMode: ModeInteractiveTUI,
		MaxActive:   2,
		MaxParked:   4,
	})
	defer h.Close()

	mux := http.NewServeMux()
	h.Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// 1. Anthropic /v1/messages SSE stream via JSONL transcript tailing
	req1, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","stream":true,"system":"Be concise","messages":[{"role":"user","content":"hello transcript"}]}`))
	req1.Header.Set("X-Apiary-Session-Id", "sess-tx-1")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatalf("anthropic stream failed: %v", err)
	}
	var sse1 bytes.Buffer
	_, _ = sse1.ReadFrom(resp1.Body)
	_ = resp1.Body.Close()
	for _, want := range []string{"event: message_start", "transcript-reply(", "Be concise", "hello transcript", `"output_tokens":9`, "event: message_stop"} {
		if !strings.Contains(sse1.String(), want) {
			t.Fatalf("missing %q in Anthropic SSE:\n%s", want, sse1.String())
		}
	}

	// 2. OpenAI /v1/chat/completions SSE stream on the SAME persistent TUI session
	req2, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","stream":true,"messages":[{"role":"user","content":"chat-ping"}]}`))
	req2.Header.Set("X-Apiary-Session-Id", "sess-tx-1")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("openai chat stream failed: %v", err)
	}
	var sse2 bytes.Buffer
	_, _ = sse2.ReadFrom(resp2.Body)
	_ = resp2.Body.Close()
	for _, want := range []string{`"object":"chat.completion.chunk"`, "chat-ping", "data: [DONE]"} {
		if !strings.Contains(sse2.String(), want) {
			t.Fatalf("missing %q in Chat Completions SSE:\n%s", want, sse2.String())
		}
	}

	// 3. OpenAI /v1/responses non-streaming JSON
	req3, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/responses",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","input":"responses-ping"}`))
	req3.Header.Set("X-Apiary-Session-Id", "sess-tx-1")
	resp3, err := http.DefaultClient.Do(req3)
	if err != nil {
		t.Fatalf("responses json failed: %v", err)
	}
	var body3 map[string]any
	_ = json.NewDecoder(resp3.Body).Decode(&body3)
	_ = resp3.Body.Close()
	outText, _ := body3["output_text"].(string)
	if resp3.StatusCode != http.StatusOK || !strings.Contains(outText, "responses-ping") {
		t.Fatalf("unexpected /v1/responses payload: status=%d body=%+v", resp3.StatusCode, body3)
	}
}

func TestAutoProcessRoomEvictionAndToolReplayFallback(t *testing.T) {
	if procs, rss := AutoProcessRoom(1024 << 20); procs != 6 || rss != 512<<20 {
		t.Fatalf("unexpected 1GiB room sizing: procs=%d rss=%d", procs, rss)
	}
	if procs, rss := AutoProcessRoom(512 << 20); procs != 2 || rss != 384<<20 {
		t.Fatalf("unexpected 512MiB room sizing: procs=%d rss=%d", procs, rss)
	}

	dir := t.TempDir()
	fakeTUI := filepath.Join(dir, "claude-tui-room")
	script := "#!/bin/sh\nwhile IFS= read -r line; do\n  printf 'replayed:%s\\n' \"$line\"\ndone\n"
	if err := os.WriteFile(fakeTUI, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	h := NewWorkerHandler(WorkerConfig{
		ClaudeBin:       fakeTUI,
		DefaultMode:     ModeInteractiveTUI,
		MaxActive:       -1,
		MaxParked:       16,
		MaxProcesses:    2,
		RoomParkLongest: 60 * time.Millisecond,
		IdleWindow:      180 * time.Millisecond,
	})

	mux := http.NewServeMux()
	h.Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	defer h.Close() // close handler (superseding parked calls) BEFORE httptest.Server.Close()

	// 1. Start sess-park-evict and park an MCP tool call on it.
	reqInit, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"init"}]}`))
	reqInit.Header.Set("X-Apiary-Session-Id", "sess-park-evict")
	respInit, err := http.DefaultClient.Do(reqInit)
	if err != nil {
		t.Fatal(err)
	}
	_ = respInit.Body.Close()

	mcpDone := make(chan int, 1)
	go func() {
		time.Sleep(40 * time.Millisecond)
		resp, _ := http.Post(srv.URL+"/_internal/mcp-call?session_id=sess-park-evict",
			"application/json",
			bytes.NewBufferString(`{"name":"get_weather","arguments":{"city":"Tokyo"}}`))
		if resp != nil {
			mcpDone <- resp.StatusCode
			_ = resp.Body.Close()
		}
	}()

	reqPark, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":""}]}`))
	reqPark.Header.Set("X-Apiary-Session-Id", "sess-park-evict")
	respPark, err := http.DefaultClient.Do(reqPark)
	if err != nil {
		t.Fatal(err)
	}
	evictedCallID := respPark.Header.Get("X-Apiary-Tool-Call-Id")
	_ = respPark.Body.Close()
	if evictedCallID == "" {
		t.Fatal("expected parked tool_use call_id")
	}

	// Priority 1 check: starting sess-idle-1 then sess-idle-2 evicts IDLE sess-idle-1 first, preserving parked sess-park-evict!
	for _, sid := range []string{"sess-idle-1", "sess-idle-2"} {
		r, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages",
			bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"hello"}]}`))
		r.Header.Set("X-Apiary-Session-Id", sid)
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
	}
	if _, parked := h.Pool().Stats(); parked != 1 {
		t.Fatalf("expected idle session to be evicted BEFORE parked session, got parked=%d", parked)
	}

	// Priority 2 check: park sess-idle-2 as well, wait past RoomParkLongest (60ms), then start sess-new-3 ->
	// no idle sessions remain, so oldest parked session (sess-park-evict) is evicted & superseded!
	go func() {
		time.Sleep(40 * time.Millisecond)
		resp, _ := http.Post(srv.URL+"/_internal/mcp-call?session_id=sess-idle-2",
			"application/json",
			bytes.NewBufferString(`{"name":"get_time","arguments":{}}`))
		if resp != nil {
			_ = resp.Body.Close()
		}
	}()
	reqPark2, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":""}]}`))
	reqPark2.Header.Set("X-Apiary-Session-Id", "sess-idle-2")
	respPark2, err := http.DefaultClient.Do(reqPark2)
	if err != nil {
		t.Fatal(err)
	}
	_ = respPark2.Body.Close()

	time.Sleep(80 * time.Millisecond)
	r3, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"evict-oldest-parked"}]}`))
	r3.Header.Set("X-Apiary-Session-Id", "sess-new-3")
	res3, err := http.DefaultClient.Do(r3)
	if err != nil {
		t.Fatal(err)
	}
	_ = res3.Body.Close()

	select {
	case code := <-mcpDone:
		if code != http.StatusGatewayTimeout {
			t.Fatalf("expected evicted mcp-call to terminate with 504, got %d", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected evicted parked mcp-call to cancel immediately")
	}
	if _, parked := h.Pool().Stats(); parked != 1 {
		t.Fatalf("expected oldest parked call to be superseded while newer parked call remains (parked=1), got parked=%d", parked)
	}

	// 2. Caller returns tool_result for the evicted call_id -> must NOT return 409/410; must seamlessly replay full history!
	replayPayload := fmt.Sprintf(`{
		"model":"claude-sonnet-4-5",
		"system":"Answer concisely",
		"messages":[
			{"role":"user","content":"What is the weather in Tokyo?"},
			{"role":"assistant","content":[{"type":"tool_use","id":%q,"name":"get_weather","input":{"city":"Tokyo"}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":%q,"content":"Sunny 22C"}]}
		]
	}`, evictedCallID, evictedCallID)
	reqReplay, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages", bytes.NewBufferString(replayPayload))
	reqReplay.Header.Set("X-Apiary-Session-Id", "sess-park-evict")
	respReplay, err := http.DefaultClient.Do(reqReplay)
	if err != nil {
		t.Fatal(err)
	}
	var replayBody map[string]any
	_ = json.NewDecoder(respReplay.Body).Decode(&replayBody)
	_ = respReplay.Body.Close()
	if respReplay.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK seamless replay fallback, got status=%d body=%+v", respReplay.StatusCode, replayBody)
	}
	rawOut, _ := json.Marshal(replayBody)
	for _, want := range []string{"Tokyo", "get_weather", "Sunny 22C"} {
		if !strings.Contains(string(rawOut), want) {
			t.Fatalf("expected replayed turn output to include %q, got %s", want, string(rawOut))
		}
	}
}

func TestParallelWakeupBatchUnderMaxActiveOneAndMultiStepHistory(t *testing.T) {
	// 1. Verify SlotPool.WakeupBatch wakes 6 parallel tool calls atomically under MaxActive=1 without self-deadlock!
	pool := NewSlotPool(1, 16, time.Minute)
	lease0, err := pool.AcquireLease()
	if err != nil {
		t.Fatal(err)
	}
	var parkedCalls []*ParkedCall
	var batchInputs []ToolResultInput
	for i := 0; i < 6; i++ {
		cid := fmt.Sprintf("call_par_%d", i)
		pc, perr := pool.ParkLease(cid, "sess-par", lease0, nil)
		if perr != nil {
			t.Fatalf("ParkLease %d: %v", i, perr)
		}
		parkedCalls = append(parkedCalls, pc)
		batchInputs = append(batchInputs, ToolResultInput{
			ToolUseID: cid,
			Payload:   []byte(fmt.Sprintf(`{"idx":%d}`, i)),
		})
	}
	if a, pk := pool.Stats(); a != 0 || pk != 6 {
		t.Fatalf("expected active=0 parked=6, got %d/%d", a, pk)
	}
	sid, resumedLease, err := pool.WakeupBatch(batchInputs)
	if err != nil || sid != "sess-par" || resumedLease == nil {
		t.Fatalf("WakeupBatch under MaxActive=1 failed: sid=%q err=%v", sid, err)
	}
	if a, pk := pool.Stats(); a != 1 || pk != 0 {
		t.Fatalf("expected active=1 parked=0 after WakeupBatch, got %d/%d", a, pk)
	}
	for i, pc := range parkedCalls {
		select {
		case got := <-pc.resultCh:
			if !strings.Contains(string(got), fmt.Sprintf(`"idx":%d`, i)) {
				t.Fatalf("unexpected payload for call %d: %s", i, string(got))
			}
		default:
			t.Fatalf("missing delivered payload for call %d", i)
		}
	}
	resumedLease.Release()

	// 2. Verify multi-step OpenAI chat history extracts ONLY trailing parallel tool results (>4) and never historical ones,
	// and never duplicates lastUserPrompt in ReplayPrompt.
	multiStep := `{
		"model":"claude-sonnet-4-5",
		"messages":[
			{"role":"user","content":"Step 1 question"},
			{"role":"assistant","tool_calls":[{"id":"old_call_1","function":{"name":"f1","arguments":"{}"}}]},
			{"role":"tool","tool_call_id":"old_call_1","content":"old_res_1"},
			{"role":"assistant","tool_calls":[
				{"id":"cur_1","function":{"name":"f","arguments":"{}"}},
				{"id":"cur_2","function":{"name":"f","arguments":"{}"}},
				{"id":"cur_3","function":{"name":"f","arguments":"{}"}},
				{"id":"cur_4","function":{"name":"f","arguments":"{}"}},
				{"id":"cur_5","function":{"name":"f","arguments":"{}"}},
				{"id":"cur_6","function":{"name":"f","arguments":"{}"}}
			]},
			{"role":"tool","tool_call_id":"cur_1","content":"r1"},
			{"role":"tool","tool_call_id":"cur_2","content":"r2"},
			{"role":"tool","tool_call_id":"cur_3","content":"r3"},
			{"role":"tool","tool_call_id":"cur_4","content":"r4"},
			{"role":"tool","tool_call_id":"cur_5","content":"r5"},
			{"role":"tool","tool_call_id":"cur_6","content":"r6"}
		]
	}`
	turn := parseCanonicalTurn("/v1/chat/completions", []byte(multiStep))
	if len(turn.ToolResults) != 6 || turn.ToolResults[0].ToolUseID != "cur_1" || turn.ToolResults[5].ToolUseID != "cur_6" {
		t.Fatalf("expected exact 6 trailing tool results cur_1..cur_6, got %+v", turn.ToolResults)
	}

	followUp := `{
		"model":"claude-sonnet-4-5",
		"messages":[
			{"role":"user","content":"First"},
			{"role":"assistant","tool_calls":[{"id":"old_call_1","function":{"name":"f1","arguments":"{}"}}]},
			{"role":"tool","tool_call_id":"old_call_1","content":"old_res_1"},
			{"role":"assistant","content":"Done step 1"},
			{"role":"user","content":"UniqueFinalQuestion"}
		]
	}`
	turn2 := parseCanonicalTurn("/v1/chat/completions", []byte(followUp))
	if len(turn2.ToolResults) != 0 {
		t.Fatalf("expected 0 pending ToolResults on normal user follow-up, got %+v", turn2.ToolResults)
	}
	if strings.Count(turn2.ReplayPrompt, "UniqueFinalQuestion") != 1 {
		t.Fatalf("expected UniqueFinalQuestion to appear exactly once in ReplayPrompt, got:\n%s", turn2.ReplayPrompt)
	}
}

func TestMultimodalImageInteractiveTUIAndFallbackAndURLRejection(t *testing.T) {
	// 1. Primary path: Base64 image in Anthropic /v1/messages goes directly through 1x Interactive TUI via temp image file paste (`[Image #1]`)!
	cfgDir := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", cfgDir)
	t.Setenv("APIARY_FORCE_TRANSCRIPT_TUI", "1")
	t.Setenv("APIARY_MOCK_TRANSCRIPT_CLAUDE", "1")

	testExe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	wrapper := filepath.Join(t.TempDir(), "claude-tui-img-mock")
	wrapperScript := fmt.Sprintf("#!/bin/sh\nstty raw -echo 2>/dev/null || true\nexec %q -test.run=^TestHelperMockTranscriptClaude$ -- \"$@\"\n", testExe)
	if err := os.WriteFile(wrapper, []byte(wrapperScript), 0o755); err != nil {
		t.Fatal(err)
	}

	hTUI := NewWorkerHandler(WorkerConfig{
		ClaudeBin:   wrapper,
		DefaultMode: ModeInteractiveTUI,
		MaxActive:   2,
	})
	defer hTUI.Close()
	muxTUI := http.NewServeMux()
	hTUI.Register(muxTUI)

	// "hello-png" in base64 -> "aGVsbG8tcG5n"
	recTUI := httptest.NewRecorder()
	reqTUI := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{
		"model":"claude-sonnet-4-5",
		"messages":[{"role":"user","content":[
			{"type":"image","source":{"type":"base64","media_type":"image/png","data":"aGVsbG8tcG5n"}},
			{"type":"text","text":"inspect this image"}
		]}]
	}`))
	muxTUI.ServeHTTP(recTUI, reqTUI)
	if recTUI.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on 1x interactive TUI image paste, got %d: %s", recTUI.Code, recTUI.Body.String())
	}
	for _, want := range []string{"inspect this image", "images=hello-png"} {
		if !strings.Contains(recTUI.Body.String(), want) {
			t.Fatalf("expected 1x TUI response to contain %q, got:\n%s", want, recTUI.Body.String())
		}
	}

	// 2. Fallback path (`ModePrintFallback`): Base64 image in OpenAI /v1/chat/completions (`data:image/png;base64,...`) -> `--input-format stream-json` stdin.
	dir := t.TempDir()
	fakeClaude := filepath.Join(dir, "claude-img")
	script := "#!/bin/sh\nstdin_payload=$(cat)\nprintf 'args:%s|stdin:%s\\n' \"$*\" \"$stdin_payload\"\n"
	if err := os.WriteFile(fakeClaude, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	h := NewWorkerHandler(WorkerConfig{
		ClaudeBin:   fakeClaude,
		DefaultMode: ModePrintFallback,
		MaxActive:   2,
	})
	defer h.Close()

	mux := http.NewServeMux()
	h.Register(mux)

	recOK := httptest.NewRecorder()
	reqOK := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(`{
		"model":"claude-sonnet-4-5",
		"messages":[{"role":"user","content":[
			{"type":"text","text":"What is in this screenshot?"},
			{"type":"image_url","image_url":{"url":"data:image/png;base64,iVBORw0KGgoAAAANSUhEUg=="}}
		]}]
	}`))
	mux.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for base64 data URI image, got %d: %s", recOK.Code, recOK.Body.String())
	}
	for _, want := range []string{"--input-format stream-json", "iVBORw0KGgoAAAANSUhEUg==", "What is in this screenshot?"} {
		if !strings.Contains(recOK.Body.String(), want) {
			t.Fatalf("expected multimodal stdin to carry %q, got:\n%s", want, recOK.Body.String())
		}
	}

	// 3. External https:// image URL -> explicitly rejected with 400 invalid_request_error (never silently dropped!).
	recBad := httptest.NewRecorder()
	reqBad := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{
		"model":"claude-sonnet-4-5",
		"messages":[{"role":"user","content":[
			{"type":"image","source":{"type":"url","url":"https://example.com/cat.png"}},
			{"type":"text","text":"describe"}
		]}]
	}`))
	muxTUI.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusBadRequest || !strings.Contains(recBad.Body.String(), "unsupported_image_source") {
		t.Fatalf("expected 400 unsupported_image_source for external image URL, got %d: %s", recBad.Code, recBad.Body.String())
	}
}
