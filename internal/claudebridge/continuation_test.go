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
)

func TestPrintFallbackReplaysContinuation(t *testing.T) {
	dir := t.TempDir()
	cli, args := filepath.Join(dir, "mock"), filepath.Join(dir, "prompt")
	script := fmt.Sprintf("#!/bin/sh\nfor arg do last=$arg; done\nprintf '%%s' \"$last\" > %q\necho '{\"type\":\"assistant\",\"text\":\"ok\"}'\n", args)
	if err := os.WriteFile(cli, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	h := NewWorkerHandler(WorkerConfig{ClaudeBin: cli})
	defer h.Close()
	turn := parseCanonicalTurn("/v1/messages", []byte(`{"model":"claude-sonnet-4-5","system":"style","messages":[{"role":"user","content":"one"},{"role":"assistant","content":"reply"},{"role":"user","content":"two"}]}`))
	turn.Prompt = turn.latest // a live process or --resume already had the prefix
	rec := httptest.NewRecorder()
	h.runPrintFallback(t.Context(), rec, cli, "continued", turn, nil)
	prompt, err := os.ReadFile(args)
	if err != nil || rec.Code != 200 || string(prompt) != turn.ReplayPrompt || !strings.Contains(string(prompt), "<system_instructions>\nstyle") || !strings.Contains(string(prompt), "[assistant]\nreply") {
		t.Fatalf("print prompt %q, err=%v, response=%d %s", prompt, err, rec.Code, rec.Body.String())
	}
}

func TestToolCompletionPreservesPendingAndAcquiredSiblings(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", dir)
	cli := filepath.Join(dir, "mock")
	if err := os.WriteFile(cli, []byte("#!/bin/sh\nwhile read -r line; do echo ok; done\n"), 0700); err != nil {
		t.Fatal(err)
	}
	h := NewWorkerHandler(WorkerConfig{ClaudeBin: cli})
	defer h.Close()
	const id = "parallel"
	s, err := h.tuiPool.AcquireOrStart(t.Context(), cli, "", "", id, "sonnet", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.pool.Park("other", id, nil); err != nil {
		t.Fatal(err)
	}
	h.finishTUITurn(s, false, true)
	if h.tuiPool.Get(id) != s || s.ParkedSince().IsZero() {
		t.Fatal("partial tool wakeup lost the remaining parked call")
	}
	_, lease, err := h.pool.WakeupLease("other", []byte("ok"))
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	if h.tuiPool.AcquireExisting(id) != s || h.tuiPool.AcquireExisting(id) != s {
		t.Fatal("could not reserve simultaneous wakeups")
	}
	h.finishTUITurn(s, false, true)
	if h.tuiPool.Get(id) != s {
		t.Fatal("first completion closed a process still reserved by a sibling")
	}
	h.finishTUITurn(s, false, true)
	if h.tuiPool.Get(id) != nil || !s.IsClosed() {
		t.Fatal("last completion did not close the unkeyed process")
	}
}

func TestConversationContinuation(t *testing.T) {
	for _, capacity := range []int{4, 1} {
		t.Run(fmt.Sprintf("room-%d", capacity), func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("CLAUDE_CONFIG_DIR", dir)
			t.Setenv("APIARY_FORCE_TRANSCRIPT_TUI", "1")
			t.Setenv("APIARY_MOCK_TRANSCRIPT_CLAUDE", "1")
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			launches := filepath.Join(dir, "launches")
			wrapper := filepath.Join(dir, "mock")
			script := fmt.Sprintf("#!/bin/sh\necho \"$$ $*\" >> %q\nstty raw -echo 2>/dev/null || true\nexec %q -test.run=^TestHelperMockTranscriptClaude$ -- \"$@\"\n", launches, exe)
			if err := os.WriteFile(wrapper, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			h := NewWorkerHandler(WorkerConfig{ClaudeBin: wrapper, MaxProcesses: capacity})
			defer h.Close()
			turn := func(key, client, system string, messages ...string) string {
				var rows []map[string]string
				for i, v := range messages {
					rows = append(rows, map[string]string{"role": []string{"user", "assistant"}[i%2], "content": v})
				}
				b, _ := json.Marshal(map[string]any{"model": "claude-sonnet-4-5", "system": system, "messages": rows})
				req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewReader(b))
				req.Header.Set("X-Apiary-Gateway-Key-Id", key)
				req.Header.Set("X-Apiary-Conversation", client)
				w := httptest.NewRecorder()
				h.handleMessages(w, req)
				var out struct{ Content []struct{ Text string } }
				if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || len(out.Content) == 0 {
					t.Fatalf("%d %s", w.Code, w.Body.String())
				}
				return out.Content[0].Text
			}
			first := turn("k", "chat", "style", "one")
			if capacity == 1 {
				turn("k", "other", "style", "unrelated")
			}
			second := turn("k", "chat", "style", "one", first, "two")
			if second != "transcript-reply(two)" {
				t.Fatalf("unexpected replay %q", second)
			}
			logs, _ := os.ReadFile(launches)
			if capacity == 4 && bytes.Count(logs, []byte("\n")) != 1 {
				t.Fatalf("started several processes %s", logs)
			}
			if capacity == 1 && !bytes.Contains(logs, []byte("--resume ")) {
				t.Fatalf("missing --resume %s", logs)
			}
			for _, args := range [][4]string{{"k2", "chat", "style", second}, {"k", "chat2", "style", second}, {"k", "chat", "other", second}, {"k", "chat", "style", "edited"}} {
				got := turn(args[0], args[1], args[2], "one", first, "two", args[3], "three")
				if !strings.Contains(got, "conversation_history") || !strings.Contains(got, args[3]) {
					t.Fatalf("wrong conversation %q", got)
				}
			}
			if got := turn("k", "chat", "style", "one", first, "two", second, "three"); got != "transcript-reply(three)" {
				t.Fatal(got)
			}
			if got := turn("k", "chat", "style", "one", first, "two", second, "branch"); got != "transcript-reply(branch)" {
				t.Fatal(got)
			}
		})
	}
}
