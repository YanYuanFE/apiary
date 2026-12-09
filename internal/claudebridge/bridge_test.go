package claudebridge

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestBuildClaudeArgsHardening(t *testing.T) {
	tuiArgs := BuildClaudeArgs(ModeInteractiveTUI, "claude-sonnet-4-5", "/tmp/mcp.json")
	for _, req := range []string{"--tools", "--strict-mcp-config", "--setting-sources", "--permission-mode", "--no-chrome"} {
		if !slices.Contains(tuiArgs, req) {
			t.Fatalf("missing required hardening flag %q in %v", req, tuiArgs)
		}
	}
	if slices.Contains(tuiArgs, "-p") {
		t.Fatalf("interactive TUI mode must not pass -p: %v", tuiArgs)
	}
	printArgs := BuildClaudeArgs(ModePrintFallback, "claude-sonnet-4-5", "/tmp/mcp.json")
	if !slices.Contains(printArgs, "-p") {
		t.Fatalf("print fallback mode must pass -p: %v", printArgs)
	}
}

func TestSlotPoolDualQuotasAndSupersede(t *testing.T) {
	pool := NewSlotPool(1, 2, 50*time.Millisecond)
	if err := pool.AcquireActive(); err != nil {
		t.Fatal(err)
	}
	if err := pool.AcquireActive(); err != ErrActiveQuotaFull {
		t.Fatalf("expected ErrActiveQuotaFull, got %v", err)
	}

	var canceled atomic.Int32
	pc, err := pool.Park("call-1", "sess-1", func() { canceled.Add(1) })
	if err != nil {
		t.Fatalf("Park: %v", err)
	}
	// Parking frees active slot so another turn can run.
	if a, pk := pool.Stats(); a != 0 || pk != 1 {
		t.Fatalf("got active=%d parked=%d, want 0/1", a, pk)
	}

	if err := pool.Wakeup("call-1", []byte(`{"ok":true}`)); err != nil {
		t.Fatalf("Wakeup: %v", err)
	}
	select {
	case got := <-pc.resultCh:
		if string(got) != `{"ok":true}` {
			t.Fatalf("unexpected wakeup payload: %s", got)
		}
	default:
		t.Fatal("expected wakeup payload on resultCh")
	}

	// Supersede cancels stale parked calls for the same session.
	_, err = pool.Park("call-2", "sess-2", func() { canceled.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	if n := pool.SupersedeSession("sess-2"); n != 1 || canceled.Load() != 1 {
		t.Fatalf("expected 1 superseded call, got n=%d canceled=%d", n, canceled.Load())
	}
}

func TestRunMCPStdioToolsCallCallback(t *testing.T) {
	cb := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"content": []map[string]any{{"type": "text", "text": "tool executed on caller"}},
		})
	}))
	defer cb.Close()

	dir := t.TempDir()
	cbFile := filepath.Join(dir, "cb")
	toolsFile := filepath.Join(dir, "tools.json")
	_ = os.WriteFile(cbFile, []byte(cb.URL), 0o600)
	_ = os.WriteFile(toolsFile, []byte(`[{"name":"ReadFile","inputSchema":{"type":"object"}}]`), 0o600)

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"ReadFile","arguments":{"path":"a.go"}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := RunMCP([]string{cbFile, toolsFile}, strings.NewReader(input), &out); err != nil {
		t.Fatalf("RunMCP: %v", err)
	}
	text := out.String()
	if !strings.Contains(text, `"ReadFile"`) || !strings.Contains(text, `"tool executed on caller"`) {
		t.Fatalf("unexpected MCP stdio output:\n%s", text)
	}
}
