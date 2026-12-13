package gateway

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func TestCompactForwardSharesTurnHeadersAndRetryPolicy(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "cmp-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := claudebridge.WorkerSocketPath(dir, "a")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	headers := map[string]string{
		"X-Codex-Turn-Metadata": `{"thread_id":"thread","turn_id":"turn"}`,
		"X-Codex-Turn-State":    "state", "Session-Id": "sid", "version": "0.172.0", "X-Apiary-Gateway-Key-Id": "k",
		"X-OpenAI-Subagent": "review", "X-Codex-Parent-Thread-Id": "parent", "X-OpenAI-Internal-Codex-Responses-Lite": "true",
	}
	server := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for k, v := range headers {
			if r.Header.Get(k) != v {
				t.Errorf("%s=%q", k, r.Header.Get(k))
			}
		}
		if r.Header.Get("X-OpenAI-Actor-Authorization") != "" || r.Header.Get("X-Codex-Installation-Id") != "" {
			t.Error("forwarded unrelated client headers")
		}
		body, _ := io.ReadAll(r.Body)
		if r.URL.Path != "/v1/responses/compact" || strings.Contains(string(body), claudeEnvelope) || !strings.Contains(string(body), "next") {
			t.Errorf("%s %s", r.URL.Path, body)
		}
		w.Header().Set("Retry-After", "42")
		w.WriteHeader(429)
		fmt.Fprint(w, `{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"try later"}}`)
	})}
	go server.Serve(ln)
	defer server.Close()
	forward, purge := NewManagedUnixWorkerForwarder(dir)
	defer purge("a")
	var retry map[string]string
	ctx := context.WithValue(t.Context(), retryHeadersKey{}, &retry)
	req := httptest.NewRequest("POST", "/responses/compact", nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	req.Header.Set("X-OpenAI-Actor-Authorization", "unrelated")
	req.Header.Set("X-Codex-Installation-Id", "unrelated")
	w := httptest.NewRecorder()
	code, retryable := forward(ctx, scheduler.Seat{Provider: provider.ProviderCodex, AccountID: "a"}, req, []byte(`{"model":"gpt-5.5","input":[{"type":"reasoning","encrypted_content":"magpie-claude1:opaque"},{"role":"user","content":"next"}]}`), w)
	if code != 429 || !retryable || w.Body.Len() > 0 || !strings.Contains(fmt.Sprint(retry), "42") {
		t.Fatal(code, retryable, w.Body.String(), retry)
	}
}
