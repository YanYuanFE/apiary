package codexbridge

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func seedCodexAuth(t *testing.T, dir string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(AuthFilePath(dir)), 0o700); err != nil {
		t.Fatal(err)
	}
	// Minimal JWT-like access token + future expiry so Token() uses it directly without refresh.
	raw := `{"tokens":{"access_token":"test-access-token","account_id":"acct_test","refresh_token":"rt_test"},"expires_at":"2099-01-01T00:00:00Z"}`
	if err := os.WriteFile(AuthFilePath(dir), []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestCodexResponsesCompactAndWebSocket(t *testing.T) {
	volDir := t.TempDir()
	seedCodexAuth(t, volDir)

	var seenTrigger bool
	var seenWSInputLen int

	upSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			conn, err := wsUpgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			mt, msg, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var frame map[string]any
			_ = json.Unmarshal(msg, &frame)
			if inp, ok := frame["input"].([]any); ok {
				seenWSInputLen = len(inp)
			}
			_ = conn.WriteMessage(mt, []byte(`{"type":"response.completed","response":{"id":"resp_ws_1","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ws-ok"}]}]}}`))
			return
		}
		raw, _ := io.ReadAll(r.Body)
		if strings.Contains(string(raw), `"compaction_trigger"`) {
			seenTrigger = true
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_cmp_1\",\"created_at\":1700000000,\"output\":[{\"type\":\"compaction\",\"encrypted_content\":\"enc_abc\"}],\"usage\":{\"input_tokens\":50,\"output_tokens\":10,\"input_tokens_details\":{\"cached_tokens\":25}}}}\n\n"))
	}))
	defer upSrv.Close()

	h := NewWorkerHandler(Config{
		VolumeDir:    volDir,
		CodexBaseURL: upSrv.URL,
		HTTPClient:   upSrv.Client(),
	})
	h.basePrompts["gpt-6-luna"] = "base"

	mux := http.NewServeMux()
	h.Register(mux)
	workerSrv := httptest.NewServer(mux)
	defer workerSrv.Close()

	// 1. POST /v1/responses/compact appends compaction_trigger and returns response.compaction.
	req, _ := http.NewRequest(http.MethodPost, workerSrv.URL+"/v1/responses/compact",
		bytes.NewBufferString(`{"model":"gpt-6-luna","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"summarize"}]}]}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !seenTrigger {
		t.Fatalf("compact failed: status=%d seenTrigger=%v body=%s", resp.StatusCode, seenTrigger, string(body))
	}
	var cmp struct {
		Object string            `json:"object"`
		Output []json.RawMessage `json:"output"`
	}
	if err := json.Unmarshal(body, &cmp); err != nil {
		t.Fatal(err)
	}
	if cmp.Object != "response.compaction" || len(cmp.Output) != 2 {
		t.Fatalf("unexpected compaction reply: %s", string(body))
	}

	// 2. GET /v1/responses WebSocket normalizes response.create and saves completed history.
	wsURL := "ws" + strings.TrimPrefix(workerSrv.URL, "http") + "/v1/responses"
	hdr := http.Header{"X-Apiary-Gateway-Key-Id": []string{"gk-ws-test"}}
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, hdr)
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer conn.Close()
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"gpt-6-luna","input":"ping","temperature":0.5}`)); err != nil {
		t.Fatal(err)
	}
	_, reply, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(reply), `"resp_ws_1"`) || seenWSInputLen != 1 {
		t.Fatalf("unexpected ws reply=%s seenWSInputLen=%d", string(reply), seenWSInputLen)
	}
	// History from WS turn should be saved under gk-ws-test.
	if items, _, ok := sharedPrevResponses.Get("gk-ws-test", "resp_ws_1", time.Now()); !ok || len(items) != 2 {
		t.Fatalf("expected WS turn history to be cached, ok=%v len=%d", ok, len(items))
	}
}
