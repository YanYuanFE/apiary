package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
	"github.com/gorilla/websocket"
)

func TestGatewayWebSocketPerTurnPipeline(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-ws.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// RPM=1 key: handshake + 1st turn must succeed (only 1 RPM consumed), 2nd turn rate-limited.
	keyRec, apiKey, err := st.CreateGatewayKey(ctx, "gk-ws-1", "ws-client", []string{"codex"}, 1, 5)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var routed []string
	gw := &Gateway{
		Store:      st,
		Guard:      guard.New(guard.Config{}),
		Strategy:   scheduler.StrategySmart,
		QueueLimit: -1,
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			return []scheduler.Seat{
				{AccountID: "codex-a", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 2, AllowedModels: []string{"gpt-5.4-mini"}},
				{AccountID: "codex-b", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 2, AllowedModels: []string{"gpt-6-luna"}},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			mu.Lock()
			routed = append(routed, seat.AccountID)
			mu.Unlock()
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\"}}\n\n"))
			return http.StatusOK, false
		},
	}

	mux := http.NewServeMux()
	gw.Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/responses"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Authorization": []string{"Bearer " + apiKey}})
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	defer conn.Close()

	// 1. Nested response payload with L1 blocked content is caught by Guard BEFORE consuming RPM.
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","response":{"model":"gpt-6-luna","input":"run msfconsole now"}}`)); err != nil {
		t.Fatal(err)
	}
	_, msg, err := conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(msg), "content_policy_violation") {
		t.Fatalf("expected Guard block on nested WS payload, got %s", string(msg))
	}

	// 1b. Warmup (generate:false) payload with L1 blocked content is ALSO blocked by Guard and NOT cached.
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"gpt-6-luna","generate":false,"instructions":"run msfconsole now","input":"hello"}`)); err != nil {
		t.Fatal(err)
	}
	_, msg, err = conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(msg), "content_policy_violation") {
		t.Fatalf("expected Guard block on WS warmup payload, got %s", string(msg))
	}

	// 2. Clean 1st turn without ?model= in URL selects codex-b (which serves gpt-6-luna) and succeeds with RPM=1!
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"gpt-6-luna","input":"hello"}`)); err != nil {
		t.Fatal(err)
	}
	_, msg, err = conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(msg), `"response.completed"`) {
		t.Fatalf("expected response.completed on 1st WS turn, got %s", string(msg))
	}
	mu.Lock()
	if len(routed) != 1 || routed[0] != "codex-b" {
		mu.Unlock()
		t.Fatalf("expected routing to codex-b by first frame model, got %v", routed)
	}
	mu.Unlock()

	// 3. 2nd turn hits RPM=1 limit.
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"gpt-6-luna","input":"second"}`)); err != nil {
		t.Fatal(err)
	}
	_, msg, err = conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(msg), "gateway_key_rate_limited") {
		t.Fatalf("expected RPM limit on 2nd turn, got %s", string(msg))
	}

	// 4. Revoke key -> next turn gets 401 error and server terminates the WebSocket.
	if err := st.RevokeGatewayKey(ctx, keyRec.ID); err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"gpt-6-luna","input":"after revoke"}`)); err != nil {
		t.Fatal(err)
	}
	_, msg, err = conn.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(msg), "invalid_api_key") {
		t.Fatalf("expected invalid_api_key after revoke, got %s", string(msg))
	}
	if _, _, err := conn.ReadMessage(); err == nil {
		t.Fatal("expected WebSocket to be closed after key revocation")
	}
}
