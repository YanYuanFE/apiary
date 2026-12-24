package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/agybridge"
	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func TestAgyGatewayReissuedCalls(t *testing.T) {
	const model = "agy/gemini-4-neon"
	const path = "/v1/chat/completions"
	payload := `{"model":"agy/gemini-4-neon","messages":[{"role":"user","content":"read"},{"role":"assistant","tool_calls":[{"type":"function","id":"a-new","function":{"name":"get","arguments":"{\"v\":{\"x\":1}}"}},{"type":"function","id":"b-new","function":{"name":"get","arguments":"{\"v\":{\"x\":2}}"}}]},{"role":"tool","tool_call_id":"b-new","content":"second"},{"role":"tool","tool_call_id":"a-new","content":"first"}]}`
	want := "agysess_first"
	gw, key, _ := parityGateway(t, provider.ProviderAgy, func(ctx context.Context, seat scheduler.Seat, r *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
		if got := getInternalSessionID(ctx); got != want {
			t.Errorf("wrong wake route %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}]}`)
		return 200, false
	})
	k, err := gw.Store.LookupGatewayKey(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	hint := hashSessionAffinityKey(k.ID, "same-chat")
	digest, _ := agybridge.ToolResultMatch([]byte(payload), agybridge.ToolScope(k.ID, hint))
	if digest == "" {
		t.Fatal("no proof")
	}
	register := func(run string) {
		for i, id := range []string{"a", "b"} {
			gw.registerParkedCall(k.ID, id+run, "a", "agysess_"+run, model, "a"+run, time.Minute, toolProof{digest, i})
		}
	}
	register("first")
	if mapped := gw.remapToolIDs(k.ID, "other-session", model, path, []byte(payload), []string{"a-new", "b-new"}); mapped != nil {
		t.Fatal("cross-session match")
	}
	ids := []string{"b-new", "a-new"}
	if mapped := gw.remapToolIDs(k.ID, hint, model, path, []byte(payload), ids); strings.Join(mapped, ",") != "bfirst,afirst" {
		t.Fatal(mapped)
	}
	if mapped := gw.remapToolIDs("other", "", model, path, []byte(payload), ids); mapped != nil {
		t.Fatal("cross-key route")
	}
	if mapped := gw.remapToolIDs(k.ID, hint, model, path, []byte(strings.Replace(payload, "read", "edited", 1)), ids); mapped != nil {
		t.Fatal("edited prefix")
	}
	rec := parityPost(gw, key, path, payload)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "done") {
		t.Fatalf("%d %s", rec.Code, rec.Body.String())
	}
	notes := strings.TrimSuffix(payload, "]}") + `,{"role":"assistant","content":"saved"},{"role":"user","content":"what next?"}]}`
	want = "agysess_notes"
	register("notes")
	if rec := parityPost(gw, key, path, notes); rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body.String())
	}
	want = ""
	if rec := parityPost(gw, key, path, notes); rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body.String())
	}
	resp := `{"model":"agy/gemini-4-neon","input":[{"type":"function_call","call_id":"aresp","name":"get","arguments":"{}"},{"type":"function_call","call_id":"bresp","name":"get","arguments":"{}"},{"type":"function_call_output","call_id":"aresp","output":"1"},{"type":"function_call_output","call_id":"bresp","output":"2"},{"role":"assistant","type":"message","content":"saved"},{"role":"user","content":"what next?"}]}`
	want = "agysess_resp"
	register("resp")
	if rec := parityPost(gw, key, "/v1/responses", resp); rec.Code != 200 {
		t.Fatal(rec.Code, rec.Body.String())
	}
	register("other")
	register("another")
	if mapped := gw.remapToolIDs(k.ID, hint, model, path, []byte(payload), ids); mapped != nil {
		t.Fatal("ambiguous live calls")
	}
}

func TestAgyParallelToolImages(t *testing.T) {
	const model = "agy/gemini-4-neon"
	if m := geminiModelObject(provider.ModelOption{ID: model, Provider: provider.ProviderAgy}); m["inputTokenLimit"] != 1048576 {
		t.Fatal(m)
	}
	translated := protocolTranslation{agyTools: true, liveTools: true}
	messages, _, err := translated.request(provider.ProtocolMessages, provider.ProtocolChat, []byte(`{"model":"agy/gemini-4-neon","messages":[{"role":"assistant","content":[{"type":"tool_use","name":"get","id":"a","input":{}},{"type":"tool_use","name":"get","id":"b","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","is_error":true,"content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"YQ=="}}]},{"type":"tool_result","tool_use_id":"b","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"Yg=="}}]}]}]}`), model)
	if err != nil {
		t.Fatal(err)
	}
	gemini, _, err := geminiToOpenAIChat([]byte(`{"contents":[{"role":"model","parts":[{"functionCall":{"id":"a","name":"get","args":{}}},{"functionCall":{"id":"b","name":"get","args":{}}}]},{"role":"user","parts":[{"functionResponse":{"id":"a","name":"get","response":{},"parts":[{"inlineData":{"mimeType":"image/png","data":"YQ=="}}]}},{"functionResponse":{"id":"b","name":"get","response":{},"parts":[{"inlineData":{"mimeType":"image/png","data":"Yg=="}}]}}]}]}`), "gemini-3.8-flash", false)
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string][]byte{"messages": messages, "gemini": gemini} {
		var q struct {
			Messages []struct {
				Role    string
				ID      string `json:"tool_call_id"`
				Content json.RawMessage
				IsError bool `json:"is_error"`
			}
		}
		if err := json.Unmarshal(body, &q); err != nil {
			t.Fatal(err)
		}
		images := map[string]string{}
		for _, msg := range q.Messages {
			if msg.Role == "tool" {
				if name == "messages" && msg.ID == "a" && !msg.IsError {
					t.Fatalf("lost error %s", body)
				}
				images[msg.ID] = string(msg.Content)
			}
		}
		if !strings.Contains(images["a"], "YQ==") || strings.Contains(images["a"], "Yg==") || !strings.Contains(images["b"], "Yg==") || strings.Contains(images["b"], "YQ==") {
			t.Fatalf("%s images %s", name, body)
		}
	}
}

func TestAgyStreamRefusalMetadata(t *testing.T) {
	for _, status := range []int{403, 429} {
		s := fmt.Sprintf(": working\n\ndata: {\"type\":\"error\",\"error\":{\"code\":\"agy_quota_reached\",\"status\":%d,\"noRetry\":%t,\"message\":\"limit\",\"resets_in_seconds\":91}}\n\ndata: [DONE]\n\n", status, status == 403)
		peek := peekSSEBeforeCommit(strings.NewReader(s))
		if peek.status != status || !peek.failed || peek.started || peek.failure == nil || peek.failure.NoRetry != (status == 403) || peek.failure.ResetsInSeconds != 91 {
			t.Fatalf("%+v", peek)
		}
	}
	var got *provider.UsageReport
	reportAgyQuota(func(r *provider.UsageReport) { got = r }, "gemini-4-neon", "agy_quota_reached", 91)
	if got == nil || len(got.Windows) != 1 || got.Windows[0].Pool != "Gemini" || got.Windows[0].Utilization != 100 {
		t.Fatal(got)
	}
}

func TestAgyResetSurvivesSeatExhaustion(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "agy-retry-")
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
	server := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `: working

data: {"type":"error","error":{"status":429,"code":"agy_quota_reached","message":"limit","resets_in_seconds":123}}

data: [DONE]

`)
	})}
	go server.Serve(ln)
	defer server.Close()
	fwd, purge := NewManagedUnixWorkerForwarder(dir)
	defer purge("a")
	gw, key, _ := parityGateway(t, provider.ProviderAgy, fwd)
	const request = `{"model":"agy/gemini-4-neon","messages":[{"role":"user","content":"hi"}],"stream":true}`
	out := parityPost(gw, key, "/v1/chat/completions", request)
	if out.Code != 429 || out.Header().Get("Retry-After") != "123" {
		t.Fatal(out.Code, out.Header(), out.Body.String())
	}
	// Simulate the first heartbeat before the worker returns its headers.
	withHeartbeat := func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
		if err := ctx.Value(heldStreamKey{}).(*heldStream).keepAlive(); err != nil {
			t.Fatal(err)
		}
		return fwd(ctx, seat, r, body, w)
	}
	gw, key, _ = parityGateway(t, provider.ProviderAgy, withHeartbeat)
	out = parityPost(gw, key, "/v1/chat/completions", request)
	if out.Code != 200 || !strings.Contains(out.Body.String(), ": keepalive") || !strings.Contains(out.Body.String(), `"resets_in_seconds":123`) || !strings.Contains(out.Body.String(), `"status":429`) {
		t.Fatal(out.Code, out.Body.String())
	}
}

func TestAgyModelUnservedFailover(t *testing.T) {
	dir, err := os.MkdirTemp("", "apiary-agy-unserved-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)

	var tried []string
	startWorker := func(id string, handler http.HandlerFunc) func() {
		path := claudebridge.WorkerSocketPath(dir, id)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		ln, err := net.Listen("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		srv := &http.Server{Handler: handler}
		go srv.Serve(ln)
		return func() { _ = srv.Close() }
	}

	stopA := startWorker("a", func(w http.ResponseWriter, r *http.Request) {
		tried = append(tried, "a")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":{"type":"invalid_request_error","code":"agy_model_unserved","message":"agy-tui: model gemini-4-neon is not available to this agy account"}}`)
	})
	defer stopA()
	stopB := startWorker("b", func(w http.ResponseWriter, r *http.Request) {
		tried = append(tried, "b")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, `{"id":"ok","object":"chat.completion","model":"gemini-4-neon","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`)
	})
	defer stopB()

	fwd, purge := NewManagedUnixWorkerForwarder(dir)
	defer purge("a")
	defer purge("b")
	gw, key, _ := parityGateway(t, provider.ProviderAgy, fwd)
	gw.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
		return []scheduler.Seat{
			{AccountID: "a", Provider: provider.ProviderAgy, Status: hive.StatusReady, MaxActive: 2},
			{AccountID: "b", Provider: provider.ProviderAgy, Status: hive.StatusReady, MaxActive: 2},
		}, nil
	}
	out := parityPost(gw, key, "/v1/chat/completions", `{"model":"agy/gemini-4-neon","messages":[{"role":"user","content":"hi"}]}`)
	if out.Code != http.StatusOK || !strings.Contains(out.Body.String(), `"content":"ok"`) {
		t.Fatalf("expected failover from a to b with 200 OK, got %d body=%s tried=%v", out.Code, out.Body.String(), tried)
	}
	if len(tried) != 2 {
		t.Fatalf("expected both a and b tried, got %v", tried)
	}

	// When the only eligible account does not serve the model, return 400 agy_model_unserved.
	gwSingle, keySingle, _ := parityGateway(t, provider.ProviderAgy, fwd)
	outSingle := parityPost(gwSingle, keySingle, "/v1/chat/completions", `{"model":"agy/gemini-4-neon","messages":[{"role":"user","content":"hi"}]}`)
	if outSingle.Code != http.StatusBadRequest || !strings.Contains(outSingle.Body.String(), `"agy_model_unserved"`) {
		t.Fatalf("expected 400 agy_model_unserved when no seat serves model, got %d body=%s", outSingle.Code, outSingle.Body.String())
	}

	// Mixed failures: earlier seat 503 must not be masked by a later seat's 400 agy_model_unserved.
	stopC := startWorker("c", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"error":{"type":"overloaded_error","code":"agy_retry_aborted","message":"upstream unavailable"}}`)
	})
	defer stopC()
	defer purge("c")
	gwMix, keyMix, _ := parityGateway(t, provider.ProviderAgy, fwd)
	gwMix.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
		return []scheduler.Seat{
			{AccountID: "c", Provider: provider.ProviderAgy, Status: hive.StatusReady, MaxActive: 2},
			{AccountID: "a", Provider: provider.ProviderAgy, Status: hive.StatusReady, MaxActive: 2},
		}, nil
	}
	outMix := parityPost(gwMix, keyMix, "/v1/chat/completions", `{"model":"agy/gemini-4-neon","messages":[{"role":"user","content":"hi"}]}`)
	if outMix.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 preserved over later agy_model_unserved, got %d body=%s", outMix.Code, outMix.Body.String())
	}

	// Committed stream emitting late agy_model_unserved must NOT append a second JSON error body (P0).
	stopD := startWorker("d", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\n")
		fmt.Fprint(w, "data: {\"type\":\"error\",\"error\":{\"status\":400,\"code\":\"agy_model_unserved\",\"message\":\"swapped\"}}\n\ndata: [DONE]\n\n")
	})
	defer stopD()
	defer purge("d")
	gwStream, keyStream, _ := parityGateway(t, provider.ProviderAgy, fwd)
	gwStream.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
		return []scheduler.Seat{{AccountID: "d", Provider: provider.ProviderAgy, Status: hive.StatusReady, MaxActive: 2}}, nil
	}
	outStream := parityPost(gwStream, keyStream, "/v1/chat/completions", `{"model":"agy/gemini-4-neon","messages":[{"role":"user","content":"hi"}],"stream":true}`)
	if strings.Count(outStream.Body.String(), "agy_model_unserved") != 1 {
		t.Fatalf("committed SSE must not double-write agy_model_unserved: %s", outStream.Body.String())
	}
}
