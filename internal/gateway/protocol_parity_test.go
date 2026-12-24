package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
	"github.com/gorilla/websocket"
)

func parityGateway(t *testing.T, p provider.ProviderName, forward Forwarder) (*Gateway, string, string) {
	t.Helper()
	st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	key := func(id string) string {
		_, k, e := st.CreateGatewayKey(t.Context(), id, id, nil, 0, 0)
		if e != nil {
			t.Fatal(e)
		}
		return k
	}
	return &Gateway{Store: st, Guard: guard.New(guard.Config{}), Forward: forward, QueueLimit: -1, SeatsFunc: func(context.Context) ([]scheduler.Seat, error) {
		return []scheduler.Seat{{AccountID: "a", Provider: p, Status: hive.StatusReady, MaxActive: 2}}, nil
	}}, key("one"), key("two")
}
func parityPost(gw *Gateway, key, path, body string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	gw.Register(mux)
	req := httptest.NewRequest("POST", path, strings.NewReader(body))
	req.Header.Set("x-api-key", key)
	req.Header.Set("Session-Id", "same-chat")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}
func TestBareModelRequiresProviderSupport(t *testing.T) {
	for _, tc := range []struct {
		model string
		p     provider.ProviderName
		want  bool
	}{
		{"claude-sonnet-4-5", provider.ProviderCodex, false},
		{"gpt-5.4", provider.ProviderGrok, false},
		{"claude-sonnet-5-5", provider.ProviderAgy, true},
		{"gemini-3.8-flash", provider.ProviderAgy, true},
		{"gpt-6-luna", provider.ProviderCodex, true},
	} {
		t.Run(string(tc.p)+"/"+tc.model, func(t *testing.T) {
			chosen := false
			gw, k, _ := parityGateway(t, tc.p, func(_ context.Context, s scheduler.Seat, _ *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
				chosen = true
				w.WriteHeader(200)
				return 200, false
			})
			rec := parityPost(gw, k, "/v1/messages", fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hello"}]}`, tc.model))
			if chosen != tc.want || (rec.Code == 200) != tc.want {
				t.Fatalf("chosen=%v, status=%d %s", chosen, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestResponsesHistoryAcrossProtocols(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			calls := 0
			gw, key, other := parityGateway(t, provider.ProviderClaudeCode, func(_ context.Context, s scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
				calls++
				converted, _, err := TranslateRequestBody(provider.ProtocolResponses, provider.ProtocolMessages, body, "")
				if err != nil {
					t.Fatal(err)
				}
				if calls == 2 {
					for _, want := range []string{"question1", "answer1", "question2"} {
						if !strings.Contains(string(converted), want) {
							t.Fatalf("lost %q in %s", want, converted)
						}
					}
				}
				output := fmt.Sprintf(`{"id":"resp%d","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer%d"}]}]}`, calls, calls)
				if stream {
					w.Header().Set("Content-Type", "text/event-stream")
					data := "event: response.completed\r\ndata: {\"type\":\"response.completed\",\"response\":" + output + "}\r\n\r\n"
					for i := 0; i < len(data); i += 7 {
						w.Write([]byte(data[i:min(i+7, len(data))]))
					}
				} else {
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, output)
				}
				return 200, false
			})
			post := func(k, input, extra string) int {
				return parityPost(gw, k, "/v1/responses", fmt.Sprintf(`{"model":"claude-sonnet-4-5","stream":%t,"input":%q%s}`, stream, input, extra)).Code
			}
			if post(key, "question1", "") != 200 {
				t.Fatal("initial turn")
			}
			if post(other, "question2", `,"previous_response_id":"resp1"`) != 400 || calls != 1 {
				t.Fatal("wrong scope")
			}
			if post(key, "question2", `,"previous_response_id":"resp1","store":false`) != 200 || calls != 2 {
				t.Fatal("continuation failed")
			}
			if post(key, "question3", `,"previous_response_id":"resp2"`) != 400 || calls != 2 {
				t.Fatal("store false ignored")
			}
		})
	}
}

func convertedSSE(src, dst provider.Protocol, raw string, stream bool) string {
	resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(raw))}
	rec := httptest.NewRecorder()
	TranslateUpstreamResponse(context.Background(), dst, src, "model", stream, resp, rec, nil, nil, nil)
	return rec.Body.String()
}

func TestResponsesStreamLifecycle(t *testing.T) {
	wire := convertedSSE(provider.ProtocolMessages, provider.ProtocolResponses, `data: {"type":"content_block_delta","delta":{"type":"thinking_delta","thinking":"hmm"}}

data: {"type":"content_block_delta","delta":{"type":"text_delta","text":"checking"}}

data: {"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"call1","name":"check","input":{"city":"Berlin"}}}

data: {"type":"message_stop"}

`, true)
	var events []string
	var items []any
	var last map[string]any
	for line := range strings.SplitSeq(wire, "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var event map[string]any
		if err := json.Unmarshal([]byte(line[6:]), &event); err != nil {
			t.Fatal(err)
		}
		if event["sequence_number"] != float64(len(events)) {
			t.Fatalf("sequence: %s", line)
		}
		typ := event["type"].(string)
		events = append(events, typ)
		if typ == "response.output_item.done" {
			if event["output_index"] != float64(len(items)) {
				t.Fatal(event)
			}
			items = append(items, event["item"])
		}
		if typ == "response.completed" {
			last = event["response"].(map[string]any)
		}
	}
	if len(items) != 3 || !reflect.DeepEqual(items, last["output"]) || !strings.Contains(wire, `"annotations":[]`) || !strings.Contains(wire, "Berlin") {
		t.Fatal(wire)
	}
	for _, ev := range []string{"response.in_progress", "response.reasoning_summary_part.done", "response.output_text.done", "response.content_part.done", "response.function_call_arguments.done"} {
		if !slices.Contains(events, ev) {
			t.Fatalf("missing %s: %v", ev, events)
		}
	}
	cut := convertedSSE(provider.ProtocolChat, provider.ProtocolResponses, "data: {\"choices\":[{\"finish_reason\":\"length\",\"delta\":{\"content\":\"half\"}}]}\n\n", true)
	if !strings.Contains(cut, "response.incomplete") || strings.Contains(cut, "response.completed") {
		t.Fatal(cut)
	}
}
func TestResponsesDoneOnlyAndParallelCalls(t *testing.T) {
	raw := `data: {"type":"response.output_item.added","output_index":0,"item":{"id":"fc1","type":"function_call","name":"one","call_id":"call1"}}

data: {"type":"response.output_item.added","output_index":1,"item":{"id":"fc2","type":"function_call","name":"two","call_id":"call2"}}

data: {"type":"response.function_call_arguments.delta","output_index":1,"delta":"{\"b\":2}"}

data: {"type":"response.function_call_arguments.done","item_id":"fc1","arguments":"{\"a\":1}"}

data: {"type":"response.output_item.done","output_index":1,"item":{"id":"fc2","type":"function_call","name":"two","call_id":"call2","arguments":"{\"b\":2}"}}

data: {"type":"response.completed","response":{"output":[{"id":"fc1","type":"function_call","name":"one","call_id":"call1","arguments":"{\"a\":1}"},{"id":"fc2","type":"function_call","name":"two","call_id":"call2","arguments":"{\"b\":2}"},{"id":"msg","type":"message","content":[{"type":"output_text","text":"complete only"}]}]}}

`
	out := convertedSSE(provider.ProtocolResponses, provider.ProtocolMessages, raw, false)
	for _, v := range []string{`"a":1`, `"b":2`, "complete only", "call1", "call2"} {
		if strings.Count(out, v) != 1 {
			t.Fatalf("lost or repeated %s: %s", v, out)
		}
	}
}

func TestMessagesParallelBlocksAreSequential(t *testing.T) {
	wire := convertedSSE(provider.ProtocolChat, provider.ProtocolMessages, `data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"first","function":{"name":"one","arguments":"{"}},{"index":1,"id":"second","function":{"name":"two","arguments":"{}"}}]}}]}

data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"}"}}]},"finish_reason":"tool_calls"}]}

`, true)
	var open bool
	count := 0
	for line := range strings.SplitSeq(wire, "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var e struct {
			Type  string
			Index int
		}
		if err := json.Unmarshal([]byte(line[6:]), &e); err != nil {
			t.Fatal(err)
		}
		switch e.Type {
		case "content_block_start":
			if open || e.Index != count {
				t.Fatal(wire)
			}
			open = true
		case "content_block_delta":
			if !open || e.Index != count {
				t.Fatal(wire)
			}
		case "content_block_stop":
			if !open || e.Index != count {
				t.Fatal(wire)
			}
			open = false
			count++
		}
	}
	if count != 2 || open {
		t.Fatal(wire)
	}
}

func TestFileToolAndFormatTranslation(t *testing.T) {
	raw := []byte(`{"input":[{"role":"user","content":[{"type":"input_file","filename":"paper.pdf","file_data":"data:application/pdf;base64,JVBERg=="}]},{"type":"function_call","name":"a","call_id":"1","arguments":"{}"},{"type":"function_call","name":"b","call_id":"2","arguments":"{}"},{"type":"function_call_output","call_id":"1","output":"hello"},{"type":"function_call_output","call_id":"2","output":"world"}],"tools":[{"type":"function","name":"a","strict":true}],"parallel_tool_calls":false,"text":{"format":{"type":"json_object"}}}`)
	for _, proto := range []provider.Protocol{provider.ProtocolMessages, provider.ProtocolChat} {
		b, _, err := TranslateRequestBody(provider.ProtocolResponses, proto, raw, "model")
		if err != nil {
			t.Fatal(err)
		}
		ir, err := ParseIRRequest(proto, b)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), "JVBERg==") || len(ir.Messages) < 3 || ir.Messages[1].Role != "assistant" || len(ir.Messages[1].Parts) != 2 || ir.Format == nil || !strings.Contains(string(b), `"strict":true`) {
			t.Fatalf("%s: %s", proto, b)
		}
		back, err := EncodeIRRequest(provider.ProtocolResponses, ir)
		if err != nil || !strings.Contains(string(back), `"parallel_tool_calls":false`) || !strings.Contains(string(back), "data:application/pdf;base64,JVBERg==") {
			t.Fatalf("%s: %v %s", proto, err, back)
		}
	}
}

func TestStoreOffOnlyFollowsSameSocket(t *testing.T) {
	calls := make(chan string, 4)
	gw, key, _ := parityGateway(t, provider.ProviderCodex, func(_ context.Context, _ scheduler.Seat, _ *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
		calls <- string(b)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_ws\",\"output\":[{\"role\":\"assistant\",\"content\":\"answer\"}]}}\n\n")
		return 200, false
	})
	mux := http.NewServeMux()
	gw.Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	dial := func() *websocket.Conn {
		c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/responses", http.Header{"Authorization": {"Bearer " + key}})
		if err != nil {
			t.Fatal(err)
		}
		c.SetReadDeadline(time.Now().Add(4 * time.Second))
		return c
	}
	send := func(c *websocket.Conn, prev, question string) string {
		err := c.WriteJSON(map[string]any{"type": "response.create", "model": "gpt-5.4-mini", "store": false, "input": question, "previous_response_id": prev})
		if err != nil {
			t.Fatal(err)
		}
		var event struct{ Type string }
		if err := c.ReadJSON(&event); err != nil {
			t.Fatal(err)
		}
		return event.Type
	}
	a, b := dial(), dial()
	defer a.Close()
	defer b.Close()
	if ev := send(a, "", "first"); ev != "response.completed" {
		t.Fatal(ev)
	}
	<-calls
	if ev := send(b, "resp_ws", "cross"); ev != "error" {
		t.Fatal(ev)
	}
	if ev := send(a, "resp_ws", "next"); ev != "response.completed" {
		t.Fatal(ev)
	}
	got := <-calls
	if !strings.Contains(got, "answer") || !strings.Contains(got, "first") || !strings.Contains(got, "next") || strings.Contains(got, "previous_response_id") {
		t.Fatal(got)
	}
}

func TestHistoryLifetimeAndGroupIsolation(t *testing.T) {
	var h responseHistory
	scope := historyScope{key: "key", group: "a"}
	h.put(&historyTurn{scope: scope, input: []byte(`{"role":"user","content":"x"}`)}, "r1", nil)
	parent := h.get(scope, "r1")
	if parent == nil || h.get(historyScope{key: "key", group: "b"}, "r1") != nil {
		t.Fatal("group isolation")
	}
	h.put(&historyTurn{scope: scope, parent: parent}, "r2", nil)
	parent.expires = time.Now().Add(-time.Second)
	if h.get(scope, "r1") != nil || h.get(scope, "r2") == nil || parent.chunks[0].refs != 1 {
		t.Fatal("parent eviction")
	}
	for i := range historyEntries {
		h.put(&historyTurn{scope: scope}, fmt.Sprint(i), nil)
	}
	if h.get(scope, "r2") != nil || len(h.byID) != historyEntries || parent.chunks[0].refs != 0 {
		t.Fatal("history not bounded")
	}
}

func TestSmartSimultaneousClaimsUseLiveLoad(t *testing.T) {
	tr := NewPodLoadTracker()
	req := scheduler.RequestContext{Provider: provider.ProviderAgy, Model: "gemini-3.8-flash", Now: time.Now()}
	seats := []scheduler.Seat{
		{AccountID: "a", Provider: req.Provider, Status: hive.StatusReady, MaxActive: 16},
		{AccountID: "b", Provider: req.Provider, Status: hive.StatusReady, MaxActive: 16},
	}
	// All callers saw the same idle snapshot. Hold each claim until all have picked.
	releases := make(chan func(), 16)
	for range cap(releases) {
		go func() {
			_, release, ok := pickAndAcquire(seats, req, scheduler.StrategySmart, tr, false, nil)
			if !ok {
				t.Error("failed to claim available account")
			}
			releases <- release
		}()
	}
	for range cap(releases) {
		if release := <-releases; release != nil {
			defer release()
		}
	}
	for _, s := range seats {
		if active, _ := tr.Counts(s.AccountID); active != 8 || s.ActiveConcurrency != 0 {
			t.Errorf("%s active=%d snapshot=%d", s.AccountID, active, s.ActiveConcurrency)
		}
	}
}

func TestDrainAdvancesOnlyOnQuotaOrCreditFailure(t *testing.T) {
	for _, tc := range []struct {
		code   string
		status int
		want   string
	}{
		{"agy_quota_reached", 429, "abb"},
		{"agy_credits_low", 429, "abb"},
		{"agy_quota_reached", 200, "ab"},
		{"agy_rate_limited", 200, "aa"},
		{"usage_limit_reached", 429, "abb"},
		{"billing_error", 402, "abb"},
		{"agy_rate_limited", 429, "aba"},
		{"hive_busy", 429, "aba"},
	} {
		t.Run(fmt.Sprintf("%s-%d", tc.code, tc.status), func(t *testing.T) {
			var tried string
			gw, key, _ := parityGateway(t, provider.ProviderAgy, func(ctx context.Context, s scheduler.Seat, _ *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
				tried += s.AccountID
				if len(tried) == 1 {
					if tc.status == 200 {
						// Committed SSE errors can only affect subsequent requests.
						w.Header().Set("Content-Type", "text/event-stream")
						fmt.Fprintf(w, "data: {\"type\":\"error\",\"error\":{\"code\":%q,\"message\":\"refused\"}}\n\n", tc.code)
						return 200, false
					}
					getErrorCallback(ctx)(tc.code, "refused", "")
					return tc.status, true
				}
				w.WriteHeader(200)
				return 200, false
			})
			gw.Strategy = scheduler.StrategyDrain
			gw.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
				return []scheduler.Seat{
					{AccountID: "a", Provider: provider.ProviderAgy, Status: hive.StatusReady},
					{AccountID: "b", Provider: provider.ProviderAgy, Status: hive.StatusReady},
				}, nil
			}
			mux := http.NewServeMux()
			gw.Register(mux)
			for range 2 {
				// No session affinity. The second request observes the drain cursor.
				r := httptest.NewRequest("POST", "/v1/messages", strings.NewReader(`{"model":"agy/gemini-3.8-flash","messages":[{"role":"user","content":"hi"}]}`))
				r.Header.Set("x-api-key", key)
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, r)
				if rec.Code != 200 {
					t.Fatalf("%d %s", rec.Code, rec.Body.String())
				}
			}
			if tried != tc.want {
				t.Fatalf("tried %s, want %s", tried, tc.want)
			}
		})
	}
}

func TestFastestUsesMeasuredFirstToken(t *testing.T) {
	tr := NewPodLoadTracker()
	tr.speed.record("a", "", 120, 0, 0, time.Now())
	tr.speed.record("b", "", 50, 0, 0, time.Now())
	req := scheduler.RequestContext{Provider: provider.ProviderCodex}
	seats := []scheduler.Seat{{Provider: req.Provider, AccountID: "a", Status: hive.StatusReady}, {Provider: req.Provider, AccountID: "b", Status: hive.StatusReady}}
	got, release, ok := pickAndAcquire(seats, req, scheduler.StrategyFastest, tr, false, nil)
	if !ok || got.AccountID != "b" {
		t.Fatal(got)
	}
	release()
}

func TestResponsesToolRoundTripOverWorkerSocket(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "apiary-worker-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	sock := claudebridge.WorkerSocketPath(dir, "a")
	if err := os.MkdirAll(filepath.Dir(sock), 0700); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	headers := make(chan http.Header, 2)
	srv := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if r.URL.Path != "/v1/messages" {
			t.Error(r.URL.Path)
		}
		headers <- r.Header.Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		if !strings.Contains(string(b), "tool_result") {
			fmt.Fprint(w, `: apiary-parked call_id=toolu_xyz session_id=worker_session

data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_xyz","name":"weather","input":{"city":"Shanghai"}}}

data: {"type":"message_stop"}

`)
			return
		}
		for _, v := range []string{"weather", "Shanghai", "sunny", "toolu_xyz", "tool_use", "explain now"} {
			if !strings.Contains(string(b), v) {
				t.Errorf("missing %q: %s", v, b)
			}
		}
		fmt.Fprint(w, `data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"sunny today"}}

data: {"type":"message_stop"}

`)
	})}
	go srv.Serve(ln)
	defer srv.Close()
	fwd, closeIdle := NewManagedUnixWorkerForwarder(dir)
	defer closeIdle("a")
	gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, fwd)
	first := parityPost(gw, key, "/v1/responses", `{"model":"claude-sonnet-4-5","input":"check the weather","tools":[{"type":"function","name":"weather"}]}`)
	var reply struct{ ID string }
	if first.Code != 200 || json.Unmarshal(first.Body.Bytes(), &reply) != nil || reply.ID == "" || !strings.Contains(first.Body.String(), "toolu_xyz") {
		t.Fatal(first.Code, first.Body.String())
	}
	h1 := <-headers
	second := parityPost(gw, key, "/v1/responses", fmt.Sprintf(`{"model":"claude-sonnet-4-5","previous_response_id":%q,"input":[{"type":"function_call_output","call_id":"toolu_xyz","output":"sunny"},{"role":"user","content":"explain now"}]}`, reply.ID))
	if second.Code != 200 || !strings.Contains(second.Body.String(), "sunny today") {
		t.Fatal(second.Code, second.Body.String())
	}
	h2 := <-headers
	if h1.Get("X-Apiary-Session-Id") != "" || h2.Get("X-Apiary-Session-Id") != "worker_session" {
		t.Fatal("worker session lookup")
	}
	for _, h := range []http.Header{h1, h2} {
		if h.Get("X-Apiary-Conversation") != hashSessionAffinityKey("one", "same-chat") {
			t.Fatalf("wrong scope %v", h)
		}
	}
}

func TestTranslatedToolAllowlist(t *testing.T) {
	create := func(name string) ([]byte, error) {
		body := fmt.Sprintf(`{"input":"hi","tools":[{"type":"function","name":"kept"},{"type":"function","name":"other"}],"tool_choice":{"type":"allowed_tools","mode":"required","tools":[{"type":"function","name":%q}]}}`, name)
		b, _, err := TranslateRequestBody(provider.ProtocolResponses, provider.ProtocolMessages, []byte(body), "model")
		return b, err
	}
	if _, err := create("unknown"); err == nil {
		t.Fatal("dropped mandatory tool")
	}
	if b, err := create("kept"); err != nil || strings.Contains(string(b), "other") || !strings.Contains(string(b), `"type":"any"`) {
		t.Fatal(string(b), err)
	}
	if _, _, err := geminiToOpenAIChat([]byte(`{"contents":[{"parts":[{"text":"hi"}]}],"tools":[{"functionDeclarations":[{"name":"kept"}]}],"toolConfig":{"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":["other"]}}}`), "model", false); err == nil {
		t.Fatal("dropped mandatory Gemini tool")
	}
}

func TestToolResultImagesAndIntegerArguments(t *testing.T) {
	raw := []byte(`{"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"c","name":"inspect","input":{"id":9007199254740993}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"c","content":[{"type":"text","text":"image found"},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"YWJj"}}]}]}]}`)
	out, _, err := TranslateRequestBody(provider.ProtocolMessages, provider.ProtocolResponses, raw, "gpt-5")
	if err != nil || !strings.Contains(string(out), "data:image/png;base64,YWJj") || !strings.Contains(string(out), "9007199254740993") {
		t.Fatal(string(out), err)
	}
	back, _, err := TranslateRequestBody(provider.ProtocolResponses, provider.ProtocolMessages, out, "claude")
	if err != nil || !strings.Contains(string(back), `"id":9007199254740993`) || !strings.Contains(string(back), `"data":"YWJj"`) || !strings.Contains(string(back), "image found") {
		t.Fatal(string(back), err)
	}
}

func TestHistoryFromOutputDoneAndLateMetadata(t *testing.T) {
	raw := `data: {"type":"response.function_call_arguments.delta","output_index":0,"delta":"{\"x\":1}"}

data: {"type":"response.output_item.done","output_index":0,"item":{"id":"fc_0","type":"function_call","name":"late","call_id":"call_42","arguments":"{\"x\":1}"}}

data: {"type":"response.completed","response":{"id":"r","output":[]}}`
	wire := convertedSSE(provider.ProtocolResponses, provider.ProtocolChat, raw, true)
	for _, v := range []string{"call_42", `"name":"late"`, `{\"x\":1}`} {
		if strings.Count(wire, v) != 1 {
			t.Fatalf("%s in %s", v, wire)
		}
	}
	var h responseHistory
	scope := historyScope{key: "one"}
	w := historyWriter{ResponseWriter: httptest.NewRecorder(), turn: &historyTurn{scope: scope}}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Write([]byte(raw))
	w.save(&h)
	got, _, err := h.prepare(scope, []byte(`{"previous_response_id":"r","input":"ok"}`), false)
	if err != nil || !strings.Contains(string(got), "call_42") {
		t.Fatal(string(got), err)
	}
}

func TestChatCacheAndReasoningUsage(t *testing.T) {
	wire := convertedSSE(provider.ProtocolChat, provider.ProtocolResponses, `data: {"choices":[{"delta":{"content":"OK"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":6,"prompt_tokens_details":{"cached_tokens":7},"completion_tokens_details":{"reasoning_tokens":4}}}

`, false)
	for _, v := range []string{`"cached_tokens":7`, `"reasoning_tokens":4`, `"total_tokens":16`} {
		if !strings.Contains(wire, v) {
			t.Fatalf("%s in %s", v, wire)
		}
	}
}

func TestWSInterruptAndContinue(t *testing.T) {
	gw, key, _ := parityGateway(t, provider.ProviderCodex, func(ctx context.Context, _ scheduler.Seat, _ *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
		w.Header().Set("Content-Type", "text/event-stream")
		if strings.Contains(string(b), "first") {
			fmt.Fprint(w, `data: {"type":"response.created","response":{"id":"resp_active"}}`+"\n\n")
			<-ctx.Done()
			return 499, false
		}
		fmt.Fprint(w, `data: {"type":"response.completed","response":{"id":"resp_next","output":[]}}`+"\n\n")
		return 200, false
	})
	mux := http.NewServeMux()
	gw.Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/v1/responses", http.Header{"Authorization": {"Bearer " + key}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetReadDeadline(time.Now().Add(4 * time.Second))
	exchange := func(in, want string) {
		t.Helper()
		if in != "" {
			if err := c.WriteMessage(websocket.TextMessage, []byte(in)); err != nil {
				t.Fatal(err)
			}
		}
		_, b, err := c.ReadMessage()
		if err != nil || !strings.Contains(string(b), `"type":"`+want+`"`) || want == "response.incomplete" && !strings.Contains(string(b), `"reason":"interrupted"`) {
			t.Fatalf("%s: %s %v", want, b, err)
		}
	}
	const interrupt = `{"type":"response.interrupt","response_id":"resp_active"}`
	exchange(interrupt, "response.interrupt.failed")
	exchange(`{"type":"response.create","model":"gpt-5.4-mini","input":"first"}`, "response.created")
	exchange(`{"type":"response.interrupt","response_id":"other"}`, "response.interrupt.failed")
	exchange(interrupt, "response.interrupt.accepted")
	exchange("", "response.incomplete")
	exchange(`{"type":"response.create","model":"gpt-5.4-mini","input":"next"}`, "response.completed")
}

func TestAgyRateLimitAndPoolExhaustion(t *testing.T) {
	for _, code := range []string{"agy_rate_limited", "agy_quota_reached"} {
		t.Run(code, func(t *testing.T) {
			dir, err := os.MkdirTemp("/tmp", "apiary-agy-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			sock := claudebridge.WorkerSocketPath(dir, "a")
			if err := os.MkdirAll(filepath.Dir(sock), 0700); err != nil {
				t.Fatal(err)
			}
			ln, err := net.Listen("unix", sock)
			if err != nil {
				t.Fatal(err)
			}
			srv := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Retry-After", "30")
				writeErr(w, 429, "rate_limit_error", code, "please wait")
			})}
			go srv.Serve(ln)
			defer srv.Close()
			fwd, closeIdle := NewManagedUnixWorkerForwarder(dir)
			defer closeIdle("a")
			gw, key, _ := parityGateway(t, provider.ProviderAgy, fwd)
			id, err := identity.Generate(1, "America/Los_Angeles", "en_US.UTF-8")
			if err != nil {
				t.Fatal(err)
			}
			if err := gw.Store.CreateHiveAccount(t.Context(), store.HiveAccount{ID: "a", Provider: provider.ProviderAgy, Label: "mock", Status: hive.StatusReady}, id, "admin"); err != nil {
				t.Fatal(err)
			}
			gw.OnQuotaUpdate = func(ctx context.Context, acc string, rep *provider.UsageReport) {
				if err := gw.Store.MergeHiveQuotaReport(ctx, acc, provider.ProviderAgy, rep); err != nil {
					t.Error(err)
				}
			}
			rec := parityPost(gw, key, "/v1/messages", `{"model":"agy/claude-sonnet-4-6","messages":[{"role":"user","content":"hello"}]}`)
			a, err := gw.Store.GetHiveAccount(t.Context(), "a")
			if err != nil {
				t.Fatal(err)
			}
			var limits map[string]string
			json.Unmarshal([]byte(a.FamilyLimitsJSON), &limits)
			if a.Quota5hUsedPct != 0 || a.Quota7dUsedPct != 0 || (limits["quota:Claude & GPT"] != "") != (code == "agy_quota_reached") || limits["quota:Gemini"] != "" {
				t.Fatalf("%d %s %v %v %v", rec.Code, rec.Body.String(), limits, a.Quota5hUsedPct, a.Quota7dUsedPct)
			}
		})
	}
}

func TestSharedResponsesHistory(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "apiary-worker-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	sock := claudebridge.WorkerSocketPath(dir, "a")
	if err := os.MkdirAll(filepath.Dir(sock), 0700); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	seen := make(chan string, 6)
	together := make(chan struct{})
	srv := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		seen <- string(b)
		w.Header().Set("Content-Type", "text/event-stream")
		if !strings.Contains(string(b), "tool_result") {
			fmt.Fprint(w, `: apiary-parked call_id=a1,a2 session_id=live

data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"a1","name":"calc","input":{"arg":"A"}}}

data: {"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"a2","name":"calc","input":{"arg":"B"}}}

data: {"type":"message_stop"}

`)
			return
		}
		if !strings.Contains(string(b), "continue") {
			w.Header().Set("X-Apiary-Shared-Turn", "1")
			if r.Header.Get("X-Apiary-Join-Wakeup") == "1" {
				close(together)
			}
			select {
			case <-together:
			case <-time.After(time.Second):
				t.Error("not shared")
			}
		}
		fmt.Fprint(w, `data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"combined answer"}}

data: {"type":"message_stop"}

`)
	})}
	go srv.Serve(ln)
	defer srv.Close()
	fwd, closeIdle := NewManagedUnixWorkerForwarder(dir)
	defer closeIdle("a")
	gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, fwd)
	call := func(raw string) string {
		r := parityPost(gw, key, "/v1/responses", raw)
		var out struct{ ID string }
		if r.Code != 200 || json.Unmarshal(r.Body.Bytes(), &out) != nil || out.ID == "" {
			t.Error(r.Code, r.Body.String())
		}
		return out.ID
	}
	nextInput := func() string {
		t.Helper()
		select {
		case got := <-seen:
			return got
		case <-time.After(3 * time.Second):
			t.Fatal("worker received no input")
			return ""
		}
	}
	first := call(`{"model":"claude-sonnet-4-5","input":"ask","tools":[{"type":"function","name":"calc"}]}`)
	nextInput()
	ids := make(chan string, 2)
	for i := 1; i <= 2; i++ {
		go func() {
			ids <- call(fmt.Sprintf(`{"model":"claude-sonnet-4-5","previous_response_id":%q,"input":[{"type":"function_call_output","call_id":"a%d","output":"answer-%d"}]}`, first, i, i))
		}()
	}
	for range 2 {
		nextInput()
	}
	for range 2 {
		id := <-ids
		call(fmt.Sprintf(`{"model":"claude-sonnet-4-5","previous_response_id":%q,"input":"continue"}`, id))
		got := nextInput()
		if strings.Count(got, "answer-1") != 1 || strings.Count(got, "answer-2") != 1 || !strings.Contains(got, "combined answer") || strings.Index(got, "answer-1") > strings.Index(got, "answer-2") {
			t.Fatalf("continuation from %s lost or reordered results: %s", id, got)
		}
	}
}

func TestPartialBatchNeverMovesToIdleSeat(t *testing.T) {
	for _, mode := range []string{"queue_disabled", "timeout", "offline", "dial", "fenced"} {
		t.Run(mode, func(t *testing.T) {
			var forwarded []string
			gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, func(_ context.Context, seat scheduler.Seat, _ *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
				forwarded = append(forwarded, seat.AccountID)
				if seat.AccountID == "a" {
					return 503, true
				}
				w.WriteHeader(200)
				return 200, false
			})
			tr := gw.tracker()
			if mode == "timeout" {
				gw.QueueLimit = 2
				gw.QueueWait = 20 * time.Millisecond
			}
			if mode == "queue_disabled" || mode == "timeout" {
				release, _ := tr.TryAcquire("a", 1, false)
				defer release()
			}
			gw.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
				active, _ := tr.Counts("a")
				seats := []scheduler.Seat{{AccountID: "b", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 1}}
				if mode != "offline" {
					seats = append(seats, scheduler.Seat{AccountID: "a", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 1, ActiveConcurrency: active})
				}
				return seats, nil
			}
			for _, id := range []string{"a1", "a2"} {
				gw.RegisterParkedCall("", id, "a", "live", time.Minute)
			}
			if mode == "fenced" {
				unfence, _, _, ok := tr.TryFenceAccount("a", true)
				if !ok {
					t.Fatal("fence failed")
				}
				defer unfence()
			}
			r := parityPost(gw, key, "/v1/messages", `{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"a1","content":"ok"}]}]}`)
			if r.Code < 400 || slices.Contains(forwarded, "b") || tr.QueuedCount() != 0 {
				t.Fatal(r.Code, forwarded)
			}
			if mode == "queue_disabled" || mode == "timeout" || mode == "fenced" {
				if r.Code != 429 || r.Header().Get("Retry-After") == "" {
					t.Fatal(r.Code, r.Header())
				}
			}
			if _, sid, ok := gw.peekToolCallRoutes("", "", []string{"a1"}); !ok || sid != "live" {
				t.Fatal(sid, ok)
			}
		})
	}
}

func TestStandaloneOutputIsAUserNoticeAfterToolResults(t *testing.T) {
	for _, kind := range []string{"function", "custom_tool"} {
		raw := strings.ReplaceAll(`{"input":[
          {"type":"KIND_call","call_id":"a","name":"run","arguments":"{}"},
          {"type":"KIND_call","call_id":"b","name":"run","arguments":"{}"},
          {"type":"KIND_call_output","call_id":"a","output":"result A"},
          {"type":"KIND_call_output","output":[{"type":"input_text","text":"notice"},{"type":"input_image","image_url":"data:image/png;base64,YWJj"}]},
          {"type":"KIND_call_output","call_id":"b","output":"result B"}]}`, "KIND", kind)
		for _, dst := range []provider.Protocol{provider.ProtocolChat, provider.ProtocolMessages} {
			b, _, err := TranslateRequestBody(provider.ProtocolResponses, dst, []byte(raw), "model")
			var q struct{ Messages []struct{ Role string } }
			count := 4
			if dst == provider.ProtocolMessages {
				count = 3
			}
			if err != nil || json.Unmarshal(b, &q) != nil || len(q.Messages) != count || q.Messages[count-1].Role != "user" || !strings.Contains(string(b), "YWJj") || strings.Index(string(b), "notice") < strings.Index(string(b), "result B") || strings.Contains(string(b), `"tool_use_id":""`) {
				t.Fatal(err, string(b))
			}
			if dst == provider.ProtocolChat && (q.Messages[1].Role != "tool" || q.Messages[2].Role != "tool") {
				t.Fatal(string(b))
			}
		}
	}
}

func TestToolScreenshotAndFollowupRemainSeparate(t *testing.T) {
	raw := `{"messages":[{"role":"tool","tool_call_id":"c","content":"result"},{"role":"user","content":[{"type":"text","text":"caption"},{"type":"image_url","image_url":{"url":"data:image/png;base64,YWJj"}}]},{"role":"user","content":"follow up"}]}`
	b, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolMessages, []byte(raw), "model")
	var q struct {
		Messages []struct{ Content []struct{ Type, Text string } }
	}
	if err != nil || json.Unmarshal(b, &q) != nil || len(q.Messages) != 3 || len(q.Messages[1].Content) != 2 || q.Messages[1].Content[1].Type != "image" || q.Messages[2].Content[0].Text != "follow up" {
		t.Fatal(string(b), err)
	}
}

func TestSearchAllowlistAndMode(t *testing.T) {
	for _, tc := range []struct {
		choice       string
		search, fail bool
	}{
		{`{"type":"allowed_tools","tools":[]}`, false, true},
		{`{"type":"allowed_tools","mode":"none","tools":[]}`, false, true},
		{`{"type":"allowed_tools","mode":"required","tools":[{"type":"web_search"}]}`, true, false},
		{`{"type":"allowed_tools","mode":"auto","tools":[{"type":"function","name":"calc"}]}`, false, false},
		{`"none"`, false, false},
		{`"auto"`, true, false},
	} {
		raw := `{"input":"ask","tools":[{"type":"web_search_preview"},{"type":"function","name":"calc"}],"tool_choice":` + tc.choice + `}`
		b, _, err := TranslateRequestBody(provider.ProtocolResponses, provider.ProtocolMessages, []byte(raw), "model")
		if (err != nil) != tc.fail || strings.Contains(string(b), "web_search_20250305") != tc.search {
			t.Fatal(tc.choice, err, string(b))
		}
	}
}

func TestNextRoundCannotJoinPreviousReservation(t *testing.T) {
	gw := &Gateway{LoadTracker: NewPodLoadTracker()}
	seat := scheduler.Seat{AccountID: "a", Provider: provider.ProviderClaudeCode, MaxActive: 1}
	for _, id := range []string{"one", "two"} {
		gw.registerParkedCall("k", id, "a", "live", "m", "one", time.Minute)
	}
	claim := func(id string) (func(), bool) {
		p := gw.wakeupPart("k", "a", "live", []string{id}, []byte(`{}`))
		if p.partial != (id != "three") {
			t.Fatalf("wrong round for %s", id)
		}
		return gw.tracker().tryWakeup(seat, "live", []string{id}, p)
	}
	release, _ := claim("one")
	sibling, joined := claim("two")
	if !joined || release == nil || sibling == nil {
		t.Fatal("parallel results did not share a reservation")
	}
	release()
	gw.registerParkedCall("k", "three", "a", "live", "m", "three", time.Minute)
	if rel, _ := claim("three"); rel != nil {
		t.Fatal("mixed tool rounds")
	}
	sibling()
	rel, joined := claim("three")
	if rel == nil || joined {
		t.Fatal("next tool call needs its own reservation")
	}
	rel()
}

func TestCachedOnlySearchDoesNotEnableLiveSearch(t *testing.T) {
	raw := []byte(`{"input":"ask","tools":[{"type":"web_search","external_web_access":false}]}`)
	for _, proto := range []provider.Protocol{provider.ProtocolChat, provider.ProtocolMessages} {
		if b, _, err := TranslateRequestBody(provider.ProtocolResponses, proto, raw, "model"); err == nil {
			t.Fatal(string(b))
		}
	}
	if b, _, err := TranslateRequestBody(provider.ProtocolResponses, provider.ProtocolResponses, raw, "model"); err != nil || !strings.Contains(string(b), `"external_web_access":false`) {
		t.Fatal(err, string(b))
	}
}

func TestChatJSONSchemaStrictDefaultsFalseOnResponsesTranslation(t *testing.T) {
	omitted := []byte(`{"model":"gpt-6-luna","messages":[{"role":"user","content":"hi"}],"response_format":{"type":"json_schema","json_schema":{"name":"geo_batch","schema":{"type":"object","properties":{"score":{"type":"number"}}}}}}`)
	out, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolResponses, omitted, "gpt-6-luna")
	if err != nil {
		t.Fatalf("translate omitted strict: %v", err)
	}
	var got struct {
		Text struct {
			Format struct {
				Type   string `json:"type"`
				Name   string `json:"name"`
				Strict *bool  `json:"strict"`
			} `json:"format"`
		} `json:"text"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("decode responses body: %v (%s)", err, string(out))
	}
	if got.Text.Format.Type != "json_schema" || got.Text.Format.Name != "geo_batch" || got.Text.Format.Strict == nil || *got.Text.Format.Strict {
		t.Fatalf("expected omitted Chat strict to translate to strict=false, got %+v (raw=%s)", got.Text.Format, string(out))
	}

	nullSchema := []byte(`{"model":"gpt-6-luna","messages":[{"role":"user","content":"return json"}],"response_format":{"type":"json_schema","json_schema":{"name":"geo_batch","schema":null}}}`)
	outNull, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolResponses, nullSchema, "gpt-6-luna")
	if err != nil {
		t.Fatalf("translate null schema: %v", err)
	}
	if strings.Contains(string(outNull), `"schema":null`) || !strings.Contains(string(outNull), `"type":"json_object"`) {
		t.Fatalf("expected null schema to downgrade to json_object, got %s", string(outNull))
	}

	explicitTrue := []byte(`{"model":"gpt-6-luna","messages":[{"role":"user","content":"hi"}],"response_format":{"type":"json_schema","json_schema":{"name":"geo_batch","strict":true,"schema":{"type":"object","additionalProperties":false,"required":["score"],"properties":{"score":{"type":"number"}}}}}}`)
	outTrue, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolResponses, explicitTrue, "gpt-6-luna")
	if err != nil {
		t.Fatalf("translate explicit true strict: %v", err)
	}
	got = struct {
		Text struct {
			Format struct {
				Type   string `json:"type"`
				Name   string `json:"name"`
				Strict *bool  `json:"strict"`
			} `json:"format"`
		} `json:"text"`
	}{}
	if err := json.Unmarshal(outTrue, &got); err != nil {
		t.Fatalf("decode responses body: %v (%s)", err, string(outTrue))
	}
	if got.Text.Format.Strict == nil || !*got.Text.Format.Strict {
		t.Fatalf("expected explicit strict=true to be preserved, got %+v (raw=%s)", got.Text.Format, string(outTrue))
	}
}
