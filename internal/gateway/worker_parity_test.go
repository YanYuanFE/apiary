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
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
	"github.com/gorilla/websocket"
)

func TestWSWorkerTerminalAccounting(t *testing.T) {
	for _, mode := range []string{"interrupt", "eof"} {
		t.Run(mode, func(t *testing.T) {
			dir, err := os.MkdirTemp("/tmp", "review-")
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
			upstream := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, `data: {"type":"response.created","sequence_number":6,"response":{"id":"resp_inflight","created_at":999,"status":"in_progress"}}

data: {"type":"response.output_text.delta","sequence_number":7,"delta":"hello"}

`)
				w.(http.Flusher).Flush()
				if mode == "interrupt" {
					select {
					case <-r.Context().Done():
					case <-time.After(6 * time.Second):
					}
				}
			})}
			go upstream.Serve(ln)
			defer upstream.Close()
			fwd, closeIdle := NewManagedUnixWorkerForwarder(dir)
			defer closeIdle("a")
			gw, key, _ := parityGateway(t, provider.ProviderCodex, fwd)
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
			c.WriteJSON(map[string]any{"type": "response.create", "model": "gpt-5.4-mini", "input": "test"})
			read := func() string {
				var v struct {
					Type     string
					Sequence int `json:"sequence_number"`
					Response struct {
						provider.ResponseIdentity
						Output []any
					}
				}
				if err := c.ReadJSON(&v); err != nil {
					t.Fatal(err)
				}
				if v.Type == "response.failed" && (v.Sequence != 8 || v.Response.ID != "resp_inflight" || v.Response.Model != "gpt-5.4-mini" || v.Response.Created != 999 || v.Response.Output == nil) {
					t.Fatal(v)
				}
				return v.Type
			}
			first, second := read(), read()
			if mode == "interrupt" {
				c.WriteJSON(map[string]any{"type": "response.interrupt", "response_id": "resp_inflight"})
			}
			tail := read()
			if mode == "interrupt" {
				tail += "," + read()
			}
			logs, _, err := gw.Store.QueryRequestLogs(context.Background(), store.RequestLogsFilter{})
			if err != nil || len(logs) == 0 {
				t.Fatal(logs, err)
			}
			l := logs[0]
			if first != "response.created" || second != "response.output_text.delta" || l.TTFTMs != 0 {
				t.Fatal(first, second, l)
			}
			if mode == "interrupt" {
				summary, err := gw.Store.QueryUsageSummary(t.Context(), store.UsageQueryFilter{Period: "24h"})
				if err != nil || summary.Totals.ErrorRequests != 0 {
					t.Fatal(err, summary)
				}
				if tail != "response.interrupt.accepted,response.incomplete" || l.StatusCode != 499 || l.ErrorCode != "" {
					t.Fatal(tail, l)
				}
			} else if tail != "response.failed" || l.StatusCode != 502 || l.ErrorCode != "upstream_stream_incomplete" {
				t.Fatal(tail, l)
			}
		})
	}
}
func TestDefaultWSHistoryScope(t *testing.T) {
	var h responseHistory
	a, b := historyScope{key: "k", socket: "a"}, historyScope{key: "k", socket: "b"}
	_, turn, _ := h.prepare(a, []byte(`{"input":"first"}`), false)
	h.put(turn, "r_1", []byte(`{"role":"assistant","content":"reply"}`))
	merged, _, err := h.prepare(b, []byte(`{"previous_response_id":"r_1","input":"next"}`), false)
	if err != errMissingResponse || merged != nil {
		t.Fatal("cross socket lookup", err, string(merged))
	}
	if h.get(a, "r_1") == nil || h.get(historyScope{key: "k"}, "r_1") != nil {
		t.Fatal("scope mismatch")
	}
	h.dropSocket("a")
	if h.get(a, "r_1") != nil {
		t.Fatal("socket history retained after close")
	}
}
func TestLeadingEventsBeforeStreamFailure(t *testing.T) {
	for n, data := range map[string]string{
		"chat-role": `data: {"choices":[{"delta":{"role":"assistant","content":""}}]}

data: {"type":"error","error":{"code":"agy_rate_limited","message":"try later"}}

`,
		"zero": `data: {"type":"response.completed","response":{"id":"r","status":"completed","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}

`,
		"blocked": `data: {"type":"response.failed","response":{"error":{"code":"content_policy_violation","message":"Request blocked"}}}

`,
		"empty-block": `data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

data: {"type":"error","error":{"type":"overloaded_error","message":"overloaded"}}

`,
		"finishError": `data: {"choices":[{"delta":{},"finish_reason":"error"}]}

data: [DONE]

`,
	} {
		p := peekSSEBeforeCommit(strings.NewReader(data))
		if p.rest != nil {
			p.rest.Close()
		}
		want := map[string]int{"chat-role": 429, "zero": 502, "blocked": 400, "empty-block": 529, "finishError": 502}
		if !p.failed || p.status != want[n] {
			t.Fatal(n, p)
		}
		if n == "finishError" && !strings.Contains(convertedSSE(provider.ProtocolChat, provider.ProtocolResponses, data, false), "error") {
			t.Fatal("error treated as success")
		}
	}
}

func TestPolicyAndEmptyStreamFailover(t *testing.T) {
	for _, tc := range []struct{ name, wire string }{
		{"blank", `data: {"type":"response.output_item.done","item":{"type":"message","content":[{"type":"output_text","text":" "}]}}

data: {"type":"response.failed","response":{"error":{"code":"server_error","message":"retry a","status":503}}}

`},
		{"charged", `data: {"type":"response.in_progress","response":{"usage":{"input_tokens":99}}}

data: {"type":"response.failed","response":{"error":{"code":"server_error","status":503}}}

`},
		{"charged-header", `{"error":{"code":"server_error","status":503}}`},
		{"cancelled", `data: {"type":"response.cancelled","response":{"id":"r","status":"cancelled"}}

`},
		{"policy-long", `data: {"type":"response.failed","response":{"status":"failed"},"error":{"code":"cyber_policy","message":"` + strings.Repeat("private detail", 512) + `"}}` + "\n\n"},
		{"policy-cyber", `data: {"type":"response.failed","response":{"error":{"code":"cyber_policy","message":"private detail","status":503}}}

`},
		{"policy-high-risk", `data: {"type":"error","error":{"type":"invalid_request_error","message":"The request was rejected because it was considered high risk"}}

`},
		{"policy-http", `{"error":{"type":"safety_violations","message":"Request blocked"}}`},
		{"policy", `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"content_policy_violation","message":"Request blocked"}}}

`},
		{"zero", `data: {"type":"response.completed","response":{"id":"empty","status":"completed","output":[],"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}}

`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, err := os.MkdirTemp("/tmp", "review-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			tried := make(chan string, 8)
			for _, id := range []string{"a", "b"} {
				sock := claudebridge.WorkerSocketPath(dir, id)
				if err := os.MkdirAll(filepath.Dir(sock), 0700); err != nil {
					t.Fatal(err)
				}
				ln, err := net.Listen("unix", sock)
				if err != nil {
					t.Fatal(err)
				}
				server := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					tried <- id
					io.Copy(io.Discard, r.Body)
					if tc.name == "charged-header" {
						w.Header().Set("X-Apiary-No-Retry", "1")
						w.Header().Set("X-Apiary-Usage", "in=99,out=0,cc=0,cr=0")
						w.WriteHeader(503)
					} else if tc.name == "policy-http" {
						w.WriteHeader(502)
					} else {
						w.Header().Set("Content-Type", "text/event-stream")
					}
					if id == "b" && (tc.name == "blank" || tc.name == "cancelled") {
						fmt.Fprint(w, `data: {"type":"response.completed","response":{"id":"ok","status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"from b"}]}]}}

`)
						return
					}
					fmt.Fprint(w, tc.wire)
				})}
				go server.Serve(ln)
				defer server.Close()
			}
			fwd, closeIdle := NewManagedUnixWorkerForwarder(dir)
			defer closeIdle("a")
			defer closeIdle("b")
			gw, key, _ := parityGateway(t, provider.ProviderCodex, fwd)
			gw.SeatsFunc = func(ctx context.Context) ([]scheduler.Seat, error) {
				return []scheduler.Seat{{AccountID: "a", Provider: provider.ProviderCodex, Status: hive.StatusReady}, {AccountID: "b", Provider: provider.ProviderCodex, Status: hive.StatusReady}}, nil
			}
			var penalized bool
			gw.OnUpstreamStatus = func(_ context.Context, _, _ string, status int) { penalized = status >= 400 }
			r := parityPost(gw, key, "/v1/responses", `{"stream":true,"input":"hello","model":"gpt-5.4-mini"}`)
			close(tried)
			all := ""
			for id := range tried {
				all += id
			}
			if tc.name == "blank" || tc.name == "cancelled" {
				if all != "ab" || r.Code != 200 || !strings.Contains(r.Body.String(), "from b") || strings.Contains(r.Body.String(), "retry a") {
					t.Fatal(all, r.Code, r.Body.String())
				}
				return
			}
			if strings.HasPrefix(tc.name, "policy") {
				events, err := gw.Store.ListGuardEvents(t.Context(), 10)
				if err != nil || penalized || len(events) != 1 || events[0].Action != "UPSTREAM_REFUSAL" || events[0].AccountID != "a" || strings.Contains(fmt.Sprint(events), "private detail") {
					t.Fatal(err, penalized, events, r.Body.String())
				}
				if tc.name == "policy-cyber" && (events[0].Rule != "cyber_policy" || !strings.Contains(r.Body.String(), "cyber_policy")) {
					t.Fatal(events, r.Body.String())
				}
			}
			if strings.HasPrefix(tc.name, "charged") && (all != "a" || r.Code != 503 || r.Header().Get("X-Apiary-No-Retry") != "") {
				t.Fatal(all, r.Code, r.Header(), r.Body.String())
			}
			if len(gw.history.byID) > 0 || strings.HasPrefix(tc.name, "policy") && (all != "a" || r.Code != 400) || tc.name == "zero" && (all != "ab" || r.Code != 502) {
				t.Fatal(all, r.Code, r.Body.String())
			}
		})
	}
}

func TestResponsesToolsRoundTrip(t *testing.T) {
	input := []byte(`{"model":"claude-sonnet-4-5","tools":[{"type":"namespace","name":"notes","tools":[{"type":"custom","name":"write","description":"Write note","format":{"type":"grammar","definition":"start: WORD"}}]},{"type":"tool_search","execution":"client"}],"input":[{"type":"message","role":"user","content":"Save a note."},{"type":"custom_tool_call","call_id":"c_1","namespace":"notes","name":"write","input":"first note"},{"type":"custom_tool_call_output","call_id":"c_1","output":"saved"},{"type":"tool_search_call","call_id":"c_2","arguments":{"query":"get"}},{"type":"tool_search_output","call_id":"c_2","tools":[{"type":"function","name":"get"}]}]}`)
	for _, to := range []provider.Protocol{provider.ProtocolMessages, provider.ProtocolChat} {
		var tr protocolTranslation
		b, _, err := tr.request(provider.ProtocolResponses, to, input, "model")
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range []string{"notes__write", "first note", "start: WORD", "saved", "tool_search", "get", "query"} {
			if !strings.Contains(string(b), v) {
				t.Fatal(to, v, string(b))
			}
		}
		for _, stream := range []bool{false, true} {
			w := httptest.NewRecorder()
			c := newIRCollector(provider.ProtocolResponses, "model", stream, w)
			c.tools = tr.tools
			c.onToolCall("1", "id1", "notes__write", `{"input":"hello\n`)
			c.onToolCall("1", "", "", `world"}`)
			c.onToolCall("2", "id2", "tool_search", `{"query":"find"}`)
			c.finish()
			out := w.Body.String()
			for _, v := range []string{`"type":"custom_tool_call"`, `"namespace":"notes"`, `"name":"write"`, `"input":"hello\nworld"`, `"type":"tool_search_call"`, `"execution":"client"`, `"arguments":{"query":"find"}`, "tsc_", "ctc_"} {
				if !strings.Contains(out, v) {
					t.Fatal(to, v, out)
				}
			}
			if stream && (!strings.Contains(out, "response.custom_tool_call_input.done") || strings.Contains(out, "response.function_call_arguments")) {
				t.Fatal(out)
			}
		}
	}
}

func TestWakeupSharesOneSlot(t *testing.T) {
	tr := NewPodLoadTracker()
	seat := scheduler.Seat{AccountID: "a", MaxActive: 1, Provider: provider.ProviderClaudeCode}
	tr.putParked("one", "a", time.Now().Add(time.Minute))
	tr.putParked("two", "a", time.Now().Add(time.Minute))
	one, joined := tr.tryWakeup(seat, "s", []string{"one"}, nil)
	if one == nil || joined {
		t.Fatal("first wakeup")
	}
	if r, _ := tr.tryWakeup(seat, "s", []string{"one"}, nil); r != nil {
		t.Fatal("duplicate wakeup")
	}
	two, joined := tr.tryWakeup(seat, "s", []string{"two"}, nil)
	if two == nil || !joined {
		t.Fatal("sibling did not join")
	}
	one()
	if active, _ := tr.Counts("a"); active != 1 {
		t.Fatal(active)
	}
	two()
	if active, _ := tr.Counts("a"); active != 0 {
		t.Fatal(active)
	}
}

func TestBufferedRequestExcludedFromTTFT(t *testing.T) {
	gw, key, _ := parityGateway(t, provider.ProviderCodex, func(_ context.Context, _ scheduler.Seat, _ *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
		if strings.Contains(string(b), `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, `data: {"type":"response.output_text.delta","delta":"hello"}

data: {"type":"response.completed","response":{"id":"resp_live","status":"completed"}}

`)
		} else {
			w.Header().Set("Content-Type", "application/json")
			time.Sleep(3 * time.Millisecond)
			fmt.Fprint(w, `{"id":"resp_whole","status":"completed","output_text":"hello"}`)
		}
		return 200, false
	})
	for _, stream := range []bool{false, true} {
		r := parityPost(gw, key, "/v1/responses", fmt.Sprintf(`{"model":"gpt-5.4-mini","input":"hi","stream":%t}`, stream))
		if r.Code != 200 {
			t.Fatal(r.Code, r.Body.String())
		}
		if !stream && len(gw.tracker().speed.samples) > 0 {
			t.Fatal("buffered request contributed a speed sample")
		}
	}
	logs, _, err := gw.Store.QueryRequestLogs(t.Context(), store.RequestLogsFilter{})
	if err != nil || len(logs) != 2 || logs[0].TTFTMs <= 0 || logs[1].TTFTMs != 0 || logs[1].LatencyMs <= 0 {
		t.Fatal(err, logs)
	}
	summary, err := gw.Store.QueryUsageSummary(t.Context(), store.UsageQueryFilter{Period: "24h"})
	if err != nil || summary.Totals.AvgTTFTMs != float64(logs[0].TTFTMs) {
		t.Fatal(err, summary)
	}
}

func TestQueuedParallelToolResultsShareOneSlot(t *testing.T) {
	entered := make(chan bool, 2)
	unblock := make(chan struct{})
	gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, func(ctx context.Context, _ scheduler.Seat, r *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
		if r.Header.Get("X-Apiary-Session-Id") != "live" {
			t.Error("lost live session")
		}
		entered <- ctx.Value(joinWakeupKey{}) == true
		<-unblock
		w.WriteHeader(200)
		return 200, false
	})
	gw.QueueLimit = 4
	tr := gw.tracker()
	gw.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
		active, _ := tr.Counts("a")
		return []scheduler.Seat{{AccountID: "a", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 1, ActiveConcurrency: active}}, nil
	}
	release, ok := tr.TryAcquire("a", 1, false)
	if !ok {
		t.Fatal("failed to occupy slot")
	}
	done := make(chan int, 2)
	for _, id := range []string{"one", "two"} {
		gw.RegisterParkedCallWithModel("", id, "a", "live", "claude-sonnet-4-5", time.Minute)
		go func() {
			body := fmt.Sprintf(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":%q,"content":"ok"}]}]}`, id)
			done <- parityPost(gw, key, "/v1/messages", body).Code
		}()
	}
	for deadline := time.Now().Add(3 * time.Second); tr.QueuedCount() < 2 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	if tr.QueuedCount() != 2 {
		t.Error("both requests should be waiting")
	}
	release()
	joined := 0
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
wait:
	for range 2 {
		select {
		case sibling := <-entered:
			if sibling {
				joined++
			}
		case <-timer.C:
			t.Error("worker cannot collect both results before its deadline")
			break wait
		}
	}
	close(unblock)
	for range 2 {
		if code := <-done; code != 200 {
			t.Error(code)
		}
	}
	if active, _ := tr.Counts("a"); active != 0 || joined != 1 || tr.QueuedCount() != 0 {
		t.Fatal(active, joined, tr.QueuedCount())
	}
}

func TestNativeResponsesStreamAccounting(t *testing.T) {
	for _, tc := range []struct {
		name, tail, code string
		status           int
	}{
		{"cut", "", "upstream_stream_incomplete", 502},
		{"nested", `data: {"type":"response.completed","response":{"error":{"code":"upstream_failure","message":"lost"}}}`, "upstream_failure", 502},
		{"cancelled", `data: {"type":"response.cancelled","response":{"id":"r","status":"cancelled"}}`, "", 200},
		{"explicit", `data: {"type":"response.failed","response":{"error":{"code":"upstream_stream_incomplete","message":"cut"}}}`, "upstream_stream_incomplete", 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gw, key, _ := parityGateway(t, provider.ProviderCodex, func(_ context.Context, _ scheduler.Seat, _ *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, `data: {"type":"response.output_text.delta","delta":"half"}

`, tc.tail)
				return 200, false
			})
			rec := parityPost(gw, key, "/v1/responses", `{"model":"gpt-5.4-mini","input":"test","stream":true}`)
			logs, _, err := gw.Store.QueryRequestLogs(t.Context(), store.RequestLogsFilter{})
			if err != nil || len(logs) != 1 || logs[0].StatusCode != tc.status || logs[0].ErrorCode != tc.code || logs[0].TTFTMs != 0 || len(gw.tracker().speed.samples) > 0 {
				t.Fatal(err, logs)
			}
			if tc.code == "upstream_stream_incomplete" && strings.Count(rec.Body.String(), `"type":"response.failed"`) != 1 {
				t.Fatal(rec.Body.String())
			}
		})
	}
}

func TestWSWholeResponseAndCancellation(t *testing.T) {
	gw, key, _ := parityGateway(t, provider.ProviderCodex, func(_ context.Context, _ scheduler.Seat, _ *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
		if strings.Contains(string(b), "cancel me") {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, `data: {"type":"response.cancelled","response":{"id":"gone","status":"cancelled"}}

`)
		} else {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"id":"r1","object":"response","status":"completed","output":[
{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}]}`)
		}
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
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	for _, input := range []string{"cancel me", "hello"} {
		if err := c.WriteJSON(map[string]any{"type": "response.create", "model": "gpt-5.4-mini", "input": input}); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{"response.cancelled", "response.created", "response.output_item.done", "response.completed"} {
		var frame struct{ Type string }
		if err := c.ReadJSON(&frame); err != nil || frame.Type != want {
			t.Fatal(want, frame, err)
		}
	}
	// A warmup orders the read after the preceding turn's accounting.
	if err := c.WriteJSON(map[string]any{"type": "response.create", "generate": false, "model": "gpt-5.4-mini", "input": "warmup"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.ReadMessage(); err != nil {
		t.Fatal(err)
	}
	logs, _, err := gw.Store.QueryRequestLogs(t.Context(), store.RequestLogsFilter{})
	if err != nil || len(logs) != 2 || logs[0].StatusCode != 200 || logs[1].StatusCode != 200 {
		t.Fatal(logs, err)
	}
}

func TestSharedClaudeFailureDoesNotReplayPartialToolResults(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "shared-")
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
	server := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if r.Header.Get("Session-Id") == "busy" {
			w.Header().Set("X-Apiary-Keep-Parked", "1")
			writeErr(w, 429, "rate_limit_error", "hive_busy", "busy")
			return
		}
		w.Header().Set("X-Apiary-Shared-Turn", "1")
		if r.Header.Get("Session-Id") == "stream" {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, `event: error
data: {"type":"error","error":{"status":429,"code":"usage_limit_reached","message":"spent"}}

`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(429)
		fmt.Fprint(w, `{"error":{"code":"usage_limit_reached","message":"spent"}}`)
	})}
	go server.Serve(ln)
	defer server.Close()
	fwd, closeIdle := NewManagedUnixWorkerForwarder(dir)
	defer closeIdle("a")
	for _, mode := range []string{"json", "stream", "busy"} {
		r := httptest.NewRequest("POST", "/v1/messages", nil)
		r.Header.Set("Session-Id", mode)
		w := httptest.NewRecorder()
		code, retry := fwd(withInternalSessionID(t.Context(), "live"), scheduler.Seat{AccountID: "a", Provider: provider.ProviderClaudeCode}, r, []byte(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"one","content":"hi"}]}]}`), w)
		if mode == "busy" {
			if code != 429 || retry || w.Code != 429 || w.Header().Get("Retry-After") == "" || !strings.Contains(w.Body.String(), "hive_busy") {
				t.Fatal(w.Code, w.Header(), w.Body.String())
			}
			continue
		}
		if code != 429 || retry || w.Code != 429 || !strings.Contains(w.Body.String(), "usage_limit_reached") || w.Header().Get("X-Apiary-Shared-Turn") != "" {
			t.Fatal(mode, code, retry, w.Code, w.Body.String())
		}
	}
}

func TestResponsesPrivateEventsAndRetryHeaders(t *testing.T) {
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

	srv := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "limited") {
			w.Header().Set("Retry-After", "17")
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-Apiary-Internal", "private")
			w.Header().Set("X-Codex-Turn-State", "private")
			writeErr(w, 429, "rate_limit_error", "too_many", "too many")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `: apiary-quota {"quota_5h_used_pct":20}

data: {"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":20}}}

data: {"type":"codex.response.metadata","headers":{"x-models-etag":"test"}}

data: {"type":"response.metadata","headers":{"openai-model":"demo"}}

event: keepalive
data: {"type":"keepalive"}

data: {"type":"response.output_text.delta","delta":"partial"}

: apiary-usage in=10 out=5 cc=0 cr=0

data: {"type":"response.incomplete","response":{"id":"test","status":"incomplete","usage":{"input_tokens":10,"output_tokens":5},"incomplete_details":{"reason":"max_output_tokens"}}}

`)
	})}
	go srv.Serve(ln)
	defer srv.Close()
	fwd, closeIdle := NewManagedUnixWorkerForwarder(dir)
	defer closeIdle("a")
	gw, key, _ := parityGateway(t, provider.ProviderCodex, fwd)
	quota := false
	gw.OnQuotaUpdate = func(_ context.Context, _ string, rep *provider.UsageReport) { quota = rep.Quota5hUsedPct == 20 }
	out := parityPost(gw, key, "/v1/responses", `{"model":"gpt-5.4-mini","input":"hi","stream":true}`)
	logs, _, err := gw.Store.QueryRequestLogs(t.Context(), store.RequestLogsFilter{})
	if err != nil || len(logs) != 1 {
		t.Fatal(logs, err)
	}
	if out.Code != 200 || strings.Contains(out.Body.String(), "codex.") || strings.Contains(out.Body.String(), "response.metadata") || !strings.Contains(out.Body.String(), ": keepalive") || !strings.Contains(out.Body.String(), "response.incomplete") || logs[0].InputTokens != 10 || logs[0].OutputTokens != 5 || !quota {
		t.Fatal(out.Body.String(), logs[0], quota)
	}
	gw.OnQuotaUpdate = nil
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"gpt-5.4-mini","input":"hi","stream":true}`))
	req.Header.Set("x-api-key", key)
	req.Header.Set("Originator", "codex_cli_rs")
	native := httptest.NewRecorder()
	gw.handleTurn(native, req)
	if !strings.Contains(native.Body.String(), "codex.rate_limits") || !strings.Contains(native.Body.String(), "response.metadata") || strings.Contains(native.Body.String(), "apiary-usage") {
		t.Fatal(native.Body.String())
	}
	mux := http.NewServeMux()
	gw.Register(mux)
	client := httptest.NewServer(mux)
	defer client.Close()
	c, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(client.URL, "http")+"/v1/responses", http.Header{"Authorization": {"Bearer " + key}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetReadDeadline(time.Now().Add(4 * time.Second))
	for _, input := range []string{"hi", "limited"} {
		c.WriteJSON(map[string]any{"type": "response.create", "model": "gpt-5.4-mini", "input": input})
		want := []string{"response.output_text.delta", "response.incomplete"}
		if input == "limited" {
			want = []string{"error"}
		}
		for _, name := range want {
			_, b, err := c.ReadMessage()
			if err != nil {
				t.Fatal(err)
			}
			var v struct {
				Type    string
				Headers map[string]string
				Status  int
			}
			if json.Unmarshal(b, &v) != nil || v.Type != name {
				t.Fatal(string(b))
			}
			if v.Type == "error" && (v.Status != 429 || v.Headers["retry-after"] != "17" || v.Headers["x-ratelimit-remaining"] != "0" || strings.Contains(string(b), "private")) {
				t.Fatal(string(b))
			}
		}
	}
}

func TestResponsesFilterHandlesSplitFramesAndCut(t *testing.T) {
	wire := "event: codex.response.metadata\r\ndata: {}\r\n\r\n" +
		"data: {\"type\":\r\ndata: \"response.metadata\"}\r\n\r\n" +
		"data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_orig\",\"model\":\"wire-model\",\"created_at\":1234}}\r\n\r\n" +
		`data: {"type":"response.output_text.delta","sequence_number":9,"delta":"a"}`
	gw, key, _ := parityGateway(t, provider.ProviderCodex, func(_ context.Context, _ scheduler.Seat, _ *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
		w.Header().Set("Content-Type", "text/event-stream")
		for i := 0; i < len(wire); i++ {
			w.Write([]byte(wire[i : i+1]))
		}
		return 200, false
	})
	got := parityPost(gw, key, "/v1/responses", `{"model":"gpt-5","input":"test","stream":true}`).Body.String()
	_, tail, ok := strings.Cut(got, "event: response.failed")
	if !ok || strings.Contains(got, "metadata") || strings.Count(got, "event: response.failed") != 1 {
		t.Fatal(got)
	}
	for _, part := range []string{`"sequence_number":10`, `"id":"resp_orig"`, `"model":"wire-model"`, `"created_at":1234`, `"output":[]`} {
		if !strings.Contains(tail, part) {
			t.Fatal(part, got)
		}
	}
}

func TestChatNestedEffort(t *testing.T) {
	for _, tc := range []struct{ fields, want string }{
		{`"reasoning_effort":"high","reasoning":{"effort":"low"}`, "high"},
		{`"reasoning_effort":" ","reasoning":{"effort":" Persistent "},"output_config":{"effort":"low"}`, "disabled"},
		{`"reasoning":{"effort":"disabled"}`, ""},
		{`"reasoning_effort":"disabled","reasoning":{"effort":"high"}`, ""},
		{`"reasoning":{"effort":"unknown"},"output_config":{"effort":"high"}`, "high"},
		{`"reasoning":true,"output_config":{"effort":"xhigh"}`, "xhigh"},
		{`"reasoning":{"effort":1},"output_config":{"effort":"medium"}`, "medium"},
		{`"reasoning":{},"output_config":[]`, ""},
	} {
		body := []byte(`{"model":"gpt-6.3-astra","messages":[{"role":"user","content":"run"}],` + tc.fields + "}")
		b, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolResponses, body, "gpt-6.3-astra")
		var got struct{ Reasoning struct{ Effort string } }
		if err != nil || json.Unmarshal(b, &got) != nil || got.Reasoning.Effort != tc.want {
			t.Errorf("%s: want effort %q, got %s (%v)", tc.fields, tc.want, b, err)
		}
	}
}

func TestPersistentTranslation(t *testing.T) {
	const model = "gpt-6.3-astra"
	const msg = `{"messages":[{"role":"user","content":"go"}],"thinking":{"type":"adaptive"},"output_config":{"effort":"persistent"},"tool_choice":{"type":"none"}}`
	b, _, err := TranslateRequestBody(provider.ProtocolMessages, provider.ProtocolResponses, []byte(msg), model)
	if err != nil || !strings.Contains(string(b), `"effort":"disabled"`) || !strings.Contains(string(b), `"tool_choice":"none"`) {
		t.Fatal(string(b), err)
	}
	for _, to := range []provider.Protocol{provider.ProtocolChat, provider.ProtocolMessages} {
		body, _, err := TranslateRequestBody(provider.ProtocolResponses, to, []byte(`{"input":"go","reasoning":{"effort":"disabled"}}`), model)
		if err != nil || !strings.Contains(string(body), `"max"`) {
			t.Fatal(to, string(body), err)
		}
	}
}

func TestBlankStreamPrelude(t *testing.T) {
	const failure = "data: " + `{"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"failed"}}}` + "\n\n"
	for _, tc := range []struct {
		event           string
		failed, started bool
	}{
		{`{"type":"response.output_item.done","item":{"type":"message","content":[{"type":"output_text","text":" "}]}}`, true, false},
		{`{"type":"response.content_part.added","part":{"type":"output_text","text":"\t"}}`, true, false},
		{`{"type":"response.output_text.delta","delta":"\n "}`, true, false},
		{`{"type":"response.output_text.done","text":"　"}`, true, false},
		{`{"type":"response.output_item.done","item":{"type":"reasoning","content":[{"type":"reasoning_text","text":"thinking"}]}}`, true, false},
		{`{"type":"response.output_item.done","item":{"type":"reasoning","content":[{"type":"reasoning_text","text":"thinking"}]},"usage":{"input_tokens":1}}`, true, true},
		{`{"type":"content_block_start","content_block":{"type":"text","text":" "}}`, true, false},
		{`{"type":"content_block_delta","delta":{"type":"text_delta","text":" "}}`, true, false},
		{`{"choices":[{"delta":{"content":" "}}]}`, true, false},
		{`{"type":"response.output_text.delta","delta":" ","usage":{"input_tokens":3}}`, true, true},
		{`{"type":"response.output_text.delta","delta":" x"}`, false, false},
		{`{"type":"response.output_item.added","item":{"type":"function_call"}}`, false, false},
		{`{"type":"response.output_item.done","item":{"type":"web_search_call"}}`, false, false},
		{`{"type":"response.output_item.done","item":{"type":"mcp_call"}}`, false, false},
		{`{"type":"response.output_item.done","item":{"content":[{"text":"real answer"}]}}`, false, false},
		{`{"choices":[{"delta":{"content":" ","refusal":"no"}}]}`, false, false},
		{`{"choices":[{"delta":{"content":" "},"finish_reason":"stop"}]}`, false, false},
	} {
		p := peekSSEBeforeCommit(strings.NewReader("data: " + tc.event + "\n\n" + failure))
		if p.rest != nil {
			p.rest.Close()
		}
		if p.failed != tc.failed || p.started != tc.started {
			t.Errorf("%s: failed=%t, started=%t", tc.event, p.failed, p.started)
		}
	}
}

func TestBlankChatDone(t *testing.T) {
	for _, content := range []string{"", "  "} {
		wire := "data: " + `{"choices":[{"delta":{"content":"` + content + `"}}]}` + "\n\ndata: [DONE]\n\n"
		p := peekSSEBeforeCommit(strings.NewReader(wire))
		if p.rest != nil {
			p.rest.Close()
		}
		if p.failed != (content == "") || string(p.buffered) != wire {
			t.Errorf("%q: failed=%v, buffered=%q", content, p.failed, p.buffered)
		}
	}
}

func TestChatReasoningNoneAndMinimalPreserved(t *testing.T) {
	// Chat reasoning_effort:"none" -> Responses effort:"none" (no summary), Chat "none", Messages omits effort.
	noneChat := []byte(`{"model":"gpt-6.3-astra","messages":[{"role":"user","content":"hi"}],"reasoning_effort":"none"}`)
	respWire, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolResponses, noneChat, "gpt-6.3-astra")
	if err != nil || !strings.Contains(string(respWire), `"effort":"none"`) || strings.Contains(string(respWire), `"summary"`) {
		t.Fatalf("Chat->Responses none: %s (%v)", respWire, err)
	}
	msgWire, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolMessages, noneChat, "claude-sonnet-4-6")
	if err != nil || strings.Contains(string(msgWire), `"effort"`) || !strings.Contains(string(msgWire), `"thinking":{"type":"disabled"}`) {
		t.Fatalf("Chat->Messages none should disable thinking and omit effort: %s (%v)", msgWire, err)
	}

	// Chat reasoning_effort:"minimal" -> Responses keeps "minimal", Messages downgrades to "low".
	minChat := []byte(`{"model":"gpt-6.3-astra","messages":[{"role":"user","content":"hi"}],"reasoning_effort":"minimal"}`)
	minResp, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolResponses, minChat, "gpt-6.3-astra")
	if err != nil || !strings.Contains(string(minResp), `"effort":"minimal"`) {
		t.Fatalf("Chat->Responses minimal: %s (%v)", minResp, err)
	}
	minMsg, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolMessages, minChat, "claude-sonnet-4-6")
	if err != nil || !strings.Contains(string(minMsg), `"effort":"low"`) {
		t.Fatalf("Chat->Messages minimal should map to low: %s (%v)", minMsg, err)
	}
}

func TestReasoningItemWithPlainTextNotSubstantiveOutput(t *testing.T) {
	const failure = "data: " + `{"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"failed"}}}` + "\n\n"
	ev := `data: {"type":"response.output_item.done","item":{"type":"reasoning","content":[{"type":"text","text":"internal thoughts"}]}}` + "\n\n"
	p := peekSSEBeforeCommit(strings.NewReader(ev + failure))
	if p.rest != nil {
		p.rest.Close()
	}
	if !p.failed || p.started {
		t.Fatalf("reasoning item with type:text must remain retryable: failed=%v started=%v", p.failed, p.started)
	}
}

func TestExtractToolUseIDsStopsAtAnthropicToolUse(t *testing.T) {
	body := []byte(`{"messages":[
		{"role":"user","content":[{"type":"tool_result","tool_use_id":"old_call","content":"ok"}]},
		{"role":"assistant","content":[{"type":"tool_use","id":"new_call","name":"run","input":{}}]},
		{"role":"user","content":[{"type":"text","text":"follow up"}]}
	]}`)
	if ids := extractToolUseIDs(body, true); len(ids) != 0 {
		t.Fatalf("expected stop at assistant tool_use block, got %v", ids)
	}
}

func TestTLSRecordErrorFailsOverWithoutRestingAccount(t *testing.T) {
	var upstreamStatusCalls []string
	var attempt int
	gw, key, _ := parityGateway(t, provider.ProviderCodex, func(ctx context.Context, seat scheduler.Seat, _ *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
		attempt++
		if attempt == 1 {
			if onErr := getErrorCallback(ctx); onErr != nil {
				onErr("codex_upstream_error", "remote error: tls: bad record MAC", "remote error: tls: bad record MAC")
			}
			return http.StatusBadGateway, true
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"resp_ok","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}]}`)
		return http.StatusOK, false
	})
	gw.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
		return []scheduler.Seat{
			{AccountID: "acc-1", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 2},
			{AccountID: "acc-2", Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 2},
		}, nil
	}
	gw.OnUpstreamStatus = func(_ context.Context, accID, _ string, status int) {
		upstreamStatusCalls = append(upstreamStatusCalls, fmt.Sprintf("%s:%d", accID, status))
	}
	rec := parityPost(gw, key, "/v1/responses", `{"model":"gpt-5","input":"hi","stream":false}`)
	if rec.Code != http.StatusOK || attempt != 2 {
		t.Fatalf("expected failover to second account: code=%d attempt=%d body=%s", rec.Code, attempt, rec.Body.String())
	}
	for _, call := range upstreamStatusCalls {
		if strings.HasPrefix(call, "acc-1:502") {
			t.Fatalf("TLS record error must not rest acc-1, got status calls: %v", upstreamStatusCalls)
		}
	}
}

func TestWholePolicyRefusalCountsUsageDuringTranslation(t *testing.T) {
	fwd := singleWorkerForwarder(t, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Apiary-Usage", "in=33,out=0,cc=0,cr=0")
		io.WriteString(w, `{"status":"incomplete","incomplete_details":{"reason":"content_filter"},"output":[]}`)
	})
	gw, k, _ := parityGateway(t, provider.ProviderCodex, fwd)
	rec := parityPost(gw, k, "/v1/chat/completions", `{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}]}`)
	logs, _, err := gw.Store.QueryRequestLogs(t.Context(), store.RequestLogsFilter{})
	if rec.Code != 400 || err != nil || len(logs) != 1 || logs[0].InputTokens != 33 || logs[0].ErrorCode != "content_filter" || len(gw.sessionAffinity) > 0 {
		t.Fatal(rec.Code, rec.Body, logs, err)
	}
}

func TestWholeErrorAndRefusalAccounting(t *testing.T) {
	for _, tc := range []struct {
		name             string
		status           int
		body, mark, code string
		want             int
	}{
		{"numeric status", 200, `{"type":"error","status":400,"error":{"code":"cyber_policy","message":"blocked"}}`, "", "cyber_policy", 400},
		{"embedded", 200, `{"status":"failed","output":[],"error":{"code":"cyber_policy","message":"blocked"}}`, "", "cyber_policy", 400},
		{"long", 400, `{"error":{"code":"cyber_policy","message":"` + strings.Repeat("x", 66<<10) + `"}}`, "", "cyber_policy", 400},
		{"private header", 503, "truncated", "cyber_policy", "cyber_policy", 400},
		{"billable", 200, `{"status":"failed","usage":{"input_tokens":12},"error":{"code":"rate_limit_exceeded","message":"rate limit"}}`, "", "rate_limit_exceeded", 429},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sent := make(chan bool, 8)
			fwd := singleWorkerForwarder(t, func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				sent <- true
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(provider.RefusalHeader, tc.mark)
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			gw, key, _ := parityGateway(t, provider.ProviderGrok, fwd)
			var penalized bool
			gw.OnUpstreamStatus = func(context.Context, string, string, int) { penalized = true }
			rec := parityPost(gw, key, "/v1/responses", `{"model":"grok-4.7","input":"hello"}`)
			logs, _, err := gw.Store.QueryRequestLogs(t.Context(), store.RequestLogsFilter{})
			if err != nil || len(sent) != 1 || rec.Code != tc.want || len(logs) != 1 || logs[0].ErrorCode != tc.code || len(gw.sessionAffinity) != 0 || rec.Header().Get(provider.RefusalHeader) != "" {
				t.Fatalf("status=%d logs=%.250v calls=%d err=%v", rec.Code, logs, len(sent), err)
			}
			if tc.want == 400 {
				events, err := gw.Store.ListGuardEvents(t.Context(), 10)
				if err != nil || len(events) != 1 || events[0].Rule != tc.code || penalized {
					t.Fatal(events, err, penalized)
				}
			} else if logs[0].InputTokens != 12 {
				t.Fatal(logs)
			}
		})
	}
}

func TestGrokKeptEvenWhenRetryDeclined(t *testing.T) {
	fwd := singleWorkerForwarder(t, func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.Header().Set("X-Apiary-Sign-In", "kept")
		w.Header().Set("X-Apiary-No-Retry", "1")
		w.WriteHeader(401)
		io.WriteString(w, `{"error":{"code":"unauthorized","message":"denied"}}`)
	})
	gw, key, _ := parityGateway(t, provider.ProviderGrok, fwd)
	var verdict string
	gw.OnUpstreamStatusDetail = func(_ context.Context, _, _ string, status int, code string, _ time.Duration) {
		verdict = fmt.Sprint(status, "/", code)
	}
	rec := parityPost(gw, key, "/v1/responses", `{"model":"grok-4.7","input":"hi"}`)
	if strings.HasPrefix(verdict, "401/") || rec.Code != 503 || rec.Header().Get("X-Apiary-Sign-In") != "" || rec.Header().Get("X-Should-Retry") != "false" || strings.Contains(rec.Body.String(), "denied") {
		t.Fatal(verdict, rec.Code, rec.Header())
	}
}

func TestNativeMessagesRefusalKeepsStop(t *testing.T) {
	for _, stream := range []bool{false, true} {
		fwd := singleWorkerForwarder(t, func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			if !stream {
				w.Header().Set("Content-Type", "application/json")
				io.WriteString(w, `{"type":"message","stop_reason":"refusal","content":[]}`)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, `event: message_start
data: {"type":"message_start","message":{"id":"m1","role":"assistant","content":[]}}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"refusal"}}

event: message_stop
data: {"type":"message_stop"}

`)
		})
		gw, k, _ := parityGateway(t, provider.ProviderClaudeCode, fwd)
		r := parityPost(gw, k, "/v1/messages", fmt.Sprintf(`{"model":"claude-sonnet-4-5","max_tokens":10,"messages":[{"role":"user","content":"hi"}],"stream":%t}`, stream))
		ev, err := gw.Store.ListGuardEvents(t.Context(), 10)
		if r.Code != 200 || !strings.Contains(r.Body.String(), `"stop_reason":"refusal"`) || stream && !strings.Contains(r.Body.String(), "message_stop") || len(gw.sessionAffinity) > 0 || len(ev) != 1 || err != nil {
			t.Fatal(r.Code, r.Body, ev, err)
		}
		r = parityPost(gw, k, "/v1/responses", fmt.Sprintf(`{"model":"claude-sonnet-4-5","input":"hi","stream":%t}`, stream))
		if r.Code != 400 {
			t.Fatal(r.Code, r.Body)
		}
	}
}

func TestGrokNestedFailureUsage(t *testing.T) {
	for code, status := range map[string]int{"rate_limit_exceeded": 429, "cyber_policy": 400} {
		t.Run(code, func(t *testing.T) {
			fwd := singleWorkerForwarder(t, func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprintf(w, `{"type":"response.failed","response":{"usage":{"input_tokens":12},"error":{"code":%q,"message":"blocked"}}}`, code)
			})
			gw, key, _ := parityGateway(t, provider.ProviderGrok, fwd)
			rec := parityPost(gw, key, "/v1/responses", `{"model":"grok-4.7","input":"hello"}`)
			logs, _, err := gw.Store.QueryRequestLogs(t.Context(), store.RequestLogsFilter{})
			if err != nil || rec.Code != status || len(logs) != 1 || logs[0].ErrorCode != code || logs[0].InputTokens != 12 {
				t.Fatal(rec.Code, logs, rec.Body, err)
			}
		})
	}
}
