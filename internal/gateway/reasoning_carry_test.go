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
	"regexp"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

const sealedOutput = `{"id":"rs_a","type":"reasoning","summary":[],"encrypted_content":"opaque-a","extension":9007199254740993},{"id":"rs_b","type":"reasoning","summary":[],"encrypted_content":"opaque-b"},{"id":"fc_a","type":"function_call","call_id":"call_a","name":"one","arguments":"{}"},{"id":"fc_b","type":"function_call","call_id":"call_b","name":"two","arguments":"{}"}`

const sealedStream = `data: {"type":"response.created","response":{"id":"resp_test","status":"in_progress"}}

data: {"type":"response.output_item.done","output_index":0,"item":{"id":"rs_a","type":"reasoning","summary":[],"encrypted_content":"opaque-a","extension":9007199254740993}}

data: {"type":"response.output_item.done","output_index":1,"item":{"id":"rs_b","type":"reasoning","summary":[],"encrypted_content":"opaque-b"}}

data: {"type":"response.output_item.added","output_index":2,"item":{"id":"fc_a","type":"function_call","call_id":"call_a","name":"one","arguments":""}}

data: {"type":"response.output_item.added","output_index":3,"item":{"id":"fc_b","type":"function_call","call_id":"call_b","name":"two","arguments":""}}

data: {"type":"response.function_call_arguments.delta","item_id":"fc_b","delta":"{}"}

data: {"type":"response.function_call_arguments.delta","item_id":"fc_a","delta":"{}"}

`

const sealedDone = `data: {"type":"response.completed","response":{"id":"resp_test","status":"completed","output":[` + sealedOutput + `]}}

`

func singleWorkerForwarder(t *testing.T, handler http.HandlerFunc) Forwarder {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "apiary-carry-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	sock := claudebridge.WorkerSocketPath(dir, "a")
	if err = os.MkdirAll(filepath.Dir(sock), 0700); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := http.Server{Handler: handler}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	fwd, purge := NewManagedUnixWorkerForwarder(dir)
	t.Cleanup(func() { purge("a") })
	return fwd
}

func TestReasoningCarryToolLoop(t *testing.T) {
	bodies := make(chan string, 4)
	fwd := singleWorkerForwarder(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies <- string(b)
		if strings.Contains(string(b), "opaque-a") && strings.Contains(string(b), "refuse") {
			if strings.Contains(string(b), "refuse-sse") {
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, `data: {"type":"error","error":{"message":"Reasoning items with encrypted content are not supported"}}`+"\n\n")
				return
			}
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"error":{"message":"Could not decrypt the provided encrypted_content."}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sealedStream+sealedDone)
	})
	for p, model := range map[provider.ProviderName]string{provider.ProviderCodex: "gpt-5.4", provider.ProviderGrok: "grok-4.7"} {
		gw, key, other := parityGateway(t, p, fwd)
		for _, stream := range []bool{false, true} {
			for _, from := range []provider.Protocol{provider.ProtocolChat, provider.ProtocolMessages} {
				start := `"reasoning_effort":"high","tools":[{"type":"function","function":{"name":"one"}},{"type":"function","function":{"name":"two"}}]`
				more := `,{"role":"assistant","content":"checking","tool_calls":[{"id":"ID","type":"function","function":{"name":"one","arguments":"{}"}},{"id":"call_b","type":"function","function":{"name":"two","arguments":"{}"}}]},{"role":"tool","tool_call_id":"call_b","content":"B"},{"role":"tool","tool_call_id":"ID","content":"A"}`
				if from == provider.ProtocolMessages {
					start = `"max_tokens":1024,"thinking":{"type":"adaptive"},"output_config":{"effort":"high"},"tools":[{"name":"one"},{"name":"two"}]`
					more = `,{"role":"assistant","content":[{"type":"text","text":"checking"},{"type":"tool_use","id":"ID","name":"one","input":{}},{"type":"tool_use","id":"call_b","name":"two","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_b","content":"B"},{"type":"tool_result","tool_use_id":"ID","content":"A"}]}`
				}
				post := func(k, suffix string) (string, string) {
					body := fmt.Sprintf(`{"model":%q,"stream":%t,%s,"messages":[{"role":"user","content":"go"}%s]}`, model, stream, start, suffix)
					rec := parityPost(gw, k, from.EndpointPath(), body)
					if rec.Code != 200 || strings.Contains(rec.Body.String(), "opaque-") {
						t.Fatalf("%s %s %v: %d %s", p, from, stream, rec.Code, rec.Body.String())
					}
					return rec.Body.String(), <-bodies
				}
				reply, first := post(key, "")
				ids := regexp.MustCompile(`"id":"(call_a[^"]+)"`).FindStringSubmatch(reply)
				if len(ids) != 2 || originalCallID(ids[1]) != "call_a" || !strings.Contains(reply, `"id":"call_b"`) || strings.Contains(first, "reasoning.encrypted_content") != (p == provider.ProviderGrok) {
					t.Fatal(first, reply)
				}
				next := strings.ReplaceAll(more, "ID", ids[1])
				_, foreign := post(other, next)
				if strings.Contains(foreign, "opaque-") || strings.Contains(foreign, reasoningMarker) {
					t.Fatal(foreign)
				}
				_, sent := post(key, next)
				var q struct {
					Input []struct {
						Type   string
						CallID string `json:"call_id"`
					}
				}
				if json.Unmarshal([]byte(sent), &q) != nil || len(q.Input) != 8 ||
					q.Input[1].Type != "reasoning" || q.Input[2].Type != "reasoning" || q.Input[3].Type != "message" ||
					q.Input[4].CallID != "call_a" || q.Input[5].CallID != "call_b" || q.Input[6].CallID != "call_b" || q.Input[7].CallID != "call_a" ||
					strings.Count(sent, "opaque-a") != 1 || strings.Count(sent, "opaque-b") != 1 || !strings.Contains(sent, "9007199254740993") {
					t.Fatal(sent)
				}
				if p == provider.ProviderGrok {
					marker := `"refuse"`
					if stream {
						marker = `"refuse-sse"`
					}
					_, refused := post(key, strings.Replace(next, `"B"`, marker, 1))
					if !strings.Contains(refused, "opaque-a") || len(bodies) != 1 {
						t.Fatal("expected exactly one retry", refused, len(bodies))
					}
					retried := <-bodies
					_, later := post(key, next)
					for _, request := range []string{retried, later} {
						if strings.Contains(request, "opaque-") || strings.Count(request, "call_a") != 2 ||
							strings.Count(request, "call_b") != 2 || !strings.Contains(request, "checking") {
							t.Fatal(request)
						}
					}
				}
			}
		}
	}
}

func TestReasoningCarryScopeAndExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gw := &Gateway{}
		seat := scheduler.Seat{AccountID: "a", GroupID: "pool", Provider: provider.ProviderCodex}
		ctx := gw.withReasoningCarry(t.Context(), seat, "key", "group", "thread")
		a := ctx.Value(reasoningContextKey{}).(*reasoningAttempt)
		a.observe("rs", map[string]any{"type": "reasoning", "encrypted_content": "secret"})
		id := a.take().attach("Bash:0#1")
		a.commit()
		body := []byte(strings.ReplaceAll(`{"messages":[{"role":"assistant","content":[{"type":"tool_use","name":"f","id":"ID","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"ID","content":"ok"}]}]}`, "ID", messagesCallID(id)))
		check := func(scope reasoningScope, want bool) {
			translation := protocolTranslation{carry: &reasoningAttempt{store: &gw.reasoningCarry, scope: scope}}
			got, _, err := translation.request(provider.ProtocolMessages, provider.ProtocolResponses, body, "")
			if err != nil || strings.Contains(string(got), "secret") != want || strings.Count(string(got), "Bash:0#1") != 2 || strings.Contains(string(got), reasoningMarker) {
				t.Fatal(err, string(got))
			}
		}
		for i := 0; i < 6; i++ {
			sc := a.scope
			switch i {
			case 0:
				sc.key = "other"
			case 1:
				sc.account = "other"
			case 2:
				sc.provider = provider.ProviderGrok
			case 3:
				sc.group = "other"
			case 4:
				sc.seatGroup = "other"
			case 5:
				sc.affinity = "other"
			}
			check(sc, false)
		}
		check(a.scope, true)
		time.Sleep(historyTTL + time.Second)
		check(a.scope, false)
		if gw.reasoningCarry.used != 0 {
			t.Fatal("expired entries retained")
		}
		for _, raw := range []string{"plain", id[:len(id)-1], id[:len(id)-1] + "!", id + "x"} {
			if originalCallID(raw) != raw {
				t.Fatal(raw)
			}
		}
	})
}

func TestReasoningCarryTerminal(t *testing.T) {
	for _, tc := range []struct {
		mime, wire string
		want       bool
	}{
		{"application/json", `{"id":"r","status":"completed","output":[` + sealedOutput + `]}`, true},
		{"text/event-stream", sealedDone, true},
		{"text/event-stream", sealedStream, false},
		{"text/event-stream", sealedStream + "data: {\"type\":\"response.failed\"}\n\n", false},
		{"text/event-stream", sealedStream + "data: {\"type\":\"response.incomplete\"}\n\n", false},
	} {
		a := &reasoningAttempt{store: &reasoningCarry{}}
		tr := protocolTranslation{carry: a}
		rec := httptest.NewRecorder()
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {tc.mime}}, Body: io.NopCloser(strings.NewReader(tc.wire))}
		tr.reply(context.Background(), provider.ProtocolChat, provider.ProtocolResponses, "model", true, resp, rec, nil, nil, nil)
		if (len(a.store.entries) == 1) != tc.want || strings.Contains(rec.Body.String(), "opaque-") {
			t.Fatal(rec.Body.String())
		}
	}
}

func TestReasoningCarryConcurrent(t *testing.T) {
	var store reasoningCarry
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Go(func() {
			a := &reasoningAttempt{store: &store, scope: reasoningScope{key: fmt.Sprint(i)}}
			a.observe("key", map[string]any{"type": "reasoning", "encrypted_content": fmt.Sprint(i)})
			id := a.take().attach("same")
			a.commit()
			if store.lookup(a.scope, id) == nil || store.lookup(reasoningScope{}, id) != nil {
				t.Error("crossed references")
			}
		})
	}
	wg.Wait()
	if len(store.entries) != 16 {
		t.Fatal(len(store.entries))
	}
}

func TestReasoningCarryRetainsOrdinaryErrors(t *testing.T) {
	const refused = `{"error":{"code":"invalid_encrypted_content"}}`
	for _, tc := range []struct {
		status      int
		usage, body string
	}{
		{500, "", refused},
		{400, "in=1", refused},
		{400, "", `{"usage":{"input_tokens":3},"error":{"code":"invalid_encrypted_content"}}`},
		{400, "", `{"error":{"code":"content_policy_violation","message":"invalid_encrypted_content"}}`},
		{400, "", `{"error":{"message":"unknown tool"}}`},
		{400, "", strings.Repeat(" ", 64<<10) + refused},
	} {
		resp := &http.Response{StatusCode: tc.status, Header: http.Header{"X-Apiary-Usage": {tc.usage}}, Body: io.NopCloser(strings.NewReader(tc.body))}
		if grokRejectedHTTP(resp) {
			t.Fatal("unexpected retry")
		}
		b, err := io.ReadAll(resp.Body)
		if err != nil || string(b) != tc.body {
			t.Fatal("error body changed")
		}
	}
}

func TestReasoningCarryEviction(t *testing.T) {
	var store reasoningCarry
	a := &reasoningAttempt{store: &store}
	add := func() string {
		a.pending = &reasoningEntry{size: reasoningBudget / 2}
		id := a.take().attach("same")
		a.commit()
		return id
	}
	older, newer := add(), add()
	if store.lookup(a.scope, older) != nil || store.lookup(a.scope, newer) == nil || store.used > reasoningBudget {
		t.Fatal("cache budget")
	}
	for _, effort := range []string{"", "none", "high"} {
		a.scope.provider = provider.ProviderGrok
		q := &IRRequest{ReasoningEffort: effort}
		a.restore(q)
		if q.includeSealed != (effort == "high") {
			t.Fatal(effort)
		}
	}
}

func TestReasoningCarryMessagesThinking(t *testing.T) {
	for _, tc := range []struct {
		fields string
		want   bool
		effort string
	}{
		{`"thinking":{"type":"adaptive"}`, true, ""},
		{`"thinking":{"type":"enabled","budget_tokens":8192},"output_config":{}`, true, "medium"},
		{`"thinking":{"type":"enabled","budget_tokens":4096}`, true, "low"},
		{`"thinking":{"type":"enabled","budget_tokens":12001}`, true, "high"},
		{`"thinking":{"type":"enabled","budget_tokens":24001}`, true, "xhigh"},
		{`"thinking":{"type":"enabled","budget_tokens":24001},"output_config":{"effort":"high"}`, true, "high"},
		{`"thinking":{"type":"disabled"},"output_config":{"effort":"high"}`, false, ""},
		{`"thinking":{"type":"between_tools"},"output_config":{"effort":"high"}`, false, ""},
		{`"output_config":{"effort":"high"}`, false, ""},
	} {
		for _, p := range []provider.ProviderName{provider.ProviderCodex, provider.ProviderGrok} {
			tr := protocolTranslation{carry: &reasoningAttempt{scope: reasoningScope{provider: p}, store: &reasoningCarry{}}}
			body := []byte(`{` + tc.fields + `,"messages":[{"role":"user","content":"go"}]}`)
			wire, _, err := tr.request(provider.ProtocolMessages, provider.ProtocolResponses, body, "")
			var got struct {
				Reasoning *struct{ Effort, Summary string }
				Include   []string
			}
			if err != nil || json.Unmarshal(wire, &got) != nil || (got.Reasoning != nil) != tc.want ||
				(tc.want && (got.Reasoning.Summary != "auto" || got.Reasoning.Effort != tc.effort)) ||
				(len(got.Include) == 1 && got.Include[0] == "reasoning.encrypted_content") != (p == provider.ProviderGrok && tc.want) {
				t.Errorf("%s %s: %s %v", p, tc.fields, wire, err)
			}
		}
	}

	const turn = `{"thinking":{"type":"enabled","budget_tokens":31999},"messages":[{"role":"system","content":"context","output_config":{"effort":"low"}},{"role":"user","content":"go","output_config":{"effort":"high"}}]}`
	req, err := parseMessagesRequest([]byte(turn))
	if err != nil || req.ReasoningEffort != "high" {
		t.Fatal(req, err)
	}
}

func TestReasoningCarryRejectsReasoningText(t *testing.T) {
	for _, p := range []provider.ProviderName{provider.ProviderCodex, provider.ProviderGrok} {
		tr := protocolTranslation{carry: &reasoningAttempt{scope: reasoningScope{provider: p}, store: &reasoningCarry{}}}
		wire := strings.ReplaceAll(sealedStream+sealedDone, `"encrypted_content":"opaque-a"`, `"encrypted_content":"opaque-a","content":[{"type":"reasoning_text","text":"not replayable"}]`)
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(wire))}
		rec := httptest.NewRecorder()
		tr.reply(t.Context(), provider.ProtocolChat, provider.ProtocolResponses, "model", true, resp, rec, nil, nil, nil)
		match := regexp.MustCompile(`"id":"(call_a[^"]+)"`).FindStringSubmatch(rec.Body.String())
		if len(match) != 2 {
			t.Fatal(rec.Body.String())
		}
		body := []byte(fmt.Sprintf(`{"messages":[{"role":"assistant","tool_calls":[{"id":%q,"function":{"name":"one","arguments":"{}"}}]},{"role":"tool","tool_call_id":%q,"content":"result"}]}`, match[1], match[1]))
		got, _, err := tr.request(provider.ProtocolChat, provider.ProtocolResponses, body, "")
		if err != nil || strings.Contains(string(got), "opaque-a") || strings.Contains(string(got), "not replayable") || strings.Count(string(got), "opaque-b") != 1 {
			t.Errorf("%s: %s %v", p, got, err)
		}
	}
}

func TestGrokNativeSealedHistory(t *testing.T) {
	const denied = `{"error":{"message":"Reasoning items with encrypted content are not supported"}}`
	const ok = `{"id":"ok","status":"completed","output":[{"type":"reasoning","encrypted_content":"own"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"reply"}]}]}`
	const request = `{"model":"grok-4.7","store":false,"input":[{"type":"reasoning","encrypted_content":"own"},{"type":"reasoning","encrypted_content":"foreign"},{"type":"function_call","call_id":"call_x","name":"x","arguments":"{}","encrypted_content":"tool-seal"},{"type":"function_call_output","call_id":"call_x","output":"ok"},{"type":"message","role":"user","content":"continue","extension":9007199254740993}]}`
	for _, stream := range []bool{false, true} {
		bodies := make(chan string, 12)
		fwd := singleWorkerForwarder(t, func(w http.ResponseWriter, r *http.Request) {
			b, _ := io.ReadAll(r.Body)
			bodies <- string(b)
			reject := strings.Contains(string(b), "foreign")
			if stream {
				w.Header().Set("Content-Type", "text/event-stream")
				if reject {
					io.WriteString(w, `data: {"type":"response.failed","response":`+denied+"}\n\n")
					return
				}
				io.WriteString(w, `data: {"type":"response.completed","response":`+ok+"}\n\n")
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if reject {
				w.WriteHeader(400)
				io.WriteString(w, denied)
				return
			}
			io.WriteString(w, ok)
		})
		gw, key, other := parityGateway(t, provider.ProviderGrok, fwd)
		send := func(k, body string) []string {
			rec := parityPost(gw, k, "/v1/responses", body)
			if rec.Code != 200 || !strings.Contains(rec.Body.String(), "reply") {
				t.Fatal(rec.Code, rec.Body)
			}
			var sent []string
			for len(bodies) > 0 {
				sent = append(sent, <-bodies)
			}
			return sent
		}
		send(key, `{"model":"grok-4.7","store":false,"input":"hi"}`)
		got := send(key, request)
		if len(got) != 2 || !strings.Contains(got[0], "foreign") || !strings.Contains(got[1], `"own"`) || strings.Contains(got[1], "foreign") || strings.Contains(got[1], "tool-seal") || strings.Count(got[1], "call_x") != 2 || !strings.Contains(got[1], "9007199254740993") {
			t.Fatal(stream, got)
		}
		if next := send(key, request); len(next) != 1 || next[0] != got[1] {
			t.Fatal("refused seal replayed", next)
		}
		if next := send(other, request); len(next) != 2 || !strings.Contains(next[0], "foreign") || strings.Contains(next[1], `"own"`) {
			t.Fatal("cross-key ownership", next)
		}
		if len(gw.history.byID) > 0 {
			t.Fatal("cached store:false request")
		}
	}
}

func TestGrokSealedReplayProgress(t *testing.T) {
	const input = `{"model":"grok-4.7","stream":true,"input":[{"type":"reasoning","encrypted_content":"secret"},{"role":"user","content":"q"}]}`
	const failure = `data: {"type":"response.failed","response":{"error":{"code":"invalid_encrypted_content"}}}` + "\n\n"
	for _, wire := range []string{
		`data: {"type":"response.output_text.delta","delta":"ok"}` + "\n\n" + failure,
		`data: {"type":"response.in_progress","response":{"usage":{"input_tokens":3}}}` + "\n\n" + failure,
		`data: {"type":"response.failed","response":{"error":{"code":"cyber_policy","message":"invalid_encrypted_content"}}}` + "\n\n",
		`data: {"type":"error","noRetry":true,"error":{"message":"invalid_encrypted_content","noRetry":false}}` + "\n\n",
		`data: {"type":"error","error":{"message":"invalid_encrypted_content","noRetry":true}}` + "\n\n",
		`data: {"type":"error","error":{"code":"invalid_request_error","message":"bad request"}}` + "\n\n",
	} {
		sent := make(chan bool, 8)
		fwd := singleWorkerForwarder(t, func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			sent <- true
			w.Header().Set("Content-Type", "text/event-stream")
			io.WriteString(w, wire)
		})
		gw, key, _ := parityGateway(t, provider.ProviderGrok, fwd)
		rec := parityPost(gw, key, "/v1/responses", input)
		if len(sent) != 1 || len(gw.reasoningCarry.seals) != 0 {
			t.Fatal(wire, rec.Code, rec.Body, len(sent))
		}
	}
}

func TestGrokSealedStages(t *testing.T) {
	const body = `{"input":[{"type":"reasoning","encrypted_content":"known"},{"type":"reasoning","encrypted_content":"foreign"},{"type":"compaction","encrypted_content":"checkpoint"},{"role":"user","content":"keep"}]}`
	for _, protected := range []bool{true, false} {
		a := &reasoningAttempt{store: &reasoningCarry{}, scope: reasoningScope{provider: provider.ProviderGrok, account: "a"}}
		a.noteGrokItem([]byte(`{"type":"reasoning","encrypted_content":"known"}`))
		r := grokReplay{attempt: a, checkpoint: protected}
		b, ok := r.next([]byte(body))
		if !ok || strings.Contains(string(b), "foreign") || !strings.Contains(string(b), "known") {
			t.Fatal(string(b))
		}
		b, ok = r.next(b)
		if !ok || strings.Contains(string(b), "known") || !strings.Contains(string(b), "checkpoint") {
			t.Fatal(string(b))
		}
		b, ok = r.next(b)
		if ok == protected || strings.Contains(string(b), "checkpoint") != protected || !strings.Contains(string(b), "keep") {
			t.Fatal(string(b))
		}
		if _, ok = r.next(b); ok {
			t.Fatal("unbounded replay")
		}
		a.scope.account = "b"
		if _, changed := (&grokReplay{attempt: a}).filter([]byte(body)); changed {
			t.Fatal("account B inherited account A's refusal")
		}
	}
}

func TestGrokRejectsReplayAcrossAccounts(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		veto   bool
	}{
		{502, `{"error":{"code":"invalid_encrypted_content"},"usage":{"input_tokens":3}}`, false},
		{502, `{"error":{"code":"invalid_encrypted_content"},"output_text":"started"}`, false},
		{400, `{"error":{"code":"invalid_encrypted_content"}}`, true},
		{200, `data: {"type":"error","error":{"code":"invalid_encrypted_content"}}` + "\n\n", true},
	} {
		calls := make(chan string, 10)
		fwd := singleWorkerForwarder(t, func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			if tc.veto {
				w.Header().Set("X-Should-Retry", "false")
			}
			if tc.status == 200 {
				w.Header().Set("Content-Type", "text/event-stream")
			}
			w.WriteHeader(tc.status)
			io.WriteString(w, tc.body)
		})
		gw, key, _ := parityGateway(t, provider.ProviderGrok, func(ctx context.Context, s scheduler.Seat, r *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
			calls <- s.AccountID
			if s.AccountID != "a" {
				return 500, false
			}
			return fwd(ctx, s, r, b, w)
		})
		seats, _ := gw.SeatsFunc(t.Context())
		second := seats[0]
		second.AccountID = "b"
		gw.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) { return append(seats, second), nil }
		rec := parityPost(gw, key, "/v1/responses", `{"model":"grok-4.7","input":[{"type":"reasoning","encrypted_content":"secret"},{"role":"user","content":"q"}]}`)
		if len(calls) != 1 || <-calls != "a" || len(gw.reasoningCarry.seals) != 0 {
			t.Fatal(tc, rec.Code, rec.Body)
		}
	}
}

func TestGrokSealOwnershipFromStream(t *testing.T) {
	const nested = `{"type":"agent_message","content":[{"type":"input_text","text":"Message Type: MESSAGE\nhi"},{"type":"encrypted_content","encrypted_content":"owned"}]}`
	a := &reasoningAttempt{store: &reasoningCarry{}, scope: reasoningScope{provider: provider.ProviderGrok, account: "a"}}
	w := &historyWriter{ResponseWriter: httptest.NewRecorder(), turn: &historyTurn{}, grok: a}
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(200)
	fmt.Fprintf(w, `data: {"type":"response.output_item.done","item":%s}`+"\n\n"+sealedDone, nested)
	w.save(new(responseHistory))
	b, ok := (&grokReplay{attempt: a}).next([]byte(`{"input":[` + nested + `,{"type":"reasoning","encrypted_content":"foreign"}]}`))
	if !ok || !strings.Contains(string(b), "owned") || strings.Contains(string(b), "foreign") {
		t.Fatal(string(b))
	}
}

func TestGrokReplayPreservesLargeCode(t *testing.T) {
	code := strings.Repeat("<&>", 1<<20)
	body := []byte(`{"input":[{"type":"reasoning","encrypted_content":"bad"},{"role":"user","content":"` + code + `"}]}`)
	a := &reasoningAttempt{store: &reasoningCarry{}, scope: reasoningScope{provider: provider.ProviderGrok, account: "a"}}
	out, ok := (&grokReplay{attempt: a}).next(body)
	if !ok || len(out) >= len(body) || !strings.Contains(string(out), code) {
		t.Fatal(ok, len(body), len(out))
	}
}

func TestGrokRetainsOwnCompactionAfterRefusal(t *testing.T) {
	sent := make(chan string, 8)
	fwd := singleWorkerForwarder(t, func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		sent <- string(b)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(string(b), "seed") {
			io.WriteString(w, `{"id":"ok","status":"completed","output":[{"type":"compaction","encrypted_content":"own"}]}`)
			return
		}
		w.WriteHeader(400)
		io.WriteString(w, `{"error":{"code":"invalid_encrypted_content"}}`)
	})
	gw, k, _ := parityGateway(t, provider.ProviderGrok, fwd)
	parityPost(gw, k, "/v1/responses", `{"model":"grok-4.7","store":false,"input":"seed"}`)
	<-sent
	for i := 0; i < 2; i++ {
		rec := parityPost(gw, k, "/v1/responses", `{"model":"grok-4.7","store":false,"input":[{"type":"compaction","encrypted_content":"own"},{"role":"user","content":"hello"}]}`)
		if rec.Code != 400 || len(sent) != 1 || !strings.Contains(<-sent, `"own"`) {
			t.Fatal(rec.Code, len(sent), rec.Body)
		}
	}
}
