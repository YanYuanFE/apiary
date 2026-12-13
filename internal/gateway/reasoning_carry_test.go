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

func TestReasoningCarryToolLoop(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "apiary-carry-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	sock := claudebridge.WorkerSocketPath(dir, "a")
	if err = os.MkdirAll(filepath.Dir(sock), 0700); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	bodies := make(chan string, 4)
	srv := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies <- string(b)
		if strings.Contains(string(b), "opaque-a") && strings.Contains(string(b), "refuse") {
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"error":{"message":"Could not decrypt the provided encrypted_content."}}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, sealedStream+sealedDone)
	})}
	go srv.Serve(ln)
	defer srv.Close()
	fwd, purge := NewManagedUnixWorkerForwarder(dir)
	defer purge("a")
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
					_, refused := post(key, strings.Replace(next, `"B"`, `"refuse"`, 1))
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
		a := &reasoningAttempt{store: &reasoningCarry{}, scope: reasoningScope{provider: provider.ProviderGrok}, replayed: map[string]bool{"key": true}}
		resp := &http.Response{StatusCode: tc.status, Header: http.Header{"X-Apiary-Usage": {tc.usage}}, Body: io.NopCloser(strings.NewReader(tc.body))}
		if a.rejected(resp) {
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
