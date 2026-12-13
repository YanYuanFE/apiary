package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func TestKnownToolBatchRequiresAllResultsOnReplay(t *testing.T) {
	const model = "claude-sonnet-4-5"
	for _, mode := range []string{"purged", "expired", "changed-provider", "changed-model", "offline"} {
		t.Run(mode, func(t *testing.T) {
			var forwarded int
			gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, func(ctx context.Context, seat scheduler.Seat, _ *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
				forwarded++
				if getInternalSessionID(ctx) != "" || seat.AccountID != "b" {
					t.Errorf("expected cold replay, got seat %s session %s", seat.AccountID, getInternalSessionID(ctx))
				}
				w.WriteHeader(200)
				return 200, false
			})
			k, err := gw.Store.LookupGatewayKey(t.Context(), key)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range []string{"u1", "u2"} {
				gw.registerParkedCall(k.ID, id, "a", "live", model, "u1", time.Minute)
			}
			target, platform := model, provider.ProviderClaudeCode
			switch mode {
			case "purged":
				gw.PurgeAccount("a")
			case "expired":
				for id, r := range gw.parkedCalls {
					r.expiresAt = time.Now().Add(-time.Second)
					gw.parkedCalls[id] = r
				}
			case "changed-provider":
				target, platform = "codex/gpt-5.4", provider.ProviderCodex
			case "changed-model":
				target = "claude-opus-4-6"
			}
			gw.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
				return []scheduler.Seat{{AccountID: "b", Provider: platform, Status: hive.StatusReady, MaxActive: 1}}, nil
			}
			const call1 = `{"type":"function_call","call_id":"u1","name":"calc","arguments":"{}"},`
			const call2 = `{"type":"function_call","call_id":"u2","name":"calc","arguments":"{}"},`
			const result1 = `{"type":"function_call_output","call_id":"u1","output":"a"}`
			const result2 = `{"type":"function_call_output","call_id":"u2","output":"b"}`
			post := func(items string, want int) {
				t.Helper()
				raw := fmt.Sprintf(`{"model":%q,"input":[{"role":"user","content":"ask"},%s]}`, target, items)
				r := parityPost(gw, key, "/v1/responses", raw)
				if r.Code != want || want == 400 && (forwarded != 0 || !strings.Contains(r.Body.String(), "incomplete_tool_results")) {
					t.Fatalf("%s: HTTP %d, forwarded %d: %s", items, r.Code, forwarded, r.Body.String())
				}
			}
			post(result1, 400)
			post(call1+result1, 400)
			post(call1+call2+result1, 400)
			if mode == "changed-provider" && len(gw.parkedCalls) != 2 {
				t.Fatal("partial replay consumed live calls")
			}
			post(call1+call2+result2+","+result1, 200)
			if forwarded != 1 {
				t.Fatalf("cold forwards = %d", forwarded)
			}
		})
	}
}

func TestMixedToolBatchesRejectedBeforeForward(t *testing.T) {
	gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, func(context.Context, scheduler.Seat, *http.Request, []byte, http.ResponseWriter) (int, bool) {
		t.Fatal("mixed results reached worker")
		return 200, false
	})
	const model = "claude-sonnet-4-5"
	for _, entry := range []struct{ id, session string }{{"one", "live"}, {"two", "other"}, {"three", "live"}} {
		gw.registerParkedCall("", entry.id, "a", entry.session, model, entry.id, time.Minute)
	}
	for _, second := range []string{"two", "three", "unknown", "one"} {
		body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"one","content":"ok"},{"type":"tool_result","tool_use_id":%q,"content":"ok"}]}]}`, model, second)
		r := parityPost(gw, key, "/v1/messages", body)
		if r.Code != 400 || !strings.Contains(r.Body.String(), "incomplete_tool_results") {
			t.Fatalf("%s: %d %s", second, r.Code, r.Body.String())
		}
	}
	if active, parked := gw.tracker().Counts("a"); active != 0 || parked != 3 {
		t.Fatal(active, parked)
	}
}

func TestUnrelatedCodexToolOutputDoesNotRequireClaudeReplay(t *testing.T) {
	gw, key, _ := parityGateway(t, provider.ProviderCodex, func(_ context.Context, _ scheduler.Seat, _ *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
		w.WriteHeader(200)
		return 200, false
	})
	gw.registerParkedCall("one", "u1", "a", "live", "claude-sonnet-4-5", "u1", time.Minute, toolProof{"digest", 0})
	if gw.hasToolMatch("one", "gpt-5.4") || gw.hasToolMatch("other", "claude-sonnet-4-5") {
		t.Fatal("unrelated tool output should not require Messages translation")
	}
	for _, item := range []string{`{"type":"function_call_output","call_id":"other","output":"notice"}`, `{"type":"function_call_output","output":"notice"}`} {
		r := parityPost(gw, key, "/v1/responses", `{"model":"gpt-5.4","input":[`+item+`]}`)
		if r.Code != 200 || len(gw.parkedCalls) != 1 {
			t.Fatalf("HTTP %d, parked = %d", r.Code, len(gw.parkedCalls))
		}
	}
}

func TestSharedResponseHistoryUsesEachClientsAliases(t *testing.T) {
	const model = "claude-sonnet-4-5"
	const base = `{"model":"claude-sonnet-4-5","input":[{"type":"message","role":"user","content":"ask"},{"type":"function_call","call_id":"X1","name":"calc","arguments":"{\"n\":1}"},{"type":"function_call","call_id":"X2","name":"calc","arguments":"{\"n\":2}"},`
	request := func(alias string, i int) string {
		return strings.ReplaceAll(base+fmt.Sprintf(`{"type":"function_call_output","call_id":"X%d","output":"result%d"}]}`, i, i), "X", alias)
	}
	ready := make(chan struct{})
	gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, func(ctx context.Context, _ scheduler.Seat, _ *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
		part, _ := ctx.Value(wakeupPartKey{}).(*wakeupPart)
		if part == nil || getInternalSessionID(ctx) != "live" {
			t.Error("wrong route")
			return 400, false
		}
		part.shared = true
		if ctx.Value(joinWakeupKey{}) == true {
			close(ready)
		}
		select {
		case <-ready:
		case <-time.After(2 * time.Second):
			t.Error("failed to join")
		}
		id := "x"
		if strings.Contains(string(b), "result2") {
			id = "y"
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"id":%q,"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}]}`, id)
		return 200, false
	})
	k, err := gw.Store.LookupGatewayKey(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	body, _, err := TranslateRequestBody(provider.ProtocolResponses, provider.ProtocolMessages, []byte(request("x", 1)), model)
	if err != nil {
		t.Fatal(err)
	}
	digest, _ := claudebridge.ToolResultMatch(body, k.ID, hashSessionAffinityKey(k.ID, "same-chat"))
	if digest == "" {
		t.Fatal("no digest")
	}
	for i, id := range []string{"u1", "u2"} {
		gw.registerParkedCall(k.ID, id, "a", "live", model, "u1", time.Minute, toolProof{digest, i})
	}
	done := make(chan int, 2)
	for _, req := range []string{request("x", 1), request("y", 2)} {
		go func() { done <- parityPost(gw, key, "/v1/responses", req).Code }()
	}
	for range 2 {
		if code := <-done; code != 200 {
			t.Error(code)
		}
	}
	for _, id := range []string{"x", "y"} {
		req, _, err := gw.history.prepare(historyScope{key: k.ID}, []byte(fmt.Sprintf(`{"previous_response_id":%q,"input":"next"}`, id)), false)
		var q struct {
			Input []struct {
				CallID string `json:"call_id"`
				Output string
			}
		}
		if err != nil || json.Unmarshal(req, &q) != nil || len(q.Input) != 7 {
			t.Fatalf("saved %s: %s, err=%v", id, req, err)
		}
		for i, item := range q.Input[3:5] {
			if item.CallID != fmt.Sprintf("%s%d", id, i+1) || item.Output != fmt.Sprintf("result%d", i+1) {
				t.Errorf("saved %s: %s", id, req)
			}
		}
	}
	if active, parked := gw.tracker().Counts("a"); active != 0 || parked != 0 {
		t.Fatal(active, parked)
	}
}

func TestConfirmedSharedBatchReleasesDisconnectedSibling(t *testing.T) {
	ready := make(chan struct{})
	gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, func(ctx context.Context, _ scheduler.Seat, _ *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
		if ctx.Value(joinWakeupKey{}) == true {
			close(ready)
			// The worker already took this result but the caller went away
			// before we received the worker's acknowledgement.
			return 499, false
		}
		select {
		case <-ready:
		case <-time.After(2 * time.Second):
			t.Error("sibling did not join")
			return 400, false
		}
		ctx.Value(wakeupPartKey{}).(*wakeupPart).shared = true
		w.WriteHeader(200)
		return 200, false
	})
	for _, id := range []string{"one", "two"} {
		gw.RegisterParkedCall("", id, "a", "live", time.Minute)
	}
	done := make(chan struct{}, 2)
	for _, id := range []string{"one", "two"} {
		go func() {
			body := fmt.Sprintf(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":%q,"content":"ok"}]}]}`, id)
			parityPost(gw, key, "/v1/messages", body)
			done <- struct{}{}
		}()
	}
	<-done
	<-done
	if active, parked := gw.tracker().Counts("a"); active != 0 || parked != 0 || len(gw.parkedCalls) != 0 {
		t.Fatal(active, parked, gw.parkedCalls)
	}
}

func TestLateWakeupCannotConsumeReplacementBatch(t *testing.T) {
	gw := &Gateway{}
	gw.RegisterParkedCall("k", "one", "a", "live", time.Minute)
	old := gw.parkedCalls["one"].batch
	gw.PurgeAccount("a")
	gw.RegisterParkedCall("k", "one", "a", "new", time.Minute)
	gw.consumeToolBatch("k", []string{"one"}, old)
	if pod, sid, ok := gw.peekToolCallRoutes("k", "", []string{"one"}); !ok || pod != "a" || sid != "new" {
		t.Fatal(pod, sid, ok)
	}
}
