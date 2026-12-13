package gateway

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func TestColdClaudeRequiresCompleteBatch(t *testing.T) {
	for _, mode := range []string{"purged", "changed-model", "expired", "offline"} {
		t.Run(mode, func(t *testing.T) {
			var forwarded int
			gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, func(_ context.Context, s scheduler.Seat, r *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
				forwarded++
				w.WriteHeader(200)
				return 200, false
			})
			gw.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
				return []scheduler.Seat{{AccountID: "b", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 2}}, nil
			}
			model := "claude-sonnet-4-5"
			for _, id := range []string{"one", "two"} {
				gw.RegisterParkedCallWithModel("", id, "a", "sess", model, time.Minute)
			}
			switch mode {
			case "purged":
				gw.PurgeAccount("a")
			case "expired":
				for id, r := range gw.parkedCalls {
					r.expiresAt = time.Now().Add(-time.Second)
					gw.parkedCalls[id] = r
				}
			case "changed-model":
				model = "claude-opus-4-6"
			}
			const history = `{"role":"user","content":"ask"},{"role":"assistant","content":[{"type":"tool_use","name":"f","id":"one","input":{}},{"type":"tool_use","name":"g","id":"two","input":{}}]},`
			const one = `{"type":"tool_result","tool_use_id":"one","content":"ok"}`
			const two = `{"type":"tool_result","tool_use_id":"two","content":"ok"}`
			for _, test := range []struct {
				prefix, data string
				want         int
			}{{"", one, 400}, {history, one, 400}, {history, one + "," + two, 200}} {
				r := parityPost(gw, key, "/v1/messages", `{"model":"`+model+`","messages":[`+test.prefix+`{"role":"user","content":[`+test.data+`]}]}`)
				if r.Code != test.want || test.want == 400 && (!strings.Contains(r.Body.String(), "incomplete_tool_results") || forwarded != 0) {
					t.Fatal(r.Code, forwarded, r.Body.String())
				}
			}
		})
	}
}

func TestRewrittenClaudeToolIDs(t *testing.T) {
	const model = "claude-sonnet-4-5"
	const body = `{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"ask"},{"role":"assistant","content":[{"type":"tool_use","id":"TU-1","name":"calc","input":{"n":1}},{"type":"tool_use","id":"TU-2","name":"calc","input":{"n":2}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"TU-2","content":"two"},{"type":"tool_result","tool_use_id":"TU-1","content":"one"}]},{"role":"system","content":"<total_tokens>20</total_tokens>"}]}`
	var session string
	gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, func(ctx context.Context, s scheduler.Seat, r *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
		session = getInternalSessionID(ctx)
		w.WriteHeader(200)
		return 200, false
	})
	gk, err := gw.Store.LookupGatewayKey(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	hint := hashSessionAffinityKey(gk.ID, "same-chat")
	digest, _ := claudebridge.ToolResultMatch([]byte(body), gk.ID, hint)
	if digest == "" {
		t.Fatal("no match")
	}
	register := func(session string) {
		for i, id := range []string{"one", "two"} {
			gw.registerParkedCall(gk.ID, id+session, "a", session, model, "one"+session, time.Minute, toolProof{digest, i})
		}
	}
	register("s")
	ids := extractIncomingToolUseIDs([]byte(body))
	if len(ids) != 2 {
		t.Fatal(ids)
	}
	check := func(in string) []string { return gw.remapToolIDs(gk.ID, hint, model, "/v1/messages", []byte(in), ids) }
	if strings.Join(check(body), ",") != "twos,ones" || check(strings.Replace(body, "ask", "other", 1)) != nil || check(strings.Replace(body, `"n":1`, `"n":3`, 1)) != nil {
		t.Fatal("remap was not unique")
	}
	register("alt")
	if check(body) != nil {
		t.Fatal("ambiguous")
	}
	gw.consumeToolCallRoutes(gk.ID, []string{"onealt", "twoalt"})
	r := parityPost(gw, key, "/v1/messages", body)
	if r.Code != 200 || session != "s" || len(gw.parkedCalls) != 0 {
		t.Fatal(r.Code, r.Body.String(), session, gw.parkedCalls)
	}
}

func TestMessagesToolIDsWakeOnOriginalID(t *testing.T) {
	const id = "Bash:0#a65b"
	gw, key, _ := parityGateway(t, provider.ProviderClaudeCode, func(ctx context.Context, s scheduler.Seat, r *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
		live := protocolTranslation{liveTools: getInternalSessionID(ctx) != ""}
		body, _, err := live.request(provider.ProtocolMessages, provider.ProtocolMessages, b, "")
		if getInternalSessionID(ctx) != "sess" || err != nil || strings.Count(string(body), id) != 2 || !strings.Contains(string(body), "native_extra") {
			t.Errorf("session %s, %v %s", getInternalSessionID(ctx), err, body)
		}
		w.WriteHeader(200)
		return 200, false
	})
	gw.RegisterParkedCallWithModel("", id, "a", "sess", "claude-sonnet-4-5", time.Minute)
	safe := messagesCallID(id)
	r := parityPost(gw, key, "/v1/messages", `{"model":"claude-sonnet-4-5","messages":[{"role":"assistant","content":[{"type":"tool_use","id":"`+safe+`","input":{},"name":"Bash"}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"`+safe+`","content":"ok","native_extra":true}]}]}`)
	if r.Code != 200 || len(gw.parkedCalls) != 0 {
		t.Fatal(r.Code, r.Body.String(), gw.parkedCalls)
	}
}
