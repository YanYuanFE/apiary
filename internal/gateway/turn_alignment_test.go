package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func TestLateInstructionsStayInTurn(t *testing.T) {
	for _, tc := range []struct {
		from provider.Protocol
		body string
	}{
		{provider.ProtocolChat, `{"messages":[{"role":"system","content":"prefix"},{"role":"user","content":"q"},{"role":"assistant","content":"a"},{"role":"system","content":"late"},{"role":"developer","content":"extra"},{"role":"user","content":"next"}]}`},
		{provider.ProtocolResponses, `{"input":[{"role":"developer","content":"prefix"},{"role":"user","content":"q"},{"type":"reasoning","encrypted_content":"hidden"},{"role":"system","content":"late"},{"role":"developer","content":"extra"},{"role":"user","content":"next"}]}`},
		{provider.ProtocolResponses, `{"instructions":"prefix","input":[{"role":"user","content":"q"},{"type":"function_call","name":"one","call_id":"b","arguments":"{}"},{"role":"developer","content":"late"},{"type":"function_call_output","call_id":"b","output":"result"},{"role":"system","content":"extra"},{"role":"user","content":"next"}]}`},
	} {
		b, _, err := TranslateRequestBody(tc.from, provider.ProtocolMessages, []byte(tc.body), "claude-sonnet-4-5")
		var out struct {
			System   string
			Messages []struct {
				Role    string
				Content []struct{ Text, Type string }
			}
		}
		if err != nil || json.Unmarshal(b, &out) != nil || out.System != "prefix" || len(out.Messages) < 2 {
			t.Fatal(err, string(b))
		}
		last := out.Messages[len(out.Messages)-1]
		if last.Role != "user" || len(last.Content) != 3 || last.Content[0].Text != "<system-reminder>\nlate\n</system-reminder>" || last.Content[1].Text != "<system-reminder>\nextra\n</system-reminder>" || last.Content[2].Text != "next" || strings.Contains(string(b), "unavailable") {
			t.Fatal(string(b))
		}
		if tc.from == provider.ProtocolChat {
			tr := protocolTranslation{codexInstructions: true}
			wire, _, err := tr.request(tc.from, provider.ProtocolResponses, []byte(tc.body), "gpt-5.4")
			var codex struct {
				Instructions string
				Input        []struct{ Role string }
			}
			if err != nil || json.Unmarshal(wire, &codex) != nil || codex.Instructions != "prefix" || len(codex.Input) != 5 || codex.Input[2].Role != "system" || codex.Input[3].Role != "developer" {
				t.Fatal(err, string(wire))
			}
		} else {
			wire, _, err := TranslateRequestBody(tc.from, provider.ProtocolResponses, []byte(tc.body), "")
			if err != nil || string(wire) != tc.body {
				t.Fatal("native input changed", err, string(wire))
			}
		}
	}
}

func TestWSCreatePreservesRawFields(t *testing.T) {
	for _, nested := range []bool{true, false} {
		payload := `"strange\"key":9007199254740993,"input":[{"content":"\\n\\t","role":"user"}],"model":"a","mo\u0064el":"last","stream":false,"generate":true`
		if nested {
			payload = `"model":"outer","response":{` + payload + "}"
		}
		frame := []byte(`{"type":"response.create",` + payload + "}")
		b, model, warm, err := buildHTTPBodyFromWSFrame(frame, "fallback")
		clear(frame)
		var obj map[string]json.RawMessage
		if err != nil || model != "last" || warm || json.Unmarshal(b, &obj) != nil || string(obj[`strange"key`]) != "9007199254740993" || string(obj["stream"]) != "true" || obj["generate"] != nil || obj["type"] != nil || obj["response"] != nil {
			t.Fatal(err, model, string(b))
		}
	}
	b, m, warm, err := buildHTTPBodyFromWSFrame([]byte(`{"type":"response.create","generate":false,"input":[]}`), `text"quote`)
	if err != nil || !warm || m != `text"quote` || !json.Valid(b) || strings.Contains(string(b), `"stream"`) {
		t.Fatal(err, m, string(b))
	}
	for _, invalid := range []string{`{"type":"response.create","input":[]}{}`, `{"type":"response.cancel"}`, `null`, `{"type":"response.create","input":[1,]}`} {
		if _, _, _, err := buildHTTPBodyFromWSFrame([]byte(invalid), ""); err == nil {
			t.Fatal(invalid)
		}
	}
}

func BenchmarkWSCreateBody(b *testing.B) {
	for _, mb := range []int{1, 8} {
		b.Run(fmt.Sprintf("%dMiB", mb), func(b *testing.B) {
			raw := []byte(`{"type":"response.create","model":"gpt-5.4-mini","input":[{"role":"user","content":"` + strings.Repeat("x", mb<<20) + `"}],"tools":[{"type":"function","name":"t"}]}`)
			b.ReportAllocs()
			for b.Loop() {
				body, _, _, err := buildHTTPBodyFromWSFrame(raw, "")
				if err != nil || len(body) < mb<<20 {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestAffinityOnlyForAnsweredTurns(t *testing.T) {
	const input = `{"stream":true,"model":"gpt-5.4","input":"hello"}`
	const delta = `data: {"type":"response.output_text.delta","delta":"hello"}` + "\n\n"
	for _, tail := range []string{"", `data: {"type":"response.cancelled","response":{"status":"cancelled"}}`, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"server_error","message":"failed"}}}`} {
		outcome := "ok"
		gw, k, _ := parityGateway(t, provider.ProviderCodex, func(ctx context.Context, s scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			switch outcome {
			case "ok":
				w.Header().Set("Content-Type", "application/json")
				io.WriteString(w, `{"id":"ok","status":"completed","output":[]}`)
				return 200, false
			case "bad":
				w.WriteHeader(400)
				io.WriteString(w, `{"error":{"code":"invalid_request","message":"bad"}}`)
				return 400, false
			case "client":
				return 499, false
			default:
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, delta+tail+"\n\n")
				return 200, false
			}
		})
		post := func() { parityPost(gw, k, "/v1/responses", input) }
		post()
		if len(gw.sessionAffinity) != 1 {
			t.Fatal("missing affinity")
		}
		for key, prior := range gw.sessionAffinity {
			for _, outcome = range []string{"bad", "client"} {
				post()
				if gw.sessionAffinity[key].expiresAt != prior.expiresAt {
					t.Fatal("affinity touched", outcome)
				}
			}
			gw.forgetUnanswered(key, "a", time.Now().Add(-time.Minute))
			if len(gw.sessionAffinity) != 1 {
				t.Fatal("stale turn removed newer affinity")
			}
		}
		outcome = "late failure"
		post()
		if len(gw.sessionAffinity) != 0 {
			t.Fatal("failed stream kept affinity", tail)
		}
	}
}

func TestToolRoundEndsWithReminder(t *testing.T) {
	const turn = `{"messages":[{"role":"assistant","content":"","tool_calls":[{"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c1","content":"done"},{"role":"system","content":"nudge"}]}`
	b, _, err := TranslateRequestBody(provider.ProtocolChat, provider.ProtocolMessages, []byte(turn), "claude-sonnet-4-5")
	var v struct {
		Messages []struct {
			Role    string
			Content []struct{ Type, Text string }
		}
	}
	if err != nil || json.Unmarshal(b, &v) != nil || len(v.Messages) != 2 {
		t.Fatal(string(b), err)
	}
	last := v.Messages[1]
	if last.Role != "user" || len(last.Content) != 2 || last.Content[0].Type != "tool_result" || !strings.Contains(last.Content[1].Text, "nudge") {
		t.Fatal(string(b))
	}
	req, err := parseMessagesRequest([]byte(`{"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"c1","content":"done"}]},{"role":"system","content":"nudge"}]}`))
	if err != nil || req.System != "" || len(req.Messages) != 2 {
		t.Fatal(req, err)
	}
}

func TestPolicyStopBeforeOutput(t *testing.T) {
	for _, wire := range []string{
		`{"type":"response.incomplete","response":{"incomplete_details":{"reason":"content_filter"}}}`,
		`{"type":"response.completed","response":{"status":"incomplete","incomplete_details":{"reason":"content_filter"}}}`,
		`{"type":"message_delta","delta":{"stop_reason":"refusal"}}`,
		`{"choices":[{"finish_reason":"sensitive","delta":{}}]}`,
		`{"type":"response.failed","response":{"status":"failed"},"error":{"code":"cyber_policy","message":"blocked"}}`,
	} {
		p := peekSSEBeforeCommit(strings.NewReader("data: " + wire + "\n\n"))
		if p.rest != nil {
			p.rest.Close()
		}
		if !p.failed || p.status != 400 || !provider.IsPolicyError(p.errCode) {
			t.Fatal(wire, p)
		}
	}
	for _, wire := range []string{
		`{"status":"incomplete","incomplete_details":{"reason":"content_filter"}}`,
		`{"choices":[{"finish_reason":"sensitive","message":{"content":null}}]}`,
		`{"stop_reason":"refusal","content":[]}`,
	} {
		if policyStop("", []byte(wire)) == nil {
			t.Fatal(wire)
		}
	}
	for _, wire := range []string{
		`{"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}}`,
		`{"choices":[{"finish_reason":"sensitive","message":{"content":"done"}}]}`,
		`{"stop_reason":"refusal","content":[{"type":"text","text":"done"}]}`,
	} {
		if policyStop("", []byte(wire)) != nil {
			t.Fatal(wire)
		}
	}
}

func TestWSCanonicalValuesAndBodyOwnership(t *testing.T) {
	frame := []byte("{ \"type\":\"response.create\", \"model\":\"m\", \"input\": [  { \"content\":\"<a>&\u2028\u2029\", \"role\": \"user\" } ] }")
	raw, _, _, err := buildHTTPBodyFromWSFrame(frame, "")
	var expected map[string]json.RawMessage
	if err != nil || json.Unmarshal(frame, &expected) != nil {
		t.Fatal(err)
	}
	delete(expected, "type")
	expected["stream"] = json.RawMessage("true")
	want, _ := json.Marshal(expected)
	if string(raw) != string(want) {
		t.Fatal(string(raw), string(want))
	}
	req := httptest.NewRequest("POST", "/v1/responses", nil)
	hold := &bodyReservation{gw: new(Gateway)}
	setSocketPostBody(req, raw, hold)
	got, fail := hold.readHTTP(httptest.NewRecorder(), req)
	if fail != nil || len(got) != len(raw) || &got[0] != &raw[0] {
		t.Fatal(fail)
	}
	if _, err := req.Body.Read(make([]byte, 1)); err != io.EOF {
		t.Fatal("body not consumed", err)
	}
	again, err := req.GetBody()
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	b, err := io.ReadAll(again)
	if err != nil || string(b) != string(raw) {
		t.Fatal(err, string(b))
	}
}
