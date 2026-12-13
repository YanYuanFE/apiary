package gateway

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func TestCompactionPinsWriter(t *testing.T) {
	const seal = `{"type":"compaction_summary","encrypted_content":"owned"}`
	const use = `{"model":"gpt-5","input":[` + seal + `,{"type":"compaction","encrypted_content":"unknown"},{"role":"user","content":"next"}]}`
	for _, path := range []string{"/v1/responses/compact", "/responses/compact", "/v1/responses"} {
		t.Run(path, func(t *testing.T) {
			calls, reject := 0, false
			g, key, _ := parityGateway(t, provider.ProviderCodex, func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
				calls++
				if seat.AccountID != "a" {
					t.Fatalf("sent sealed history to %s", seat.AccountID)
				}
				if calls == 1 {
					if path == "/v1/responses" {
						w.Header().Set("Content-Type", "text/event-stream")
						fmt.Fprint(w, `event: response.output_item.done
data: {"output_index":3,"item":`+seal+`}

data: {"type":"response.completed","response":{"id":"cmp","output":[]}}

`)
					} else {
						w.Header().Set("Content-Type", "application/json")
						fmt.Fprint(w, `{"id":"cmp","object":"response.compaction","output":[`+seal+`]}`)
					}
					return 200, false
				}
				if ctx.Value(checkpointKey{}) != true || !strings.Contains(string(body), "owned") || strings.Contains(string(body), "old input") {
					t.Fatalf("bad checkpoint replay %s", body)
				}
				if reject {
					return 502, true
				}
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"id":"next","status":"completed","output":[]}`)
				return 200, false
			})
			g.OverloadPatience = -1
			first := `{"model":"gpt-5","input":"old input"}`
			if path == "/v1/responses" {
				first = `{"model":"gpt-5","input":[{"type":"compaction_trigger"}],"store":false,"stream":true}`
			}
			if r := parityPost(g, key, path, first); r.Code != 200 {
				t.Fatal(r.Code, r.Body.String())
			}
			a := scheduler.Seat{AccountID: "a", Provider: provider.ProviderCodex, Status: hive.StatusReady}
			b := a
			b.AccountID = "b"
			g.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) { return []scheduler.Seat{b, a}, nil }
			g.PurgeAccount("a") // drops ordinary session affinity
			if path != "/v1/responses" {
				r := parityPost(g, key, "/v1/responses", `{"model":"gpt-5","previous_response_id":"cmp","input":"next"}`)
				if r.Code != 200 {
					t.Fatal(r.Code, r.Body.String())
				}
			}
			for _, strategy := range []scheduler.Strategy{scheduler.StrategySmart, scheduler.StrategyDrain, scheduler.StrategyFastest} {
				g.Strategy = strategy
				g.PurgeAccount("a")
				if r := parityPost(g, key, path, use); r.Code != 200 {
					t.Fatal(r.Code, r.Body.String())
				}
			}
			reject = true
			before := calls
			if r := parityPost(g, key, "/v1/responses", use); r.Code != 502 || calls != before+1 {
				t.Fatal(r.Code, r.Body.String(), calls)
			}
			a.Quota5hUsedPct = 100
			if r := parityPost(g, key, "/v1/responses", use); r.Code != 429 || calls != before+1 {
				t.Fatal(r.Code, r.Body.String(), calls)
			}
			a.Quota5hUsedPct = 0
			a.GroupID = "other"
			if r := parityPost(g, key, "/v1/responses", use); r.Code != 400 || !strings.Contains(r.Body.String(), "compaction_account_unavailable") || calls != before+1 {
				t.Fatal(r.Code, r.Body.String(), calls)
			}
			a.GroupID = ""
			a.Status = hive.StatusPaused
			if r := parityPost(g, key, "/v1/responses", use); r.Code != 400 || calls != before+1 {
				t.Fatal(r.Code, r.Body.String(), calls)
			}
		})
	}
}

func TestCheckpointMatchesOnlyInputItems(t *testing.T) {
	single, _ := checkpointInput([]byte(`{"input":{"type":"compaction","encrypted_content":"one"}}`))
	array, trigger := checkpointInput([]byte(`{"input":[{"type":"compaction","encrypted_content":"one"},{"type":"compaction_trigger"}]}`))
	if len(single) != 1 || len(array) != 1 || single[0] != array[0] || !trigger {
		t.Fatal(single, array, trigger)
	}

	for _, input := range []string{
		`{"input":[{"type":"message","content":[{"type":"compaction","encrypted_content":"seal"}]}]}`,
		`{"input":[{"type":"reasoning","encrypted_content":"seal"},{"type":"compaction","encrypted_content":"magpie1:text"}]}`,
		`{"input":"compaction_trigger"}`,
	} {
		if d, trigger := checkpointInput([]byte(input)); len(d) != 0 || trigger {
			t.Fatalf("false match %s", input)
		}
	}
}

func TestOnlyAuxiliaryCallMayLeaveOutKnownCompaction(t *testing.T) {
	const input = `{"model":"gpt-5","input":[{"type":"compaction","encrypted_content":"known"},{"type":"function_call_output","call_id":"c","output":"app.o"}],"instructions":"review the change"}`
	calls := 0
	g, key, _ := parityGateway(t, provider.ProviderCodex, func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
		calls++
		if calls == 1 {
			fmt.Fprint(w, `{"object":"response.compaction","output":[{"type":"compaction","encrypted_content":"known"}]}`)
		} else {
			if ctx.Value(checkpointKey{}) != nil || strings.Contains(string(body), "known") || !strings.Contains(string(body), "app.o") || !strings.Contains(string(body), "review the change") {
				t.Errorf("wrong auxiliary request %s", body)
			}
			fmt.Fprint(w, `{"id":"r","status":"completed","output":[]}`)
		}
		return 200, false
	})
	if r := parityPost(g, key, "/v1/responses/compact", `{"model":"gpt-5","input":"old"}`); r.Code != 200 {
		t.Fatal(r.Code, r.Body.String())
	}
	g.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
		return []scheduler.Seat{{AccountID: "b", Provider: provider.ProviderCodex, Status: hive.StatusReady}}, nil
	}
	if r := parityPost(g, key, "/v1/responses", strings.Replace(input, "gpt-5", "codex-auto-review", 1)); r.Code != 200 {
		t.Fatal(r.Code, r.Body.String())
	}
	for _, kind := range []string{"thread_title", "guardian", "collab_spawn", "review", ""} {
		r := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(input))
		r.Header.Set("X-API-Key", key)
		r.Header.Set("X-OpenAI-Subagent", kind)
		w := httptest.NewRecorder()
		g.handleTurn(w, r)
		if (kind == "review" || kind == "") && w.Code != 400 || kind != "" && kind != "review" && w.Code != 200 {
			t.Fatal(kind, w.Code, w.Body.String())
		}
	}
	if calls != 5 {
		t.Fatal(calls)
	}
}
