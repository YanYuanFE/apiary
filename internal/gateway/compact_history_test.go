package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
)

func TestCompactResolvesGatewayHistory(t *testing.T) {
	for _, path := range []string{"/v1/responses/compact", "/responses/compact"} {
		t.Run(path, func(t *testing.T) {
			calls := 0
			gw, key, other := parityGateway(t, provider.ProviderCodex, func(_ context.Context, _ scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
				calls++
				w.Header().Set("Content-Type", "application/json")
				switch calls {
				case 1:
					fmt.Fprint(w, `{"id":"resp_first","status":"completed","output":[{"type":"message","role":"assistant","content":"first reply"}]}`)
				case 2:
					var q struct {
						Input []struct {
							Role    string
							Content json.RawMessage
						}
					}
					if r.URL.Path != path || strings.Contains(string(body), "previous_response_id") || json.Unmarshal(body, &q) != nil || len(q.Input) != 3 {
						t.Fatalf("compact request %s %s", r.URL.Path, body)
					}
					for i, want := range []string{"first question", "first reply", "next question"} {
						if !strings.Contains(string(q.Input[i].Content), want) {
							t.Fatalf("input[%d] missing %q in %s", i, want, body)
						}
					}
					fmt.Fprint(w, `{"id":"cmp_a","object":"response.compaction","output":[{"type":"compaction","encrypted_content":"sealed"}]}`)
				default:
					t.Fatalf("unexpected worker request %s", body)
				}
				return 200, false
			})
			first := parityPost(gw, key, "/v1/responses", `{"model":"gpt-6-luna","input":"first question"}`)
			if first.Code != 200 {
				t.Fatal(first.Code, first.Body.String())
			}
			const compact = `{"model":"gpt-6-luna","previous_response_id":"resp_first","input":"next question","store":false}`
			if r := parityPost(gw, other, path, compact); r.Code != 400 || !strings.Contains(r.Body.String(), "previous_response_not_found") || calls != 1 {
				t.Fatalf("wrong scope %d %s", r.Code, r.Body)
			}
			if r := parityPost(gw, key, path, compact); r.Code != 200 || calls != 2 || !strings.Contains(r.Body.String(), "sealed") {
				t.Fatalf("compact %d %s", r.Code, r.Body)
			}
			if r := parityPost(gw, key, "/v1/responses", `{"model":"gpt-6-luna","previous_response_id":"cmp_a","input":"follow up"}`); r.Code != 400 || calls != 2 {
				t.Fatalf("store:false compact saved %d %s", r.Code, r.Body)
			}
		})
	}
}
