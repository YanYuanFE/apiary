package quality

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProfileValidation(t *testing.T) {
	if !(Profile{Model: "gpt-6.3-astra", Effort: "medium"}).Valid() {
		t.Fatal("expected valid profile")
	}
	for _, bad := range []Profile{
		{Model: "", Effort: "medium"},
		{Model: "claude-opus-4", Effort: "medium"},
		{Model: "gpt-6.3-astra", Effort: "turbo"},
	} {
		if bad.Valid() {
			t.Fatalf("expected invalid profile: %+v", bad)
		}
	}
}

func TestCodeTraceGroundTruth(t *testing.T) {
	x, y, acc := 7, 3, 0
	for i := 1; i <= 6; i++ {
		if (x+i)%3 == 0 {
			x += 4
			acc += x
		} else if i%2 == 0 {
			y = y*2 - 1
			acc += y
		} else {
			x--
			acc += x ^ y
		}
	}
	if x != 14 || y != 17 || acc != 60 {
		t.Fatalf("unexpected trace result: x=%d y=%d acc=%d", x, y, acc)
	}
}

func TestRunnerExecuteAllPassAndQuotaHook(t *testing.T) {
	var quotas int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		raw, _ := json.Marshal(body["input"])
		prompt := string(raw)
		reply := ""
		switch {
		case strings.Contains(prompt, "scheduling puzzle"):
			reply = "```json\n{\"order\":[\"C\",\"D\",\"A\",\"B\"],\"total_cost\":220}\n```"
		case strings.Contains(prompt, "Trace this pseudocode"):
			reply = `{"x":14,"y":17,"acc":60}`
		case strings.Contains(prompt, "A12") || strings.Contains(prompt, "k7"):
			reply = `{"joined":"A12-Z12-B9-K7-C4","sum":44}`
		default:
			t.Fatalf("unexpected prompt: %s", prompt)
		}
		w.Header().Set("X-Apiary-Quota", `{"usage_scope":"passive"}`)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "completed",
			"output": []map[string]any{
				{"type": "message", "content": []map[string]any{{"type": "output_text", "text": reply}}},
			},
			"usage": map[string]any{"input_tokens": 120, "output_tokens": 40},
		})
	}))
	defer srv.Close()

	cli := srv.Client()
	orig := cli.Transport
	cli.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		cp := req.Clone(req.Context())
		cp.URL.Scheme = "http"
		cp.URL.Host = strings.TrimPrefix(srv.URL, "http://")
		return orig.RoundTrip(cp)
	})

	var steps []int
	res := Runner{
		Client: cli,
		Progress: func(done, total int) {
			if total != 3 {
				t.Fatalf("total=%d want 3", total)
			}
			steps = append(steps, done)
		},
		OnQuota: func(ctx context.Context, raw string) error {
			quotas++
			return nil
		},
	}.Execute(context.Background(), Profile{Model: "gpt-6.3-astra", Effort: "medium"})

	if res.Error != "" || res.Score == nil || *res.Score != 100 || res.Passed != 3 || res.Total != 3 {
		t.Fatalf("unexpected result: %+v", res)
	}
	if res.InputTokens != 360 || res.OutputTokens != 120 || quotas != 3 {
		t.Fatalf("unexpected totals: in=%d out=%d quotas=%d", res.InputTokens, res.OutputTokens, quotas)
	}
	if len(steps) != 4 || steps[0] != 0 || steps[3] != 3 {
		t.Fatalf("unexpected progress steps: %v", steps)
	}
}

func TestRunnerExecuteStopsOnUpstreamError(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	cli := srv.Client()
	orig := cli.Transport
	cli.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		cp := req.Clone(req.Context())
		cp.URL.Scheme = "http"
		cp.URL.Host = strings.TrimPrefix(srv.URL, "http://")
		return orig.RoundTrip(cp)
	})

	res := Runner{Client: cli}.Execute(context.Background(), Profile{Model: "gpt-6.3-astra", Effort: "medium"})
	if res.Error != "http_429" || res.Score != nil || calls != 1 {
		t.Fatalf("expected immediate stop on 429, got res=%+v calls=%d", res, calls)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }
