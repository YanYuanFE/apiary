package quality

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProfileValidation(t *testing.T) {
	if !(Profile{Model: "gpt-6.3-astra", Effort: "low"}).Valid() {
		t.Fatal("expected valid profile")
	}
	for _, bad := range []Profile{
		{Model: "", Effort: "low"},
		{Model: "claude-opus-4", Effort: "low"},
		{Model: "gpt-6.3-astra", Effort: "turbo"},
	} {
		if bad.Valid() {
			t.Fatalf("expected invalid profile: %+v", bad)
		}
	}
}

func TestMakeTestWAV(t *testing.T) {
	wav := makeTestWAV()
	if len(wav) != 16044 {
		t.Fatalf("wav length = %d, want 16044", len(wav))
	}
	if string(wav[:4]) != "RIFF" || string(wav[8:12]) != "WAVE" {
		t.Fatalf("unexpected wav header: %q / %q", wav[:4], wav[8:12])
	}
	if b64 := testWAVBase64(); b64 == "" || !strings.HasPrefix(b64, "UklGR") {
		t.Fatalf("unexpected wav base64 prefix: %q", b64[:min(12, len(b64))])
	}
}

func newTestClient(srv *httptest.Server) *http.Client {
	cli := srv.Client()
	orig := cli.Transport
	cli.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		cp := req.Clone(req.Context())
		cp.URL.Scheme = "http"
		cp.URL.Host = strings.TrimPrefix(srv.URL, "http://")
		return orig.RoundTrip(cp)
	})
	return cli
}

func writeSSECompleted(w http.ResponseWriter, topPCreated, topPCompleted *float64, reply string, inTok, outTok int, quotaComment bool) {
	w.Header().Set("Content-Type", "text/event-stream")
	createdResp := map[string]any{"id": "r1", "temperature": 1.0, "service_tier": "default"}
	if topPCreated != nil {
		createdResp["top_p"] = *topPCreated
	}
	cb, _ := json.Marshal(map[string]any{"type": "response.created", "response": createdResp})
	fmt.Fprintf(w, "data: %s\n\n", cb)

	if reply != "" {
		db, _ := json.Marshal(map[string]any{"type": "response.output_text.delta", "delta": reply})
		fmt.Fprintf(w, "data: %s\n\n", db)
	}
	if quotaComment {
		fmt.Fprintf(w, ": apiary-quota {\"usage_scope\":\"passive\"}\n\n")
	}

	doneResp := map[string]any{
		"id":           "r1",
		"status":       "completed",
		"temperature":  1.0,
		"service_tier": "default",
		"usage":        map[string]any{"input_tokens": inTok, "output_tokens": outTok},
	}
	if topPCompleted != nil {
		doneResp["top_p"] = *topPCompleted
	}
	fb, _ := json.Marshal(map[string]any{"type": "response.completed", "response": doneResp})
	fmt.Fprintf(w, "data: %s\n\n", fb)
}

func ptrFloat(v float64) *float64 { return &v }

func TestRunnerExecuteAllPassAndQuotaHook(t *testing.T) {
	var quotas int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Apiary-Raw-Probe") != "1" {
			t.Fatalf("missing X-Apiary-Raw-Probe header")
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode body: %v", err)
		}
		if body["stream"] != true {
			t.Fatalf("expected stream=true, got %v", body["stream"])
		}
		raw, _ := json.Marshal(body["input"])
		payload := string(raw)
		if strings.Contains(payload, `"input_audio"`) {
			if !strings.Contains(payload, "data:audio/wav;base64,UklGR") {
				t.Fatalf("missing base64 wav audio_url in audio probe: %s", payload)
			}
			// Verify fallback to response.created.top_p when response.completed omits it.
			writeSSECompleted(w, ptrFloat(1.0), nil, "A short electronic beep.", 54, 13, true)
			return
		}
		if !strings.Contains(payload, `"hi"`) {
			t.Fatalf("unexpected text probe input: %s", payload)
		}
		w.Header().Set("X-Apiary-Quota", `{"usage_scope":"passive"}`)
		writeSSECompleted(w, ptrFloat(1.0), ptrFloat(1.0), "OK.", 15, 6, false)
	}))
	defer srv.Close()

	var steps []int
	res := Runner{
		Client: newTestClient(srv),
		Progress: func(done, total int) {
			if total != 2 {
				t.Fatalf("total=%d want 2", total)
			}
			steps = append(steps, done)
		},
		OnQuota: func(ctx context.Context, raw string) error {
			quotas++
			return nil
		},
	}.Execute(context.Background(), Profile{Model: "gpt-6.3-astra", Effort: "low"})

	if res.Error != "" || res.Verdict != VerdictOK || res.TopPStatus != VerdictOK || res.AudioStatus != VerdictOK {
		t.Fatalf("unexpected verdict: %+v", res)
	}
	if res.Score == nil || *res.Score != 100 || res.Passed != 2 || res.Total != 2 {
		t.Fatalf("unexpected score: %+v", res)
	}
	if res.TextTopP == nil || *res.TextTopP != 1.0 || res.AudioTopP == nil || *res.AudioTopP != 1.0 {
		t.Fatalf("unexpected top_p: text=%v audio=%v", res.TextTopP, res.AudioTopP)
	}
	if res.InputTokens != 69 || res.OutputTokens != 19 || quotas != 2 {
		t.Fatalf("unexpected totals: in=%d out=%d quotas=%d", res.InputTokens, res.OutputTokens, quotas)
	}
	if len(steps) != 3 || steps[0] != 0 || steps[1] != 1 || steps[2] != 2 {
		t.Fatalf("unexpected progress steps: %v", steps)
	}
}

func TestRunnerExecuteDegradedTopPStillRunsAudio(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		writeSSECompleted(w, ptrFloat(0.98), ptrFloat(0.98), "OK", 20, 5, false)
	}))
	defer srv.Close()

	res := Runner{Client: newTestClient(srv)}.Execute(context.Background(), Profile{Model: "gpt-6.3-astra", Effort: "low"})
	if calls != 2 {
		t.Fatalf("calls=%d, want 2 (audio probe should still run after degraded top_p)", calls)
	}
	if res.Verdict != VerdictDegraded || res.TopPStatus != VerdictDegraded || res.AudioStatus != VerdictOK {
		t.Fatalf("expected degraded top_p verdict, got %+v", res)
	}
	if res.Passed != 0 || !strings.Contains(res.Summary, "0.98") {
		t.Fatalf("unexpected degraded summary/passed: %+v", res)
	}
}

func TestRunnerExecuteAudioRejectedMarksDegraded(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply func(w http.ResponseWriter)
	}{
		{
			name: "http_400_fastapi_detail_object",
			reply: func(w http.ResponseWriter) {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"detail": map[string]any{"message": "input_audio is not supported for this model"},
				})
			},
		},
		{
			name: "sse_response_failed_unsupported_content_type",
			reply: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: {\"type\":\"response.created\",\"response\":{\"top_p\":1.0}}\n\n")
				fmt.Fprint(w, "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"unsupported_content_type\",\"message\":\"unsupported_content_type\"}}}\n\n")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				raw, _ := json.Marshal(body["input"])
				if strings.Contains(string(raw), `"input_audio"`) {
					tc.reply(w)
					return
				}
				writeSSECompleted(w, ptrFloat(1.0), ptrFloat(1.0), "OK.", 15, 4, false)
			}))
			defer srv.Close()

			res := Runner{Client: newTestClient(srv)}.Execute(context.Background(), Profile{Model: "gpt-6.3-astra", Effort: "low"})
			if res.Verdict != VerdictDegraded || res.TopPStatus != VerdictOK || res.AudioStatus != VerdictDegraded {
				t.Fatalf("expected audio degraded verdict, got %+v", res)
			}
			if res.Passed != 1 || res.Error != "" || len(res.Checks) != 2 {
				t.Fatalf("unexpected audio rejected result: %+v", res)
			}
		})
	}
}

func TestRunnerExecuteText400StopsAndDoesNotMisclassifyAsDegraded(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"detail": "The model gpt-6.3-astra is not supported on your plan.",
		})
	}))
	defer srv.Close()

	res := Runner{Client: newTestClient(srv)}.Execute(context.Background(), Profile{Model: "gpt-6.3-astra", Effort: "low"})
	if calls != 1 {
		t.Fatalf("calls=%d, want 1 (must stop on text 400)", calls)
	}
	if res.Verdict != VerdictError || res.Error != "http_400" || res.Score != nil {
		t.Fatalf("text 400 must report VerdictError/http_400, got %+v", res)
	}
}

func TestRunnerExecuteAudioIncompleteIsErrorNotDegraded(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		raw, _ := json.Marshal(body["input"])
		if strings.Contains(string(raw), `"input_audio"`) {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"type\":\"response.incomplete\",\"response\":{\"status\":\"incomplete\",\"top_p\":1.0,\"instructions\":\"Briefly describe what you hear in the audio\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"}}}\n\n")
			return
		}
		writeSSECompleted(w, ptrFloat(1.0), ptrFloat(1.0), "OK.", 15, 4, false)
	}))
	defer srv.Close()

	res := Runner{Client: newTestClient(srv)}.Execute(context.Background(), Profile{Model: "gpt-6.3-astra", Effort: "low"})
	if res.Verdict != VerdictError || res.AudioStatus != VerdictError {
		t.Fatalf("incomplete audio response must be error, not degraded: %+v", res)
	}
	if len(res.Checks) != 2 || res.Checks[1].Error != "status=incomplete (max_output_tokens)" {
		t.Fatalf("unexpected incomplete detail: %+v", res.Checks)
	}
}

func TestRunnerExecuteMissingTopPReportsSpecificError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeSSECompleted(w, nil, nil, "OK.", 15, 4, false)
	}))
	defer srv.Close()

	res := Runner{Client: newTestClient(srv)}.Execute(context.Background(), Profile{Model: "gpt-6.3-astra", Effort: "low"})
	if res.Verdict != VerdictError || res.Error != "missing_top_p" {
		t.Fatalf("expected VerdictError/missing_top_p, got %+v", res)
	}
}

func TestRunnerExecuteStopsOnUpstreamRateLimit(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()

	res := Runner{Client: newTestClient(srv)}.Execute(context.Background(), Profile{Model: "gpt-6.3-astra", Effort: "low"})
	if res.Verdict != VerdictError || res.Error != "http_429" || res.Score != nil || calls != 1 {
		t.Fatalf("expected immediate stop on 429, got res=%+v calls=%d", res, calls)
	}
}

func TestRunnerExecuteAudioRefusalReplyMarksDegraded(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		raw, _ := json.Marshal(body["input"])
		if strings.Contains(string(raw), `"input_audio"`) {
			writeSSECompleted(w, ptrFloat(1.0), ptrFloat(1.0), "I can't access or hear the audio file here.", 42, 12, false)
			return
		}
		writeSSECompleted(w, ptrFloat(1.0), ptrFloat(1.0), "OK.", 15, 4, false)
	}))
	defer srv.Close()

	res := Runner{Client: newTestClient(srv)}.Execute(context.Background(), Profile{Model: "gpt-6.3-astra", Effort: "low"})
	if res.Verdict != VerdictDegraded || res.AudioStatus != VerdictDegraded || res.TopPStatus != VerdictOK {
		t.Fatalf("audio refusal reply must mark AudioStatus & Verdict degraded: %+v", res)
	}
	if len(res.Checks) != 2 || res.Checks[1].Passed || res.Checks[1].Status != VerdictDegraded {
		t.Fatalf("unexpected audio check: %+v", res.Checks)
	}
}

func TestIsAudioRefusalReply(t *testing.T) {
	refusals := []string{
		"I can't access or hear the audio file here.",
		"I can\u2019t hear this audio.",
		"I cannot access this audio clip.",
		"I don\u2019t have access to the audio.",
		"I didn't receive any audio.",
		"I can't directly hear the audio.",
		"I cannot listen to or process the audio clip.",
		"I don't see any audio file attached.",
		"No audio file was provided.",
		"There is no audio in your message.",
		"The audio cannot be played or heard.",
		"我无法访问这段音频文件。",
		"我听不见这段音频。",
		"无法解析这个音频。",
		"没有收到任何音频文件。",
	}
	for _, s := range refusals {
		if !isAudioRefusalReply(s) {
			t.Errorf("expected refusal match for %q", s)
		}
	}
	normal := []string{
		"A short electronic beep.",
		"I hear a brief 440Hz tone.",
		"Silence.",
		"A short high-pitched sound.",
		"A clean tone with no audio distortion.",
	}
	for _, s := range normal {
		if isAudioRefusalReply(s) {
			t.Errorf("unexpected refusal match for normal description %q", s)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }
