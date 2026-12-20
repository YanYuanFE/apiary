package gateway

import (
	"context"
	"fmt"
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
)

func TestOverloadPerAccountDeadline(t *testing.T) {
	for _, bWait := range []string{"371", "5"} {
		var attempts []string

		g, key, _ := parityGateway(t, provider.ProviderCodex, func(ctx context.Context, s scheduler.Seat, r *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
			attempts = append(attempts, s.AccountID)
			if len(attempts) > 2 {
				fmt.Fprint(w, `{"id":"resp_ok","status":"completed"}`)
				return 200, false
			}
			if s.AccountID == "b" {
				*ctx.Value(retryHeadersKey{}).(*map[string]string) = map[string]string{"retry-after": bWait}
			}
			getErrorCallback(ctx)("server_is_overloaded", "overloaded", "")
			return 529, true
		})
		g.Strategy = scheduler.StrategyLeastUsed
		g.SeatsFunc = func(ctx context.Context) ([]scheduler.Seat, error) {
			mk := func(name string, pct float64) scheduler.Seat {
				return scheduler.Seat{AccountID: name, Provider: provider.ProviderCodex, Status: hive.StatusReady, MaxActive: 4, Quota5hUsedPct: pct}
			}
			return []scheduler.Seat{mk("a", 10), mk("b", 20)}, nil
		}
		g.OverloadRetryBase = 5 * time.Millisecond
		g.OverloadPatience = 50 * time.Millisecond
		rec := parityPost(g, key, "/v1/responses", `{"model":"gpt-6.2-sol","input":"x"}`)
		if rec.Code != 529 || strings.Join(attempts, ",") != "a,b" {
			t.Fatalf("wait=%s calls=%v status=%d", bWait, attempts, rec.Code)
		}
	}
}

func TestReasoningAliases(t *testing.T) {
	for _, typ := range []string{"response.reasoning.delta", "response.reasoning_summary.delta", "response.reasoning_text.delta"} {
		pre := "data: " + fmt.Sprintf(`{"type":%q,"delta":"reflection","output_index":0}`, typ) + "\n\n"
		wire := pre + `data: {"type":"response.output_text.delta","delta":"answer","output_index":1}

data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":"reflection"}]}]}}

`
		converted := convertedSSE(provider.ProtocolResponses, provider.ProtocolChat, wire, false)
		peek := peekSSEBeforeCommit(strings.NewReader(pre + `data: {"type":"response.failed","response":{"error":{"code":"server_error","status":503}}}` + "\n\n"))
		if peek.rest != nil {
			peek.rest.Close()
		}
		if strings.Count(converted, "reflection") != 1 || !peek.failed || peek.started {
			t.Fatalf("%s: %s, retry=%v", typ, converted, peek.failed)
		}
	}
}

func TestHeldResponsesInvalidPrompt(t *testing.T) {
	rec := httptest.NewRecorder()
	lead := &heldStream{ResponseWriter: rec, protocol: provider.ProtocolResponses}
	lead.keepAlive()
	lead.WriteHeader(400)
	fmt.Fprint(lead, `{"error":{"message":"This turn has too many images"}}`)
	lead.finish()
	if !strings.Contains(rec.Body.String(), `"code":"invalid_prompt"`) {
		t.Fatal(rec.Body.String())
	}
}

func TestGeminiErrorBeforeAndAfterContent(t *testing.T) {
	for _, withText := range []bool{false, true} {
		dst := httptest.NewRecorder()
		a := newGeminiResponseAdapter(t.Context(), dst, "gemini-4", true, true, false)
		a.Header().Set("Content-Type", "text/event-stream")
		a.WriteHeader(200)
		fmt.Fprint(a, "data: "+`{"choices":[{"delta":{"role":"assistant"}}]}`+"\n\n")
		if withText {
			fmt.Fprint(a, "data: "+`{"choices":[{"delta":{"content":"word"}}]}`+"\n\n")
		}
		fmt.Fprint(a, "data: "+`{"error":{"type":"rate_limit_error","code":"agy_quota_reached","status":429,"resets_in_seconds":91,"message":"quota reached"}}`+"\n\ndata: [DONE]\n\n")
		a.Finish()
		b := dst.Body.String()
		if !strings.Contains(b, `"status":"RESOURCE_EXHAUSTED"`) || strings.Contains(b, "STOP") {
			t.Fatal(b)
		}
		if withText {
			if dst.Code != 200 || !strings.Contains(b, `"retryDelay":"91s"`) {
				t.Fatal(dst.Code, b)
			}
		} else if dst.Code != 429 || dst.Header().Get("Retry-After") != "91" {
			t.Fatal(dst.Code, dst.Header(), b)
		}
	}
}

func TestHTTPWaitPrecedesEmbeddedSSEWait(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "decrev-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := claudebridge.WorkerSocketPath(dir, "a")
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	srv := http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "371")
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: "+`{"type":"response.failed","response":{"error":{"type":"server_error","code":"server_is_overloaded","status":529,"message":"overloaded","headers":{"retry-after-ms":"1000"}}}}`+"\n\n")
	})}
	go srv.Serve(ln)
	defer srv.Close()
	forward, purge := NewManagedUnixWorkerForwarder(dir)
	defer purge("a")
	var retry map[string]string
	ctx := context.WithValue(t.Context(), retryHeadersKey{}, &retry)
	rec := httptest.NewRecorder()
	code, again := forward(ctx, scheduler.Seat{Provider: provider.ProviderCodex, AccountID: "a"}, httptest.NewRequest("POST", "/v1/responses", nil), []byte(`{"model":"gpt-5.5","input":"test","stream":true}`), rec)
	if !again || code != 529 || provider.ParseRetryAfter(retry, time.Now()) != 371*time.Second {
		t.Fatal(code, retry, rec.Body.String())
	}
}

func TestOverloadWaitSurvivesNextTurn(t *testing.T) {
	count := 0
	var back time.Time
	g, key, _ := parityGateway(t, provider.ProviderCodex, func(ctx context.Context, s scheduler.Seat, r *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
		count++
		*ctx.Value(retryHeadersKey{}).(*map[string]string) = map[string]string{"retry-after": "371"}
		getErrorCallback(ctx)("server_is_overloaded", "overloaded", "")
		return 529, true
	})
	g.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
		return []scheduler.Seat{{Provider: provider.ProviderCodex, AccountID: "a", Status: hive.StatusReady, FamilyCooldowns: map[string]time.Time{"gpt": back}}}, nil
	}
	g.OnUpstreamStatusDetail = func(ctx context.Context, id, model string, status int, code string, wait time.Duration) {
		if status == 529 {
			t.Error("model overload leaked to pool cooldown")
		}
		back = time.Now().Add(wait)
	}
	for range 2 {
		r := parityPost(g, key, "/v1/responses", `{"model":"gpt-5","input":"hello"}`)
		if count != 1 || r.Code != 529 || r.Header().Get("Retry-After") != "371" {
			t.Fatal(count, r.Code, r.Header())
		}
	}
}

func TestCompactionRefusalPreservesWriterLimit(t *testing.T) {
	for _, capped := range []bool{true, false} {
		input := `{"model":"gpt-5","input":[{"type":"compaction","encrypted_content":"seal"}]}`
		g, key, _ := parityGateway(t, provider.ProviderCodex, func(ctx context.Context, s scheduler.Seat, r *http.Request, b []byte, w http.ResponseWriter) (int, bool) {
			if s.AccountID == "a" {
				*ctx.Value(retryHeadersKey{}).(*map[string]string) = map[string]string{"retry-after": "371"}
				getErrorCallback(ctx)("usage_limit_reached", "wait", "")
				return 429, true
			}
			getErrorCallback(ctx)("invalid_encrypted_content", "refused", "")
			return 400, true
		})
		g.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) {
			var used float64
			if capped {
				used = 100
			}
			return []scheduler.Seat{{Provider: provider.ProviderCodex, AccountID: "a", Status: hive.StatusReady, Quota5hUsedPct: used, Reset5hAt: time.Now().Add(time.Hour)}, {Provider: provider.ProviderCodex, AccountID: "b", Status: hive.StatusReady}}, nil
		}
		dig, _ := checkpointInput([]byte(input))
		if err := g.Store.RecordCheckpoint(t.Context(), dig[0], store.CheckpointWriter{AccountID: "a", Provider: provider.ProviderCodex, GroupKnown: true}); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			r := parityPost(g, key, "/v1/responses", input)
			got := provider.ParseRetryAfter(provider.ResponseErrorHeaders(r.Header()), time.Now())
			if r.Code != 429 || (!capped && got != 371*time.Second) || (capped && got < 59*time.Minute) {
				t.Fatal(capped, r.Code, r.Header(), r.Body)
			}
		}
	}
}

func TestHeldSSEInvalidPrompt(t *testing.T) {
	rec := httptest.NewRecorder()
	lead := &heldStream{ResponseWriter: rec, protocol: provider.ProtocolResponses}
	lead.keepAlive()
	pk := peekSSEBeforeCommit(strings.NewReader("data: " + `{"type":"response.failed","response":{"error":{"status":400,"message":"too many images"}}}` + "\n\n"))
	if pk.rest != nil {
		defer pk.rest.Close()
	}
	if !pk.failed {
		t.Fatal("failure not detected")
	}
	pk.failure.WriteHTTP(lead)
	lead.finish()
	if !strings.Contains(rec.Body.String(), `"code":"invalid_prompt"`) {
		t.Fatal(rec.Body)
	}
}

func TestGeminiAfterKeepAlive(t *testing.T) {
	for _, p := range []string{`{"type":"error","error":{"code":"agy_quota_reached","status":429,"resets_in_seconds":91,"message":"quota reached"}}`, `{"type":"error","error":{"code":"agy_quota_reached","status":429,"headers":{"retry-after":"91"},"message":"quota reached"}}`} {
		dst := httptest.NewRecorder()
		a := newGeminiResponseAdapter(t.Context(), dst, "gemini-4", true, true, false)
		a.keepAlive()
		a.Header().Set("Content-Type", "text/event-stream")
		a.WriteHeader(200)
		fmt.Fprint(a, "data: "+p+"\n\n")
		a.Finish()
		if dst.Code != 200 || !strings.Contains(dst.Body.String(), `"retryDelay":"91s"`) {
			t.Fatal(dst.Code, dst.Header(), dst.Body)
		}
	}
}

func TestIndependentReasoningEventAliases(t *testing.T) {
	for _, typ := range []string{"response.reasoning.delta", "response.reasoning_text.delta"} {
		rec := httptest.NewRecorder()
		w := publicResponsesWriter{telemetryResponseWriter: &telemetryResponseWriter{ResponseWriter: rec, protocol: provider.ProtocolResponses}, native: true}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		fmt.Fprintf(&w, "id: 7\r\nretry: 9\r\n: comment\r\nevent: response.reasoning.delta\r\ndata: {\"type\":%q,\"delta\":\"abc\"}\r\n\r\n", typ)
		if err := w.finish(); err != nil {
			t.Fatal(err)
		}
		s := rec.Body.String()
		if !strings.Contains(s, "id: 7\r\nretry: 9\r\n: comment\r\nevent: response.reasoning_text.delta\r\n") || !strings.Contains(s, `"type":"response.reasoning_text.delta"`) {
			t.Fatal(s)
		}
	}
}

func TestOverloadRestIsPerModel(t *testing.T) {
	g := new(Gateway)
	s := scheduler.Seat{AccountID: "a", Provider: provider.ProviderCodex, Status: hive.StatusReady}
	g.SeatsFunc = func(context.Context) ([]scheduler.Seat, error) { return []scheduler.Seat{s}, nil }
	now := time.Now()
	first := g.noteOverload(s, "gpt-5", now, 24*time.Hour)
	if first.Sub(now) != 10*time.Minute {
		t.Fatal(first.Sub(now))
	}
	others, err := g.seatsForModel(t.Context(), "gpt-5.5")
	if err != nil || !others[0].OverloadUntil.IsZero() {
		t.Fatal(others, err)
	}
	check := func(at time.Time, minWait, maxWait time.Duration) time.Time {
		t.Helper()
		until := g.noteOverload(s, "gpt-5", at, 0)
		if d := until.Sub(at); d < minWait || d > maxWait {
			t.Fatal(d)
		}
		return until
	}
	g.servedModel(s, "gpt-5")
	check(now, 24*time.Second, 36*time.Second)
	// Concurrent refusals cannot climb another rung.
	within := check(now, 24*time.Second, 36*time.Second)
	next := check(within, 48*time.Second, 72*time.Second)
	check(next.Add(30*time.Minute), 24*time.Second, 36*time.Second)
}

func TestOverloadClassificationAndCeiling(t *testing.T) {
	for _, tc := range []struct {
		status int
		msg    string
		want   bool
	}{
		{500, "The model is overloaded", true},
		{500, "Internal service error", false},
		{502, "The origin web server may be overloaded", false},
		{503, "The model is overloaded", true},
		{529, "", true},
		{401, "Authentication required", false},
	} {
		if isPatienceBusyStatus(tc.status, "", tc.msg) != tc.want {
			t.Error(tc)
		}
	}
	if got := overloadRest(time.Second, 6, 1.2, 0); got != 12*time.Minute {
		t.Fatal(got)
	}
	if got := overloadRest(time.Second, 6, 0.8, time.Hour); got != 10*time.Minute {
		t.Fatal(got)
	}
}

func TestGrokFreeUsageExhaustedAlertAndFailover(t *testing.T) {
	if !provider.IsFreeUsageExhausted("subscription:free-usage-exhausted") {
		t.Fatal("IsFreeUsageExhausted did not match exact code")
	}
	if got := provider.QuotaFailureStatus("subscription:free-usage-exhausted"); got != http.StatusTooManyRequests {
		t.Fatalf("QuotaFailureStatus=%d, want 429", got)
	}

	st, err := store.Open(t.Context(), filepath.Join(t.TempDir(), "grok-free.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_, apiKey, err := st.CreateGatewayKey(t.Context(), "gk-grok", "subrouter", []string{"grok"}, 120, 20)
	if err != nil {
		t.Fatal(err)
	}

	var statusAcc, statusErrCode string
	var statusCode int
	var alertAcc, alertCode, alertMsg string
	paused := map[string]bool{}

	gw := &Gateway{
		Store: st,
		SeatsFunc: func(context.Context) ([]scheduler.Seat, error) {
			seats := []scheduler.Seat{
				{AccountID: "grok-free", Provider: provider.ProviderGrok, Status: hive.StatusReady, MaxActive: 2},
				{AccountID: "grok-paid", Provider: provider.ProviderGrok, Status: hive.StatusReady, MaxActive: 2},
			}
			for i := range seats {
				if paused[seats[i].AccountID] {
					seats[i].Status = hive.StatusPaused
				}
			}
			return seats, nil
		},
		OnUpstreamStatusDetail: func(_ context.Context, accountID, _ string, code int, errCode string, _ time.Duration) {
			if code == http.StatusTooManyRequests && provider.IsFreeUsageExhausted(errCode) {
				statusAcc, statusCode, statusErrCode = accountID, code, errCode
				paused[accountID] = true
			}
		},
		OnAccountAlert: func(_ context.Context, accountID, code, msg string) {
			if code != "" {
				alertAcc, alertCode, alertMsg = accountID, code, msg
			}
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, _ []byte, w http.ResponseWriter) (int, bool) {
			if seat.AccountID == "grok-free" {
				if cb := getErrorCallback(ctx); cb != nil {
					cb("subscription:free-usage-exhausted", "You've used all the included free usage for model grok-4.7 for now.", "")
				}
				return http.StatusTooManyRequests, true
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"resp_ok","status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}]}`))
			return http.StatusOK, false
		},
	}

	mux := http.NewServeMux()
	gw.Register(mux)
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"grok-4.7","input":"hi"}`))
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected failover 200, got %d (%s)", rec.Code, rec.Body.String())
	}
	if statusAcc != "grok-free" || statusCode != http.StatusTooManyRequests || statusErrCode != "subscription:free-usage-exhausted" {
		t.Fatalf("unexpected OnUpstreamStatusDetail: acc=%q code=%d errCode=%q", statusAcc, statusCode, statusErrCode)
	}
	if alertAcc != "grok-free" || alertCode != "grok_free_usage_exhausted" || !strings.Contains(alertMsg, "free usage") {
		t.Fatalf("unexpected OnAccountAlert: acc=%q code=%q msg=%q", alertAcc, alertCode, alertMsg)
	}
}
