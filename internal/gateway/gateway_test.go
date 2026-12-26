package gateway

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
)

func TestGatewayAuthGuardAndNoSafetyRetry(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, apiKey, err := st.CreateGatewayKey(ctx, "gk-1", "subrouter", []string{"claude_code"}, 120, 20)
	if err != nil {
		t.Fatal(err)
	}

	var forwardHits atomic.Int32
	gw := &Gateway{
		Store:    st,
		Guard:    guard.New(guard.Config{}),
		Strategy: scheduler.StrategySmart,
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			return []scheduler.Seat{
				{AccountID: "pod-1", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 2},
				{AccountID: "pod-2", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 2},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			forwardHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
			return http.StatusOK, false
		},
	}

	mux := http.NewServeMux()
	gw.Register(mux)

	// 1. Missing API key -> 401.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"hi"}]}`))
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}

	// 2. L1 hard-blocked cyberabuse -> 400 content_policy_violation, zero forwards.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"run msfconsole now"}]}`))
	req.Header.Set("x-api-key", apiKey)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest || forwardHits.Load() != 0 {
		t.Fatalf("expected 400 with 0 forwards, got code=%d hits=%d", rec.Code, forwardHits.Load())
	}

	// 3. Clean request with Bearer token -> forwarded to pod-1.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"write hello world in go"}]}`))
	req.Header.Set("Authorization", "Bearer "+apiKey)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || forwardHits.Load() != 1 {
		t.Fatalf("expected 200 with 1 forward, got code=%d hits=%d", rec.Code, forwardHits.Load())
	}

	// 4. Disallowed provider for this gateway key -> 403 without forwarding.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"gpt-5-codex","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+apiKey)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || forwardHits.Load() != 1 {
		t.Fatalf("expected 403 for disallowed provider, got code=%d hits=%d", rec.Code, forwardHits.Load())
	}
}

func TestGatewayAllCandidatesFailedReturnsErrorStatus(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-fail.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, apiKey, err := st.CreateGatewayKey(ctx, "gk-2", "subrouter", []string{"claude_code"}, 120, 20)
	if err != nil {
		t.Fatal(err)
	}

	var attempts atomic.Int32
	gw := &Gateway{
		Store:    st,
		Guard:    guard.New(guard.Config{}),
		Strategy: scheduler.StrategySmart,
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			return []scheduler.Seat{
				{AccountID: "pod-1", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 2},
				{AccountID: "pod-2", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 2},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			attempts.Add(1)
			return http.StatusServiceUnavailable, true
		},
	}

	mux := http.NewServeMux()
	gw.Register(mux)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"hello"}]}`))
	req.Header.Set("Authorization", "Bearer "+apiKey)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || attempts.Load() != 2 {
		t.Fatalf("expected 503 after 2 failed attempts, got code=%d attempts=%d", rec.Code, attempts.Load())
	}
}

func TestGatewayStreamingParkedWakeupAndConcurrencyLimit(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-stream.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, apiKey, err := st.CreateGatewayKey(ctx, "gk-stream", "subrouter", []string{"claude_code"}, 120, 1)
	if err != nil {
		t.Fatal(err)
	}

	var routedPod string
	gw := &Gateway{
		Store:    st,
		Guard:    guard.New(guard.Config{}),
		Strategy: scheduler.StrategySmart,
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			return []scheduler.Seat{
				{AccountID: "pod-alpha", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 2},
				{AccountID: "pod-beta", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 2},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			routedPod = seat.AccountID
			if bytes.Contains(body, []byte(`"tool_result"`)) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"ok":true,"resumed_on":"` + seat.AccountID + `"}`))
				return http.StatusOK, false
			}
			// Simulate streaming SSE response emitting `: apiary-parked` metadata comment mid-stream!
			if cb := getParkedCallback(ctx); cb != nil {
				cb("toolu_stream_99", "sess_stream_99")
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(": apiary-parked call_id=toolu_stream_99 session_id=sess_stream_99\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"))
			return http.StatusOK, false
		},
	}

	mux := http.NewServeMux()
	gw.Register(mux)

	// 1. Streaming turn parks `toolu_stream_99` onto whichever pod handled turn 1.
	rec1 := httptest.NewRecorder()
	req1 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude-sonnet-4-5","stream":true,"messages":[{"role":"user","content":"call tool"}]}`))
	req1.Header.Set("Authorization", "Bearer "+apiKey)
	mux.ServeHTTP(rec1, req1)
	firstPod := routedPod
	if rec1.Code != http.StatusOK || firstPod == "" {
		t.Fatalf("expected streaming turn 1 to succeed, got code=%d pod=%q", rec1.Code, firstPod)
	}

	// 2. Subsequent tool_result wakeup MUST pin directly back to `firstPod` even if scheduler order changes!
	gw.SeatsFunc = func(ctx context.Context) ([]scheduler.Seat, error) {
		return []scheduler.Seat{
			{AccountID: "pod-beta", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 2},
			{AccountID: "pod-alpha", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, MaxActive: 2},
		}, nil
	}
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_stream_99","content":"42"}]}]}`))
	req2.Header.Set("Authorization", "Bearer "+apiKey)
	mux.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || routedPod != firstPod {
		t.Fatalf("expected wakeup to route back to %q, got code=%d pod=%q", firstPod, rec2.Code, routedPod)
	}
}

func TestTrafficMeterRolling60sWindowAndSSEUsageComment(t *testing.T) {
	tm := NewTrafficMeter()
	base := time.Unix(1_700_000_000, 0)
	tm.RecordRequest(base)
	tm.RecordTokens(base, 1200, 300, 5000, 20000)
	tm.RecordRequest(base.Add(30 * time.Second))
	tm.RecordTokens(base.Add(30*time.Second), 800, 200, 0, 10000)

	snap := tm.Snapshot(base.Add(45 * time.Second))
	if snap.RPM != 2 || snap.TPMUncached != 2500 || snap.TPMTotal != 37500 {
		t.Fatalf("unexpected 45s snapshot: %+v", snap)
	}

	// After 65s, the t=0 bucket expires while t=30s remains active.
	snap2 := tm.Snapshot(base.Add(65 * time.Second))
	if snap2.RPM != 1 || snap2.TPMUncached != 1000 || snap2.TPMTotal != 11000 {
		t.Fatalf("unexpected 65s rolling snapshot: %+v", snap2)
	}

	var gotIn, gotOut, gotCC, gotCR int64
	inspectSSEMetadataComments(": apiary-usage in=150 out=50 cc=400 cr=1200\n\ndata: [DONE]\n\n", nil, func(i, o, cc, cr int64) {
		gotIn, gotOut, gotCC, gotCR = i, o, cc, cr
	})
	if gotIn != 150 || gotOut != 50 || gotCC != 400 || gotCR != 1200 {
		t.Fatalf("unexpected SSE usage parse: in=%d out=%d cc=%d cr=%d", gotIn, gotOut, gotCC, gotCR)
	}
}

func TestGatewayBoundedWaitQueueAndCrossAccountWakeup(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, apiKey, err := st.CreateGatewayKey(ctx, "gk-queue", "subrouter", []string{"claude_code"}, 600, 20)
	if err != nil {
		t.Fatal(err)
	}

	tracker := NewPodLoadTracker()
	releasePod1 := make(chan struct{})
	releasePod2 := make(chan struct{})
	pod1Entered := make(chan struct{}, 1)
	pod2Entered := make(chan struct{}, 1)

	gw := &Gateway{
		Store:       st,
		Guard:       guard.New(guard.Config{}),
		Strategy:    scheduler.StrategySmart,
		LoadTracker: tracker,
		QueueLimit:  1,
		QueueWait:   3 * time.Second,
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			a1, _ := tracker.Counts("pod-1")
			a2, _ := tracker.Counts("pod-2")
			return []scheduler.Seat{
				{AccountID: "pod-1", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, ActiveConcurrency: a1, MaxActive: 1},
				{AccountID: "pod-2", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, ActiveConcurrency: a2, MaxActive: 1},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			if bytes.Contains(body, []byte("hold-1")) {
				pod1Entered <- struct{}{}
				<-releasePod1
			} else if bytes.Contains(body, []byte("hold-2")) {
				pod2Entered <- struct{}{}
				<-releasePod2
			}
			w.Header().Set("X-Served-By", seat.AccountID)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
			return http.StatusOK, false
		},
	}

	mux := http.NewServeMux()
	gw.Register(mux)

	sendAsync := func(prompt string) <-chan *httptest.ResponseRecorder {
		ch := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages",
				bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"`+prompt+`"}]}`))
			req.Header.Set("Authorization", "Bearer "+apiKey)
			mux.ServeHTTP(rec, req)
			ch <- rec
		}()
		return ch
	}

	// Occupy both pod-1 and pod-2 (MaxActive=1 each).
	done1 := sendAsync("hold-1")
	<-pod1Entered
	done2 := sendAsync("hold-2")
	<-pod2Entered

	// 3rd request enters the bounded wait queue (QueueLimit=1).
	done3 := sendAsync("queued-waiter")
	deadline := time.Now().Add(time.Second)
	for tracker.QueuedCount() != 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if tracker.QueuedCount() != 1 {
		t.Fatalf("expected 1 queued waiter, got %d", tracker.QueuedCount())
	}

	// 4th request exceeds QueueLimit=1 -> immediate 429 queue_full with Retry-After header.
	rec4 := <-sendAsync("overflow-waiter")
	if rec4.Code != http.StatusTooManyRequests || rec4.Header().Get("Retry-After") != "2" {
		t.Fatalf("expected 429 with Retry-After=2 on queue overflow, got code=%d hdr=%q", rec4.Code, rec4.Header().Get("Retry-After"))
	}

	// Free pod-2 while pod-1 is still busy -> queued request 3 wakes up immediately via Freed() and steals pod-2!
	close(releasePod2)
	rec2 := <-done2
	rec3 := <-done3
	if rec2.Code != http.StatusOK || rec3.Code != http.StatusOK || rec3.Header().Get("X-Served-By") != "pod-2" {
		t.Fatalf("expected queued waiter to steal freed pod-2 with 200 OK, got code=%d servedBy=%q", rec3.Code, rec3.Header().Get("X-Served-By"))
	}

	close(releasePod1)
	<-done1
}

func TestGatewayThunderingHerdNeverExceedsMaxActive(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-herd.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, apiKey, err := st.CreateGatewayKey(ctx, "gk-herd", "subrouter", []string{"claude_code"}, 1000, 50)
	if err != nil {
		t.Fatal(err)
	}

	tracker := NewPodLoadTracker()
	var liveInPod atomic.Int32
	var maxObserved atomic.Int32

	gw := &Gateway{
		Store:       st,
		Guard:       guard.New(guard.Config{}),
		Strategy:    scheduler.StrategySmart,
		LoadTracker: tracker,
		QueueLimit:  32,
		QueueWait:   5 * time.Second,
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			act, _ := tracker.Counts("pod-single")
			return []scheduler.Seat{
				{AccountID: "pod-single", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, ActiveConcurrency: act, MaxActive: 1},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			cur := liveInPod.Add(1)
			for {
				prev := maxObserved.Load()
				if cur <= prev || maxObserved.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
			liveInPod.Add(-1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
			return http.StatusOK, false
		},
	}

	mux := http.NewServeMux()
	gw.Register(mux)

	const workers = 12
	var wg sync.WaitGroup
	var okCount atomic.Int32
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/v1/messages",
				bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"burst"}]}`))
			req.Header.Set("Authorization", "Bearer "+apiKey)
			mux.ServeHTTP(rec, req)
			if rec.Code == http.StatusOK {
				okCount.Add(1)
			}
		}()
	}
	wg.Wait()

	if okCount.Load() != workers {
		t.Fatalf("expected all %d burst requests to succeed via bounded queue, got %d", workers, okCount.Load())
	}
	if peak := maxObserved.Load(); peak > 1 {
		t.Fatalf("thundering herd violated MaxActive=1: peak concurrent forwards = %d", peak)
	}
}

func TestGatewayStickyToolWakeupWaitsForOriginalPodAndStripsUntrustedHeaders(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-sticky-wait.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, apiKey, err := st.CreateGatewayKey(ctx, "gk-sticky", "subrouter", []string{"claude_code"}, 600, 20)
	if err != nil {
		t.Fatal(err)
	}

	tracker := NewPodLoadTracker()
	holdPod1 := make(chan struct{})
	pod1Occupied := make(chan struct{}, 1)

	var lastSessionHeader atomic.Value
	var lastRoutedPod atomic.Value

	gw := &Gateway{
		Store:       st,
		Guard:       guard.New(guard.Config{}),
		Strategy:    scheduler.StrategySmart,
		LoadTracker: tracker,
		QueueLimit:  16,
		QueueWait:   3 * time.Second,
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			a1, _ := tracker.Counts("pod-1")
			a2, _ := tracker.Counts("pod-2")
			return []scheduler.Seat{
				{AccountID: "pod-1", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, ActiveConcurrency: a1, MaxActive: 1},
				{AccountID: "pod-2", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, ActiveConcurrency: a2, MaxActive: 1},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			if bytes.Contains(body, []byte("occupy-pod-1")) {
				pod1Occupied <- struct{}{}
				<-holdPod1
				w.WriteHeader(http.StatusOK)
				return http.StatusOK, false
			}
			lastRoutedPod.Store(seat.AccountID)
			lastSessionHeader.Store(getInternalSessionID(ctx))
			w.Header().Set("X-Apiary-Session-Id", "internal_should_be_stripped")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
			return http.StatusOK, false
		},
	}

	mux := http.NewServeMux()
	gw.Register(mux)

	// 1. Untrusted client X-Apiary-Session-Id header MUST be stripped on ingress and response X-Apiary-* stripped on egress.
	recSpoof := httptest.NewRecorder()
	reqSpoof := httptest.NewRequest(http.MethodPost, "/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"normal"}]}`))
	reqSpoof.Header.Set("Authorization", "Bearer "+apiKey)
	reqSpoof.Header.Set("X-Apiary-Session-Id", "evil_hijack_session")
	mux.ServeHTTP(recSpoof, reqSpoof)
	if gotSid, _ := lastSessionHeader.Load().(string); gotSid != "" {
		t.Fatalf("untrusted X-Apiary-Session-Id leaked into worker: %q", gotSid)
	}
	if recSpoof.Header().Get("X-Apiary-Session-Id") != "" {
		t.Fatalf("internal X-Apiary-Session-Id leaked to external response")
	}

	// 2. Register parked call on pod-1, then occupy pod-1 while pod-2 stays completely idle!
	gw.RegisterParkedCall("gk-sticky", "toolu_pin_1", "pod-1", "sess_pin_1", 5*time.Minute)
	doneOccupy := make(chan struct{})
	go func() {
		defer close(doneOccupy)
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/messages",
			bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"occupy-pod-1"}]}`))
		req.Header.Set("Authorization", "Bearer "+apiKey)
		mux.ServeHTTP(rec, req)
	}()
	<-pod1Occupied

	// Release pod-1 after 80ms; live tool wakeup MUST wait for pod-1 instead of jumping to idle pod-2!
	go func() {
		time.Sleep(80 * time.Millisecond)
		close(holdPod1)
	}()

	recWake := httptest.NewRecorder()
	reqWake := httptest.NewRequest(http.MethodPost, "/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_pin_1","content":"ok"}]}]}`))
	reqWake.Header.Set("Authorization", "Bearer "+apiKey)
	mux.ServeHTTP(recWake, reqWake)
	<-doneOccupy

	if recWake.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on sticky wakeup, got %d", recWake.Code)
	}
	if pod, _ := lastRoutedPod.Load().(string); pod != "pod-1" {
		t.Fatalf("expected live tool wakeup to wait for pod-1 instead of jumping to idle pod-2, got %q", pod)
	}
	if sid, _ := lastSessionHeader.Load().(string); sid != "sess_pin_1" {
		t.Fatalf("expected internal session header sess_pin_1 on pod-1 wakeup, got %q", sid)
	}

	// 3. Verify parked call is NOT prematurely deleted if wakeup attempt fails before Forward (e.g. QueueLimit=0 disabled queue while busy).
	gw.QueueLimit = -1
	gw.RegisterParkedCall("gk-sticky", "toolu_keep_on_busy", "pod-1", "sess_keep_1", 5*time.Minute)
	holdPod1Again := make(chan struct{})
	holdPod1 = holdPod1Again
	doneOccupy2 := make(chan struct{})
	go func() {
		defer close(doneOccupy2)
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/messages",
			bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"occupy-pod-1"}]}`))
		req.Header.Set("Authorization", "Bearer "+apiKey)
		mux.ServeHTTP(rec, req)
	}()
	<-pod1Occupied

	// Make pod-2 offline too so wakeup gets 429 before Forward; parked call must remain intact for retry!
	origSeats := gw.SeatsFunc
	gw.SeatsFunc = func(ctx context.Context) ([]scheduler.Seat, error) {
		a1, _ := tracker.Counts("pod-1")
		return []scheduler.Seat{
			{AccountID: "pod-1", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, ActiveConcurrency: a1, MaxActive: 1},
		}, nil
	}
	recBusy := httptest.NewRecorder()
	reqBusy := httptest.NewRequest(http.MethodPost, "/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_keep_on_busy","content":"retryable"}]}]}`))
	reqBusy.Header.Set("Authorization", "Bearer "+apiKey)
	mux.ServeHTTP(recBusy, reqBusy)
	if recBusy.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 while pod-1 busy with queue disabled, got %d", recBusy.Code)
	}

	// Now release pod-1 and retry the exact same tool_result -> must STILL wake up live sess_keep_1!
	close(holdPod1Again)
	<-doneOccupy2
	gw.SeatsFunc = origSeats

	recRetry := httptest.NewRecorder()
	reqRetry := httptest.NewRequest(http.MethodPost, "/v1/messages",
		bytes.NewBufferString(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_keep_on_busy","content":"retryable"}]}]}`))
	reqRetry.Header.Set("Authorization", "Bearer "+apiKey)
	mux.ServeHTTP(recRetry, reqRetry)
	if recRetry.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on retry wakeup, got %d", recRetry.Code)
	}
	if sid, _ := lastSessionHeader.Load().(string); sid != "sess_keep_1" {
		t.Fatalf("expected preserved live session sess_keep_1 on retry, got %q", sid)
	}
}

func TestGatewayDynamicModelsAndPurgeAccount(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-models.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, apiKey, err := st.CreateGatewayKey(ctx, "gk-models", "ModelsKey", []string{"claude_code"}, 60, 10)
	if err != nil {
		t.Fatal(err)
	}

	tracker := NewPodLoadTracker()
	gw := &Gateway{
		Store:       st,
		LoadTracker: tracker,
		ModelsFunc: func(ctx context.Context) ([]provider.ModelOption, error) {
			return []provider.ModelOption{
				{ID: "claude-sonnet-5-5", Name: "Claude Sonnet 5.5"},
				{ID: "claude-mythos-5-1", Name: "Claude Mythos 5.1", Gated: true},
				{ID: "gpt-5.3-codex", Name: "GPT-5.3 Codex"}, // filtered out by AllowedProviders=["claude_code"]
			}, nil
		},
	}
	mux := http.NewServeMux()
	gw.Register(mux)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/models = %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"claude-sonnet-5-5"`) || !strings.Contains(body, `"claude-mythos-5-1"`) {
		t.Fatalf("expected claude models in /v1/models response, got %s", body)
	}
	if strings.Contains(body, `"gpt-5.3-codex"`) {
		t.Fatalf("expected unauthorized codex model to be filtered out, got %s", body)
	}

	gw.RegisterParkedCall("gk-models", "toolu_del_1", "pod-del", "sess_del", time.Minute)
	if _, prk := tracker.Counts("pod-del"); prk != 1 {
		t.Fatalf("expected 1 parked route before purge, got %d", prk)
	}
	gw.PurgeAccount("pod-del")
	if act, prk := tracker.Counts("pod-del"); act != 0 || prk != 0 {
		t.Fatalf("expected 0 counts after PurgeAccount, got act=%d prk=%d", act, prk)
	}
	if sPod, sSess, live := gw.peekToolCallRoutes("gk-models", "claude-sonnet-5-5", []string{"toolu_del_1"}); sPod != "" || sSess != "" || live {
		t.Fatalf("expected parked & affinity routes purged, got (%q, %q, %v)", sPod, sSess, live)
	}

	// Empty ModelsFunc slice must return "data": [] rather than falling back to all builtin models.
	gw.ModelsFunc = func(ctx context.Context) ([]provider.ModelOption, error) {
		return []provider.ModelOption{}, nil
	}
	recEmpty := httptest.NewRecorder()
	reqEmpty := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	reqEmpty.Header.Set("Authorization", "Bearer "+apiKey)
	mux.ServeHTTP(recEmpty, reqEmpty)
	if strings.Contains(recEmpty.Body.String(), `"claude-opus-4-5"`) {
		t.Fatalf("expected empty model list when zero seats are servable, got %s", recEmpty.Body.String())
	}

	// Generation-isolated fence & purge: late release() from force-deleted generation must NOT decrement recreated account!
	oldRel, ok := tracker.TryAcquire("pod-reuse", 1, false)
	if !ok {
		t.Fatal("expected initial acquire on pod-reuse")
	}
	if _, act, _, fenced := tracker.TryFenceAccount("pod-reuse", false); fenced || act != 1 {
		t.Fatalf("expected non-force TryFenceAccount to reject active=1, got fenced=%v act=%d", fenced, act)
	}
	unfence, _, _, fencedForce := tracker.TryFenceAccount("pod-reuse", true)
	if !fencedForce {
		t.Fatal("expected force TryFenceAccount to succeed")
	}
	defer unfence()
	if _, ok := tracker.TryAcquire("pod-reuse", 1, false); ok {
		t.Fatal("fenced pod-reuse must reject new TryAcquire")
	}
	gw.PurgeAccount("pod-reuse")
	// Recreate pod-reuse and acquire its single slot:
	newRel, ok := tracker.TryAcquire("pod-reuse", 1, false)
	if !ok {
		t.Fatal("recreated pod-reuse must allow fresh TryAcquire")
	}
	defer newRel()
	// Late unwind from old deleted generation runs now:
	oldRel()
	if act, _ := tracker.Counts("pod-reuse"); act != 1 {
		t.Fatalf("old generation release() corrupted recreated pod-reuse active count: got %d, want 1", act)
	}

	// Model-switch on tool_result wakeup must downgrade isLiveWakeup to false so Haiku pod isn't forced to run Opus!
	gw.RegisterParkedCallWithModel("gk-models", "toolu_haiku_1", "pod-haiku", "sess_h1", "claude-haiku-4-5", 5*time.Minute)
	if _, sessSame, liveSame := gw.peekToolCallRoutes("gk-models", "claude-haiku-4-5-latest", []string{"toolu_haiku_1"}); !liveSame || sessSame != "sess_h1" {
		t.Fatalf("same model family/base should wake live session, got live=%v sess=%q", liveSame, sessSame)
	}
	if _, sessDiff, liveDiff := gw.peekToolCallRoutes("gk-models", "claude-opus-5-5", []string{"toolu_haiku_1"}); liveDiff || sessDiff != "" {
		t.Fatalf("switching model to claude-opus-5-5 on tool_result must downgrade live wakeup to cold replay, got live=%v sess=%q", liveDiff, sessDiff)
	}
}

func TestGatewayBoundGroupIsolationAndSessionAffinity(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-groups.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, keyGroupA, err := st.CreateGatewayKeyWithGroup(ctx, "gk-group-a", "supply-a", []string{"claude_code"}, 120, 20, "shared:sup_a")
	if err != nil {
		t.Fatal(err)
	}
	_, keyGroupB, err := st.CreateGatewayKeyWithGroup(ctx, "gk-group-b", "supply-b", []string{"claude_code"}, 120, 20, "shared:sup_b")
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var chosen []string
	var podA1Busy atomic.Bool
	gw := &Gateway{
		Store:      st,
		Guard:      guard.New(guard.Config{}),
		Strategy:   scheduler.StrategyLeastUsed,
		QueueLimit: -1,
		ModelsForGroupFunc: func(ctx context.Context, groupID string) ([]provider.ModelOption, error) {
			if groupID == "shared:sup_a" {
				return []provider.ModelOption{{ID: "claude-sonnet-4-6", Name: "Sonnet", Family: "sonnet"}}, nil
			}
			return []provider.ModelOption{{ID: "claude-haiku-4-5", Name: "Haiku", Family: "haiku"}}, nil
		},
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			a1Active := 0
			if podA1Busy.Load() {
				a1Active = 1
			}
			return []scheduler.Seat{
				{AccountID: "pod-a1", Provider: provider.ProviderClaudeCode, GroupID: "shared:sup_a", Status: hive.StatusReady, ActiveConcurrency: a1Active, MaxActive: 1, Quota7dUsedPct: 10},
				{AccountID: "pod-a2", Provider: provider.ProviderClaudeCode, GroupID: "shared:sup_a", Status: hive.StatusReady, MaxActive: 2, Quota7dUsedPct: 40},
				{AccountID: "pod-b1", Provider: provider.ProviderClaudeCode, GroupID: "shared:sup_b", Status: hive.StatusReady, MaxActive: 2, Quota7dUsedPct: 1},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			mu.Lock()
			chosen = append(chosen, seat.AccountID)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
			return http.StatusOK, false
		},
	}

	mux := http.NewServeMux()
	gw.Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	// 1. Group-scoped /v1/models only exposes models served by that group.
	mReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/v1/models", nil)
	mReq.Header.Set("Authorization", "Bearer "+keyGroupA)
	mResp, err := http.DefaultClient.Do(mReq)
	if err != nil {
		t.Fatal(err)
	}
	var mOut bytes.Buffer
	_, _ = mOut.ReadFrom(mResp.Body)
	_ = mResp.Body.Close()
	if !strings.Contains(mOut.String(), "claude-sonnet-4-6") || strings.Contains(mOut.String(), "claude-haiku-4-5") {
		t.Fatalf("unexpected group-scoped /v1/models: %s", mOut.String())
	}

	// 2. Group A key NEVER routes to pod-b1 even though pod-b1 has the lowest quota usage (1%).
	turn1 := `{"model":"claude-sonnet-4-6","metadata":{"user_id":"{\"device_id\":\"d1\",\"session_id\":\"sess-xyz\"}"},"messages":[{"role":"user","content":"turn 1"}]}`
	req1, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages", strings.NewReader(turn1))
	req1.Header.Set("Authorization", "Bearer "+keyGroupA)
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for group A turn 1, got %d", resp1.StatusCode)
	}

	// Now make pod-a2 look slightly lower-used by flipping quota via StrategyLeastUsed? pod-a1 already has 10% < 40%.
	// Verify sticky session affinity keeps routing to pod-a1 on turn 2, and smoothly fails over to pod-a2 when pod-a1 is busy!
	podA1Busy.Store(true)
	turn2 := `{"model":"claude-sonnet-4-6","metadata":{"user_id":"{\"device_id\":\"d1\",\"session_id\":\"sess-xyz\"}"},"messages":[{"role":"user","content":"turn 2"}]}`
	req2, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages", strings.NewReader(turn2))
	req2.Header.Set("Authorization", "Bearer "+keyGroupA)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on failover within group A, got %d", resp2.StatusCode)
	}

	// Even when pod-a1 frees up again (10% < 40%), turn 3 with same session_id now sticks to pod-a2!
	podA1Busy.Store(false)
	req3, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages", strings.NewReader(turn2))
	req3.Header.Set("Authorization", "Bearer "+keyGroupA)
	resp3, err := http.DefaultClient.Do(req3)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp3.Body.Close()

	// Cross-group tool wakeup forgery check: even if pod-b1 had a parked call, keyGroupA can NEVER wake pod-b1!
	gw.RegisterParkedCallWithModel("gk-group-a", "toolu_cross", "pod-b1", "sess_b1", "claude-sonnet-4-6", 5*time.Minute)
	wakeBody := `{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"ask"},{"role":"assistant","content":[{"type":"tool_use","id":"toolu_cross","name":"calc","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_cross","content":"ok"}]}]}`
	reqWake, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages", strings.NewReader(wakeBody))
	reqWake.Header.Set("Authorization", "Bearer "+keyGroupA)
	respWake, err := http.DefaultClient.Do(reqWake)
	if err != nil {
		t.Fatal(err)
	}
	_ = respWake.Body.Close()

	// Group B key routes strictly to pod-b1.
	reqB, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages", strings.NewReader(`{"model":"claude-sonnet-4-6","messages":[{"role":"user","content":"hi b"}]}`))
	reqB.Header.Set("Authorization", "Bearer "+keyGroupB)
	respB, err := http.DefaultClient.Do(reqB)
	if err != nil {
		t.Fatal(err)
	}
	_ = respB.Body.Close()

	mu.Lock()
	got := append([]string(nil), chosen...)
	mu.Unlock()
	want := []string{"pod-a1", "pod-a2", "pod-a2", "pod-a1", "pod-b1"}
	if len(got) != len(want) {
		t.Fatalf("chosen sequence len = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("chosen[%d] = %q, want %q (all=%v)", i, got[i], want[i], got)
		}
	}
}

func TestGatewayBareModelProviderResolution(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-bare.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, agyGroupKey, err := st.CreateGatewayKeyWithGroup(ctx, "gk-agy-group", "subrouter-agy", nil, 120, 20, "shared:agy_only")
	if err != nil {
		t.Fatal(err)
	}
	_, mixedKey, err := st.CreateGatewayKey(ctx, "gk-mixed", "subrouter-mixed", nil, 120, 20)
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var routed []string
	gw := &Gateway{
		Store:      st,
		Guard:      guard.New(guard.Config{}),
		Strategy:   scheduler.StrategySmart,
		QueueLimit: -1,
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			return []scheduler.Seat{
				{
					AccountID:     "agy-group-pod",
					Provider:      provider.ProviderAgy,
					GroupID:       "shared:agy_only",
					Status:        hive.StatusReady,
					MaxActive:     2,
					AllowedModels: []string{"gemini-4-neon", "claude-sonnet-5-5", "claude-opus-5-5"},
				},
				{
					AccountID:     "claude-pool-pod",
					Provider:      provider.ProviderClaudeCode,
					Status:        hive.StatusReady,
					MaxActive:     2,
					AllowedModels: []string{"claude-sonnet-5-5"},
				},
				{
					AccountID:     "agy-pool-pod",
					Provider:      provider.ProviderAgy,
					Status:        hive.StatusReady,
					MaxActive:     2,
					AllowedModels: []string{"claude-sonnet-5-5"},
				},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			mu.Lock()
			routed = append(routed, seat.AccountID+":"+string(seat.Provider))
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
			return http.StatusOK, false
		},
	}

	mux := http.NewServeMux()
	gw.Register(mux)

	// 1. Bare claude-sonnet-5-5 on an agy-only bound group resolves to the agy seat.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+agyGroupKey)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for bare claude-sonnet-5-5 in agy group, got %d: %s", rec.Code, rec.Body.String())
	}

	// 2. Explicit claude_code/claude-sonnet-5-5 on the same agy-only group must NOT fall back to agy.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude_code/claude-sonnet-5-5","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+agyGroupKey)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 for explicit claude_code/ prefix in agy-only group, got %d: %s", rec.Code, rec.Body.String())
	}

	// 3. Bare claude-sonnet-5-5 in a mixed pool keeps the heuristic preference (claude_code over agy).
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude-sonnet-5-5","messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+mixedKey)
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for bare claude-sonnet-5-5 in mixed pool, got %d: %s", rec.Code, rec.Body.String())
	}

	mu.Lock()
	got := append([]string(nil), routed...)
	mu.Unlock()
	want := []string{"agy-group-pod:agy", "claude-pool-pod:claude_code"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("routed = %v, want %v", got, want)
	}
}

func TestGatewaySpeculativeCooldownProbe(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "gw-probe.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	_, apiKey, err := st.CreateGatewayKeyWithGroup(ctx, "gk-probe", "subrouter-probe", nil, 120, 20, "shared:probe")
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	var mu sync.Mutex
	var probed []string
	var statusCodes []int

	gw := &Gateway{
		Store:                 st,
		Guard:                 guard.New(guard.Config{}),
		Strategy:              scheduler.StrategySmart,
		QueueLimit:            -1,
		CooldownProbeInterval: 150 * time.Millisecond,
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			return []scheduler.Seat{
				{
					AccountID:       "pod-late",
					Provider:        provider.ProviderAgy,
					GroupID:         "shared:probe",
					Status:          hive.StatusReady,
					MaxActive:       2,
					AllowedModels:   []string{"claude-opus-5-5"},
					FamilyCooldowns: map[string]time.Time{"Claude & GPT": now.Add(5 * time.Minute)},
				},
				{
					AccountID:       "pod-soon",
					Provider:        provider.ProviderAgy,
					GroupID:         "shared:probe",
					Status:          hive.StatusReady,
					MaxActive:       2,
					AllowedModels:   []string{"claude-opus-5-5"},
					FamilyCooldowns: map[string]time.Time{"Claude & GPT": now.Add(1 * time.Minute)},
				},
				{
					AccountID:       "pod-quota-exhausted",
					Provider:        provider.ProviderAgy,
					GroupID:         "shared:probe",
					Status:          hive.StatusReady,
					MaxActive:       2,
					AllowedModels:   []string{"claude-opus-5-5"},
					Quota5hUsedPct:  100,
					Reset5hAt:       now.Add(2 * time.Hour),
					FamilyCooldowns: map[string]time.Time{"Claude & GPT": now.Add(10 * time.Second)},
				},
			}, nil
		},
		Forward: func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
			mu.Lock()
			probed = append(probed, seat.AccountID)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
			return http.StatusOK, false
		},
		OnUpstreamStatus: func(ctx context.Context, accountID, model string, statusCode int) {
			mu.Lock()
			statusCodes = append(statusCodes, statusCode)
			mu.Unlock()
		},
	}

	mux := http.NewServeMux()
	gw.Register(mux)

	send := func() int {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/v1/messages", bytes.NewBufferString(`{"model":"claude-opus-5-5","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Authorization", "Bearer "+apiKey)
		mux.ServeHTTP(rec, req)
		return rec.Code
	}

	// 1st probe picks pod-soon (soonest expiring speculative cooldown; skips quota-exhausted pod).
	if code := send(); code != http.StatusOK {
		t.Fatalf("1st probe: expected 200, got %d", code)
	}
	// 2nd immediate probe picks pod-late (not yet probed in this interval).
	if code := send(); code != http.StatusOK {
		t.Fatalf("2nd probe: expected 200, got %d", code)
	}
	// 3rd immediate request within interval is rejected with 429 (rate-limited probing).
	if code := send(); code != http.StatusTooManyRequests {
		t.Fatalf("3rd request within probe interval: expected 429, got %d", code)
	}
	// After CooldownProbeInterval elapses, pod-soon is probed again.
	time.Sleep(180 * time.Millisecond)
	if code := send(); code != http.StatusOK {
		t.Fatalf("post-interval probe: expected 200, got %d", code)
	}

	mu.Lock()
	gotProbed := append([]string(nil), probed...)
	gotCodes := append([]int(nil), statusCodes...)
	mu.Unlock()
	wantProbed := []string{"pod-soon", "pod-late", "pod-soon"}
	if len(gotProbed) != len(wantProbed) || gotProbed[0] != wantProbed[0] || gotProbed[1] != wantProbed[1] || gotProbed[2] != wantProbed[2] {
		t.Fatalf("probed sequence = %v, want %v", gotProbed, wantProbed)
	}
	if len(gotCodes) != 3 || gotCodes[0] != 200 {
		t.Fatalf("expected OnUpstreamStatus to receive 200 callbacks, got %v", gotCodes)
	}
}

func TestExtractCodexParentThreadHint(t *testing.T) {
	req1, _ := http.NewRequest(http.MethodPost, "/v1/responses", nil)
	req1.Header.Set("X-Codex-Parent-Thread-Id", "thread-parent-1")
	if got := extractCodexParentThreadHint(req1, nil); got != "thread-parent-1" {
		t.Fatalf("header parent_thread_id = %q, want thread-parent-1", got)
	}

	req2, _ := http.NewRequest(http.MethodPost, "/v1/responses", nil)
	req2.Header.Set("X-Codex-Turn-Metadata", `{"thread_source":"collab_spawn","parent_thread_id":"thread-parent-2"}`)
	if got := extractCodexParentThreadHint(req2, nil); got != "thread-parent-2" {
		t.Fatalf("turn metadata header parent_thread_id = %q, want thread-parent-2", got)
	}

	req3, _ := http.NewRequest(http.MethodPost, "/v1/responses", nil)
	body := []byte(`{"model":"gpt-6-luna","client_metadata":{"x-codex-turn-metadata":"{\"parent_thread_id\":\"thread-parent-3\"}"}}`)
	if got := extractCodexParentThreadHint(req3, body); got != "thread-parent-3" {
		t.Fatalf("body client_metadata parent_thread_id = %q, want thread-parent-3", got)
	}
}
