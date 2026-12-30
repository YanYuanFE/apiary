package codexbridge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestCodexRoutingAffinityCaptureMergeScopeAndExpiry(t *testing.T) {
	var a codexRoutingAffinity
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	httpsURL, _ := url.Parse("https://chatgpt.com/backend-api/codex/responses")
	wssURL, _ := url.Parse("wss://chatgpt.com/backend-api/codex/responses")
	otherPathURL, _ := url.Parse("https://chatgpt.com/backend-api/codex/models")
	otherHostURL, _ := url.Parse("https://api.openai.com/v1/responses")

	respHdr := http.Header{}
	respHdr.Add("Set-Cookie", "__oailb=pin-a; Path=/; Max-Age=60; HttpOnly; Secure")
	respHdr.Add("Set-Cookie", "__cflb=cf-1; Path=/; Expires="+now.Add(120*time.Second).UTC().Format(http.TimeFormat))
	respHdr.Add("Set-Cookie", "unrelated=ignore; Path=/")
	a.capture(httpsURL, respHdr, now)

	// Shared across https and wss for the exact same origin + path, preserving unrelated cookies
	// and replacing stale routing cookies.
	wsHdr := http.Header{"Cookie": {"session=keep; __oailb=old; __cflb=old"}}
	a.mergeHeader(wssURL, wsHdr, now.Add(30*time.Second))
	if got := wsHdr.Get("Cookie"); got != "session=keep; __oailb=pin-a; __cflb=cf-1" {
		t.Fatalf("merged WS cookie = %q", got)
	}

	// Never leaks to a different path or different host.
	for _, foreign := range []*url.URL{otherPathURL, otherHostURL} {
		h := http.Header{}
		a.mergeHeader(foreign, h, now.Add(30*time.Second))
		if got := h.Get("Cookie"); got != "" {
			t.Fatalf("routing cookie leaked to %s: %q", foreign, got)
		}
	}

	// __oailb expires after 60s while __cflb remains valid until 120s.
	hLater := http.Header{}
	a.mergeHeader(httpsURL, hLater, now.Add(90*time.Second))
	if got := hLater.Get("Cookie"); got != "__cflb=cf-1" {
		t.Fatalf("after 90s cookie = %q, want __cflb=cf-1", got)
	}

	// Oversized (>8KiB) and duplicate routing cookie headers are ignored.
	badHdr := http.Header{}
	badHdr.Add("Set-Cookie", "__oailb="+strings.Repeat("x", maxRoutingCookieHeaderBytes+1))
	badHdr.Add("Set-Cookie", "__cflb=dup1")
	badHdr.Add("Set-Cookie", "__cflb=dup2")
	a.capture(httpsURL, badHdr, now.Add(95*time.Second))
	hAfterBad := http.Header{}
	a.mergeHeader(httpsURL, hAfterBad, now.Add(95*time.Second))
	if got := hAfterBad.Get("Cookie"); got != "__cflb=cf-1" {
		t.Fatalf("invalid Set-Cookie overwrote valid pin: %q", got)
	}

	// Negative Max-Age clears the pin.
	clearHdr := http.Header{}
	clearHdr.Add("Set-Cookie", "__cflb=deleted; Max-Age=-1")
	a.capture(httpsURL, clearHdr, now.Add(100*time.Second))
	hCleared := http.Header{}
	a.mergeHeader(httpsURL, hCleared, now.Add(100*time.Second))
	if got := hCleared.Get("Cookie"); got != "" {
		t.Fatalf("expected cleared cookie, got %q", got)
	}
}

func TestWorkerHandlerSharesRoutingAffinityBetweenWSAndHTTP(t *testing.T) {
	const reply = `{"type":"response.completed","response":{"id":"resp_aff","output":[{"type":"message","role":"assistant","content":"ok"}]}}`
	var attempt int
	var gotHTTPCookie string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempt++
		if websocket.IsWebSocketUpgrade(r) {
			if attempt == 1 {
				hdr := http.Header{}
				hdr.Add("Set-Cookie", "__oailb=ws-pin-42; Path=/; Max-Age=300")
				up := websocket.Upgrader{}
				c, err := up.Upgrade(w, r, hdr)
				if err != nil {
					t.Errorf("upgrade ws: %v", err)
					return
				}
				defer c.Close()
				_, _, _ = c.ReadMessage()
				_ = c.WriteMessage(websocket.TextMessage, []byte(reply))
				return
			}
			// Force fallback to HTTP on second turn.
			w.WriteHeader(http.StatusUpgradeRequired)
			return
		}
		gotHTTPCookie = r.Header.Get("Cookie")
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: "+reply+"\n\n")
	}))
	defer srv.Close()

	h := socketWorker(t, srv)
	h.basePrompts["gpt-5.4"] = "base"

	// Turn 1 (WS) captures __oailb from handshake response.
	req1 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","stream":true,"prompt_cache_key":"conv-1","input":"turn 1"}`))
	rec1 := httptest.NewRecorder()
	h.handleResponses(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn 1 status=%d body=%s", rec1.Code, rec1.Body.String())
	}

	// Turn 2 (new session -> fresh WS rejected -> HTTP fallback) sends captured __oailb.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","stream":true,"prompt_cache_key":"conv-2","input":"turn 2"}`))
	rec2 := httptest.NewRecorder()
	h.handleResponses(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn 2 status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	if !strings.Contains(gotHTTPCookie, "__oailb=ws-pin-42") {
		t.Fatalf("HTTP fallback did not carry WS routing pin cookie: %q", gotHTTPCookie)
	}
}

func TestWorkerHandlerIgnoresRoutingCookiesFromFailedResponses(t *testing.T) {
	const reply = `{"type":"response.completed","response":{"id":"resp_ok","output":[{"type":"message","role":"assistant","content":"ok"}]}}`
	var httpAttempt int
	var gotCookieOnOK string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if websocket.IsWebSocketUpgrade(r) {
			// Failed WS upgrade tries to plant a bad routing pin.
			w.Header().Add("Set-Cookie", "__oailb=bad-ws-426; Path=/; Max-Age=300")
			w.WriteHeader(http.StatusUpgradeRequired)
			return
		}
		httpAttempt++
		if httpAttempt == 1 {
			// Failed HTTP 502 tries to plant a bad routing pin.
			w.Header().Add("Set-Cookie", "__oailb=bad-http-502; Path=/; Max-Age=300")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`{"error":{"type":"api_error","message":"bad gateway"}}`))
			return
		}
		gotCookieOnOK = r.Header.Get("Cookie")
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: "+reply+"\n\n")
	}))
	defer srv.Close()

	h := socketWorker(t, srv)
	h.basePrompts["gpt-5.4"] = "base"

	// Turn 1: WS 426 + HTTP 502 both fail and must NOT plant __oailb.
	req1 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","stream":true,"prompt_cache_key":"conv-fail","input":"turn 1"}`))
	rec1 := httptest.NewRecorder()
	h.handleResponses(rec1, req1)
	if rec1.Code != http.StatusBadGateway {
		t.Fatalf("turn 1 status=%d, want 502", rec1.Code)
	}

	// Turn 2: succeeds and must NOT receive any bad-ws-426 or bad-http-502 cookie.
	req2 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","stream":true,"prompt_cache_key":"conv-ok","input":"turn 2"}`))
	rec2 := httptest.NewRecorder()
	h.handleResponses(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn 2 status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	if strings.Contains(gotCookieOnOK, "bad-ws-426") || strings.Contains(gotCookieOnOK, "bad-http-502") {
		t.Fatalf("failed responses leaked routing pin cookie into next turn: %q", gotCookieOnOK)
	}
}

func TestCloudflareCookiesSyncBidirectionallyAcrossHTTPModelsUsageAndWS(t *testing.T) {
	const reply = `{"type":"response.completed","response":{"id":"resp_cf","output":[{"type":"message","role":"assistant","content":"ok"}]}}`
	var wsCookie, usageCookie, respHTTPCookie string
	var wsAttempt int

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/backend-api/codex/models":
			w.Header().Add("Set-Cookie", "__cf_bm=cf-from-models; Path=/; Max-Age=1800")
			w.Header().Add("Set-Cookie", "_cfuvid=uvid-1; Path=/; Max-Age=1800")
			w.Header().Add("Set-Cookie", "__oailb=models-only-pin; Path=/; Max-Age=300")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"models":[{"slug":"gpt-5.4","supported_reasoning_levels":[{"effort":"medium"}]}]}`))
		case "/backend-api/codex/responses":
			if websocket.IsWebSocketUpgrade(r) {
				wsAttempt++
				if wsAttempt == 1 {
					wsCookie = r.Header.Get("Cookie")
					hdr := http.Header{}
					hdr.Add("Set-Cookie", "__cf_bm=cf-from-ws; Path=/; Max-Age=1800")
					hdr.Add("Set-Cookie", "__oailb=resp-ws-pin; Path=/; Max-Age=300")
					up := websocket.Upgrader{}
					c, err := up.Upgrade(w, r, hdr)
					if err != nil {
						t.Errorf("upgrade ws: %v", err)
						return
					}
					defer c.Close()
					_, _, _ = c.ReadMessage()
					_ = c.WriteMessage(websocket.TextMessage, []byte(reply))
					return
				}
				w.WriteHeader(http.StatusUpgradeRequired)
				return
			}
			respHTTPCookie = r.Header.Get("Cookie")
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: "+reply+"\n\n")
		case "/backend-api/wham/usage":
			usageCookie = r.Header.Get("Cookie")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"plan_type":"plus","rate_limit":{"allowed":true}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	_ = SaveCredentials(dir, &Credentials{AccessToken: "tok", AccountID: "acct-cf"})
	h := NewWorkerHandler(Config{
		AccountID:    "hv-cf-sync",
		VolumeDir:    dir,
		CodexBaseURL: srv.URL + "/backend-api/codex",
		HTTPClient:   srv.Client(),
	})
	defer h.Close()

	// 1. HTTP /models populates origin-scoped __cf_bm + _cfuvid and path-scoped __oailb.
	recModels := httptest.NewRecorder()
	h.handleModels(recModels, httptest.NewRequest(http.MethodGet, "/_internal/models?refresh=1", nil))
	if recModels.Code != http.StatusOK {
		t.Fatalf("models status=%d body=%s", recModels.Code, recModels.Body.String())
	}

	// 2. WS /responses handshake must receive __cf_bm + _cfuvid (HTTP -> WS), NOT models' __oailb,
	//    and updates __cf_bm + captures responses' __oailb.
	recWS := httptest.NewRecorder()
	h.handleResponses(recWS, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","stream":true,"prompt_cache_key":"c1","input":"hi"}`)))
	if recWS.Code != http.StatusOK {
		t.Fatalf("ws status=%d body=%s", recWS.Code, recWS.Body.String())
	}
	if !strings.Contains(wsCookie, "__cf_bm=cf-from-models") || !strings.Contains(wsCookie, "_cfuvid=uvid-1") {
		t.Fatalf("WS handshake missing HTTP Cloudflare cookies: %q", wsCookie)
	}
	if strings.Contains(wsCookie, "models-only-pin") {
		t.Fatalf("path-scoped __oailb leaked from /models to /responses WS: %q", wsCookie)
	}

	// 3. HTTP /wham/usage receives WS-refreshed __cf_bm + _cfuvid (WS -> HTTP), NOT responses' __oailb.
	recUsage := httptest.NewRecorder()
	h.handleUsage(recUsage, httptest.NewRequest(http.MethodGet, "/_internal/usage", nil))
	if recUsage.Code != http.StatusOK {
		t.Fatalf("usage status=%d body=%s", recUsage.Code, recUsage.Body.String())
	}
	if !strings.Contains(usageCookie, "__cf_bm=cf-from-ws") || !strings.Contains(usageCookie, "_cfuvid=uvid-1") {
		t.Fatalf("HTTP /wham/usage missing WS-refreshed Cloudflare cookies: %q", usageCookie)
	}
	if strings.Contains(usageCookie, "resp-ws-pin") {
		t.Fatalf("path-scoped __oailb leaked from /responses to /wham/usage: %q", usageCookie)
	}

	// 4. HTTP /responses fallback receives BOTH WS-refreshed __cf_bm + _cfuvid AND responses' __oailb.
	recHTTP := httptest.NewRecorder()
	h.handleResponses(recHTTP, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","stream":true,"prompt_cache_key":"c2","input":"hi2"}`)))
	if recHTTP.Code != http.StatusOK {
		t.Fatalf("http fallback status=%d body=%s", recHTTP.Code, recHTTP.Body.String())
	}
	if !strings.Contains(respHTTPCookie, "__cf_bm=cf-from-ws") || !strings.Contains(respHTTPCookie, "__oailb=resp-ws-pin") {
		t.Fatalf("HTTP /responses fallback missing synced cookies: %q", respHTTPCookie)
	}
}
