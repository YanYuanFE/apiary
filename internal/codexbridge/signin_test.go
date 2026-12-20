package codexbridge

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCodexRejectedSignIn(t *testing.T) {
	for _, path := range []string{"usage", "models", "responses"} {
		for _, tc := range []struct {
			code          string
			refresh, mark bool
		}{
			{"unauthorized", false, false}, {"token_expired", true, true}, {"token_revoked", true, true}, {"refresh_token_invalidated", true, true}, {"cyber_policy", false, false},
		} {
			t.Run(path+"/"+tc.code, func(t *testing.T) {
				dir := t.TempDir()
				seedCodexAuth(t, dir)
				var reads, refresh atomic.Int32
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Header.Get("Upgrade") != "" {
						w.WriteHeader(404)
						return
					}
					if r.URL.Path == "/oauth/token" {
						refresh.Add(1)
						io.WriteString(w, `{"access_token":"fresh","refresh_token":"fresh-rt","expires_in":3600}`)
						return
					}
					if reads.Add(1) == 2 && r.Header.Get("Authorization") != "Bearer fresh" {
						t.Error("stale token on retry")
					}
					w.WriteHeader(401)
					io.WriteString(w, `{"error":{"code":"`+tc.code+`","message":"denied"}}`)
				}))
				defer s.Close()
				h := NewWorkerHandler(Config{VolumeDir: dir, HTTPClient: s.Client(), CodexBaseURL: s.URL + "/backend-api/codex", IssuerURL: s.URL})
				defer h.Close()
				w := httptest.NewRecorder()
				req := httptest.NewRequest("GET", "/_internal/"+path, nil)
				switch path {
				case "usage":
					h.handleUsage(w, req)
				case "models":
					h.handleModels(w, req)
				case "responses":
					h.sendPreparedResponses(w, req, &preparedResponses{}, []byte(`{"model":"gpt-5.4","input":[]}`))
				}
				mark := w.Header().Get(SignInHeader)
				wantReads := int32(1)
				if tc.refresh && path != "responses" {
					wantReads++
				}
				if (refresh.Load() == 1) != tc.refresh || reads.Load() != wantReads || (mark != "") != (tc.mark && path != "responses") || (w.Code != 401 && !(path == "responses" && tc.code == "cyber_policy" && w.Code == 400)) {
					t.Fatalf("reads=%d refresh=%d marked=%v status=%d %s", reads.Load(), refresh.Load(), mark != "", w.Code, w.Body)
				}
				if mark == "" {
					return
				}
				if !WithRejectedSignIn(dir, mark, func() error { return nil }) || strings.Contains(w.Body.String(), mark) {
					t.Fatal("rejection not bound to the current sign-in")
				}
				seedCodexAuth(t, dir)
				if WithRejectedSignIn(dir, mark, func() error { t.Error("expired new sign-in"); return nil }) {
					t.Fatal("accepted stale rejection")
				}
			})
		}
	}
}

func TestCodexPermanentRefreshFailure(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		gone   bool
	}{
		{401, "Unauthorized", false}, {401, `{"error":{"message":"proxy"}}`, false}, {401, `{"error":"invalid_client"}`, true},
		{400, `{"error":"invalid_grant"}`, true}, {400, `{"error":{"code":"refresh_token_invalidated"}}`, true},
		{400, `{"error":{"message":"invalid_grant"}}`, false}, {429, `{"error":"invalid_grant"}`, false}, {503, `{"code":"server_error"}`, false},
	} {
		if isPermanentCodexRefreshFailure(tc.status, tc.body) != tc.gone {
			t.Errorf("wrong verdict for %+v", tc)
		}
	}
}

func TestCodexRefreshDoesNotOverwriteNewLogin(t *testing.T) {
	for _, ok := range []bool{true, false} {
		dir := t.TempDir()
		seedCodexAuth(t, dir)
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := SaveCredentials(dir, &Credentials{AccessToken: "new-login", RefreshToken: "new-refresh"}); err != nil {
				t.Error(err)
			}
			if !ok {
				w.WriteHeader(400)
				io.WriteString(w, `{"error":"invalid_grant"}`)
				return
			}
			io.WriteString(w, `{"access_token":"stale","refresh_token":"stale","expires_in":3600}`)
		}))
		tm := NewTokenManager(Config{VolumeDir: dir, HTTPClient: s.Client(), IssuerURL: s.URL})
		token, _, err := tm.Token(t.Context(), true)
		s.Close()
		cur, e := LoadCredentials(dir)
		if err != nil || token != "new-login" || e != nil || cur.AccessToken != "new-login" {
			t.Fatal(ok, err, e)
		}
	}
}
func TestCodexConcurrentRefusalsRefreshOnce(t *testing.T) {
	dir := t.TempDir()
	seedCodexAuth(t, dir)
	var refresh atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		refresh.Add(1)
		io.WriteString(w, `{"access_token":"fresh","refresh_token":"fresh-rt","expires_in":3600}`)
	}))
	defer s.Close()
	tm := NewTokenManager(Config{VolumeDir: dir, HTTPClient: s.Client(), IssuerURL: s.URL})
	stale, err := tm.credentials(t.Context(), false, nil)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			c, err := tm.credentials(t.Context(), true, stale)
			if err != nil || c.AccessToken != "fresh" {
				t.Error("renewal", err)
			}
		})
	}
	wg.Wait()
	if refresh.Load() != 1 {
		t.Fatal(refresh.Load())
	}
	if _, err := tm.credentials(t.Context(), false, nil); err != nil {
		t.Fatal(err)
	}
}

func TestColdGenerationRenewsForNextTurnOnly(t *testing.T) {
	dir := t.TempDir()
	seedCodexAuth(t, dir)
	var renews, posts atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") != "" {
			w.WriteHeader(404)
			return
		}
		switch r.URL.Path {
		case "/oauth/token":
			renews.Add(1)
			io.WriteString(w, `{"access_token":"fresh","refresh_token":"new","expires_in":3600}`)
			return
		case "/responses":
			if posts.Add(1) == 2 && r.Header.Get("Authorization") == "Bearer fresh" {
				io.WriteString(w, `{"id":"ok","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}]}`)
				return
			}
		}
		w.WriteHeader(401)
		io.WriteString(w, `{"error":{"code":"token_expired"}}`)
	}))
	defer up.Close()
	h := NewWorkerHandler(Config{VolumeDir: dir, HTTPClient: up.Client(), CodexBaseURL: up.URL, IssuerURL: up.URL})
	defer h.Close()
	for i, status := range []int{401, 200} {
		w := httptest.NewRecorder()
		h.handleResponses(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","input":"hello"}`)))
		if w.Code != status || posts.Load() != int32(i+1) || renews.Load() != 1 || w.Header().Get(SignInHeader) != "" {
			t.Fatal(w.Code, w.Body, posts.Load(), renews.Load())
		}
	}
}

func TestColdGenerationOwnsScheduledRefresh(t *testing.T) {
	dir := t.TempDir()
	if err := SaveCredentials(dir, &Credentials{AccessToken: "old", RefreshToken: "old-rt", ExpiresAt: time.Now().Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/oauth/token" {
			t.Error("unexpected prefetch", r.URL.Path)
		}
		w.WriteHeader(400)
		io.WriteString(w, `{"error":"invalid_grant"}`)
	}))
	defer up.Close()
	h := NewWorkerHandler(Config{VolumeDir: dir, HTTPClient: up.Client(), CodexBaseURL: up.URL, IssuerURL: up.URL})
	defer h.Close()
	w := httptest.NewRecorder()
	h.handleResponses(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","input":"hello"}`)))
	if calls.Load() != 1 || w.Code != 401 || w.Header().Get(SignInHeader) == "" {
		t.Fatal(calls.Load(), w.Code, w.Body)
	}
}

func TestRejectedTokenIgnoresEchoedCredentials(t *testing.T) {
	for _, body := range []string{
		`{"error":{"message":"denied; request payload: {\"input\":\"token_expired\"}"}}`,
		`{"error":{"message":"denied"},"request_body":{"input":"token_revoked"}}`,
		`Unauthorised; REQUEST_BODY={"input":"token_expired"}`,
	} {
		if rejectedToken(401, []byte(body)) {
			t.Fatal(body)
		}
	}
	if !rejectedToken(401, []byte(`{"request_body":{"input":"x"},"error":{"code":"token_revoked"}}`)) {
		t.Fatal("lost vendor error")
	}
}

func TestModelListCarriesEfforts(t *testing.T) {
	dir := t.TempDir()
	seedCodexAuth(t, dir)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"models":[{"slug":"gpt-5","supported_reasoning_levels":[{"effort":"medium"},{"effort":"high"},{"effort":"high"}]}]}`)
	}))
	defer s.Close()
	h := NewWorkerHandler(Config{VolumeDir: dir, HTTPClient: s.Client(), CodexBaseURL: s.URL})
	defer h.Close()
	models, status, err := h.fetchModels(t.Context(), true, true)
	if err != nil || status != 200 || len(models) != 1 || strings.Join(models[0].Efforts, ",") != "medium,high" {
		t.Fatal(models, status, err)
	}
}
