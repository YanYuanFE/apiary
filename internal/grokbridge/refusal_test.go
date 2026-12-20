package grokbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

func TestRefusalOffersTokenToCLI(t *testing.T) {
	for _, c := range []struct {
		msg           string
		rotate, force bool
		want          int
		calls         int32
	}{
		{"Authentication required", true, false, 200, 2},
		{"Authentication required", false, false, 503, 1},
		{"invalid or expired credentials", false, true, 401, 1},
		{"invalid or expired credentials", true, true, 200, 2},
	} {
		home := t.TempDir()
		auth := func(k string) []byte {
			raw, _ := json.Marshal(map[string]Credential{"https://auth.x.ai::session": {Key: k, Email: "test@example.org", ExpiresAt: time.Now().Add(time.Hour)}})
			return raw
		}
		if err := os.WriteFile(filepath.Join(home, "auth.json"), auth("old"), 0600); err != nil {
			t.Fatal(err)
		}
		bin := filepath.Join(t.TempDir(), "grok")
		script := "#!/bin/sh\nif [ \"$1\" = models ]; then\necho \"$GROK_AUTH_EARLY_INVALIDATION_SECS\" > \"$GROK_HOME/ran\"\n"
		if c.rotate {
			script += "echo '" + string(auth("new")) + "' > \"$GROK_HOME/auth.json\"\n"
		}
		if err := os.WriteFile(bin, []byte(script+"fi\nexit 0\n"), 0700); err != nil {
			t.Fatal(err)
		}
		var n atomic.Int32
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n.Add(1)
			if r.Header.Get("Authorization") == "Bearer new" {
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: "+`{"type":"response.completed","response":{"id":"r","status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}]}}`+"\n\n")
				return
			}
			w.WriteHeader(401)
			fmt.Fprintf(w, `{"error":%q}`, c.msg)
		}))
		defer up.Close()
		h := NewWorkerHandler(Config{GrokBin: bin, VolumeDir: home, BaseURL: up.URL, HTTPClient: up.Client()})
		rec := httptest.NewRecorder()
		h.handleResponses(rec, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"grok-4.7","input":"hi","stream":true}`)))
		flag, err := os.ReadFile(filepath.Join(home, "ran"))
		if err != nil || (strings.TrimSpace(string(flag)) != "") != c.force {
			t.Fatal(c.msg, string(flag), err)
		}
		if n.Load() != c.calls || rec.Code != c.want {
			t.Fatal(c, n.Load(), rec.Code, rec.Body.String())
		}
	}
}

func TestLoginCancelDoesNotWaitForInheritedPipes(t *testing.T) {
	b := filepath.Join(t.TempDir(), "grok")
	if err := os.WriteFile(b, []byte("#!/bin/sh\nsleep 1 &\nwait\n"), 0700); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Millisecond)
	defer cancel()
	_, _, err := StartCLILogin(ctx, b, filepath.Join(t.TempDir(), "home"), "")
	if err != context.DeadlineExceeded || time.Since(start) > 750*time.Millisecond {
		t.Fatal(time.Since(start), err)
	}
}

func TestNoCLIAndRotatedKeyRefusalsKeepSignIn(t *testing.T) {
	for _, usage := range []bool{false, true} {
		for _, rotate := range []bool{false, true} {
			home := t.TempDir()
			creds := func(key string) []byte {
				b, err := json.Marshal(map[string]Credential{"https://auth.x.ai::session": {Key: key, Email: "test@example.org", ExpiresAt: time.Now().Add(time.Hour)}})
				if err != nil {
					t.Fatal(err)
				}
				return b
			}
			if err := os.WriteFile(filepath.Join(home, "auth.json"), creds("old"), 0600); err != nil {
				t.Fatal(err)
			}
			bin := ""
			if rotate {
				bin = filepath.Join(t.TempDir(), "grok")
				if err := os.WriteFile(bin, []byte("#!/bin/sh\nif [ \"$1\" = models ]; then echo '"+string(creds("new"))+"' > \"$GROK_HOME/auth.json\"; fi\n"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			const refusal = `{"error":"Authentication required"}`
			var calls atomic.Int32
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(401)
				fmt.Fprint(w, refusal)
			}))
			defer up.Close()
			h := NewWorkerHandler(Config{GrokBin: bin, VolumeDir: home, BaseURL: up.URL, HTTPClient: up.Client()})
			rec := httptest.NewRecorder()
			if usage {
				h.handleUsage(rec, httptest.NewRequest("GET", "/_internal/usage", nil))
			} else {
				h.handleResponses(rec, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(`{"model":"grok-4.7","input":"hi"}`)))
			}
			if rec.Code != 401 || rec.Header().Get("X-Apiary-Sign-In") != "kept" || (rotate && (calls.Load() != 2 || rec.Body.String() != refusal)) || (!rotate && (calls.Load() != 1 || !strings.Contains(rec.Body.String(), "sign_in_unrenewed"))) {
				t.Fatal(usage, rotate, rec.Code, calls.Load(), rec.Header(), rec.Body)
			}
		}
	}
}

func TestGrok429PropagatesRateLimitQuotaHeader(t *testing.T) {
	home := t.TempDir()
	creds, err := json.Marshal(map[string]Credential{
		"https://auth.x.ai::session": {Key: "tok", Email: "free@example.com", ExpiresAt: time.Now().Add(time.Hour)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, "auth.json"), creds, 0600); err != nil {
		t.Fatal(err)
	}

	const errBody = `{"error":{"code":"subscription:free-usage-exhausted","message":"You've used all the included free usage for model grok-4.7 for now."}}`
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(errBody))
	}))
	defer up.Close()

	h := NewWorkerHandler(Config{VolumeDir: home, BaseURL: up.URL, HTTPClient: up.Client()})
	rec := httptest.NewRecorder()
	h.handleResponses(rec, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"grok-4.7","input":"hi"}`)))

	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status=%d, want 429 (body=%s)", rec.Code, rec.Body.String())
	}
	rawQuota := rec.Header().Get("X-Apiary-Quota")
	if rawQuota == "" {
		t.Fatal("expected X-Apiary-Quota header on Grok 429")
	}
	var rep provider.UsageReport
	if err := json.Unmarshal([]byte(rawQuota), &rep); err != nil {
		t.Fatalf("decode X-Apiary-Quota: %v (%s)", err, rawQuota)
	}
	if rep.UsageScope != "partial" || rep.Quota5hUsedPct != 100 || rep.Reset5hAt == "" {
		t.Fatalf("unexpected quota report: %+v", rep)
	}
	resetAt, err := time.Parse(time.RFC3339, rep.Reset5hAt)
	if err != nil || time.Until(resetAt) < 4*time.Minute || time.Until(resetAt) > 6*time.Minute {
		t.Fatalf("expected ~5m virtual rate-limit reset, got %q (err=%v)", rep.Reset5hAt, err)
	}
}

func TestGrokNoRetryBeforeRenewalOrReplay(t *testing.T) {
	for _, tc := range []struct {
		status       int
		body         string
		veto, stream bool
		want         int
	}{
		{502, `{"error":{"code":"invalid_encrypted_content"},"usage":{"input_tokens":3}}`, false, false, 502},
		{401, `{"error":{"message":"unauthorized"}}`, true, false, 401},
		{400, `{"error":{"code":"invalid_encrypted_content"}}`, true, false, 400},
		{200, `data: {"type":"error","error":{"code":"invalid_encrypted_content"}}` + "\n\n", true, true, 200},
		{429, `{"error":{"code":"cyber_policy"}}`, false, false, 400},
	} {
		home := t.TempDir()
		raw, _ := json.Marshal(map[string]Credential{"https://auth.x.ai::session": {Key: "test", ExpiresAt: time.Now().Add(time.Hour)}})
		if err := os.WriteFile(filepath.Join(home, "auth.json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
		var calls atomic.Int32
		up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if tc.veto {
				w.Header().Set("X-Should-Retry", "false")
			}
			if tc.stream {
				w.Header().Set("Content-Type", "text/event-stream")
			}
			w.WriteHeader(tc.status)
			fmt.Fprint(w, tc.body)
		}))
		worker := NewWorkerHandler(Config{GrokBin: filepath.Join(home, "missing"), VolumeDir: home, BaseURL: up.URL, HTTPClient: up.Client()})
		w := httptest.NewRecorder()
		worker.handleResponses(w, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"grok-4.7","input":"hi"}`)))
		up.Close()
		if calls.Load() != 1 || w.Code != tc.want || w.Header().Get("X-Apiary-Quota") != "" || tc.status != 429 && w.Header().Get("X-Apiary-No-Retry") != "1" || tc.status == 502 && !strings.Contains(w.Header().Get("X-Apiary-Usage"), "in=3") {
			t.Error(tc, calls.Load(), w.Code, w.Header(), w.Body)
		}
	}
}
