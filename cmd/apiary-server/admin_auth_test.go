package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAdminAccessCodeSessionAndBruteForceGuard(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/overview", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("<html>SPA</html>"))
	})

	auth := newAdminAuthController("test-master-key-32-bytes-minimum!", "my-secret-code-2026")
	auth.Register(mux)
	handler := auth.Wrap(csrfGuard(mux))

	// 1. Root SPA loads without auth or Basic popup.
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /, got %d", rec.Code)
	}

	// 2. Protected /api/v1/overview returns 401 JSON without WWW-Authenticate Basic popup.
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/overview", nil))
	if rec.Code != http.StatusUnauthorized || rec.Header().Get("WWW-Authenticate") != "" {
		t.Fatalf("expected clean 401 without WWW-Authenticate, got %d hdr=%q", rec.Code, rec.Header().Get("WWW-Authenticate"))
	}

	// 3. Valid single-code login sets HttpOnly cookie and unlocks /api/v1/overview.
	loginReq := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewBufferString(`{"code":"my-secret-code-2026"}`))
	loginReq.Header.Set("Content-Type", "application/json")
	loginReq.Header.Set("X-Forwarded-Proto", "https")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, loginReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on valid login, got %d %s", rec.Code, rec.Body.String())
	}
	cookies := rec.Result().Cookies()
	if len(cookies) == 0 || !cookies[0].HttpOnly || !cookies[0].Secure || strings.Contains(cookies[0].Value, "my-secret-code") {
		t.Fatalf("expected HMAC HttpOnly Secure session cookie, got %+v", cookies)
	}

	authedReq := httptest.NewRequest(http.MethodGet, "/api/v1/overview", nil)
	authedReq.AddCookie(cookies[0])
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, authedReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with session cookie, got %d", rec.Code)
	}

	// 4. Magpie-style `/?k=<code>` exchanges query key for cookie and 303-redirects to clean `/`.
	kReq := httptest.NewRequest(http.MethodGet, "/?k=my-secret-code-2026", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, kReq)
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/" || len(rec.Result().Cookies()) == 0 {
		t.Fatalf("expected 303 redirect to / with cookie, got code=%d loc=%q", rec.Code, rec.Header().Get("Location"))
	}

	// 5. Brute-force limiter triggers 429 after loginFailLimit bad attempts from an IP.
	for i := 0; i < loginFailLimit; i++ {
		badReq := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewBufferString(`{"code":"wrong"}`))
		badReq.Header.Set("Content-Type", "application/json")
		badReq.RemoteAddr = "203.0.113.77:54321"
		r := httptest.NewRecorder()
		handler.ServeHTTP(r, badReq)
		if r.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d: expected 401, got %d", i+1, r.Code)
		}
	}
	lockedReq := httptest.NewRequest(http.MethodPost, "/api/v1/auth/login", bytes.NewBufferString(`{"code":"my-secret-code-2026"}`))
	lockedReq.Header.Set("Content-Type", "application/json")
	lockedReq.RemoteAddr = "203.0.113.77:54321"
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, lockedReq)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 after exceeding fail limit, got %d", rec.Code)
	}
}
