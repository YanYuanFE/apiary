package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

const (
	adminSessionCookieName = "apiary_session"
	adminSessionMaxAgeSec  = 30 * 24 * 3600 // 30 days
	loginFailLimit         = 8
	loginLockWindow        = 5 * time.Minute
)

type loginAttemptState struct {
	fails       int
	windowStart time.Time
}

type adminAuthController struct {
	accessCode   string
	sessionToken string

	mu       sync.Mutex
	attempts map[string]*loginAttemptState
}

func newAdminAuthController(masterKey, accessCode string) *adminAuthController {
	var token string
	if accessCode != "" {
		mac := hmac.New(sha256.New, []byte(masterKey))
		_, _ = mac.Write([]byte("apiary-admin-session-v1:" + accessCode))
		token = hex.EncodeToString(mac.Sum(nil))
	}
	return &adminAuthController{
		accessCode:   accessCode,
		sessionToken: token,
		attempts:     make(map[string]*loginAttemptState),
	}
}

func isRequestHTTPS(r *http.Request) bool {
	if r.TLS != nil {
		return true
	}
	proto := strings.TrimSpace(strings.SplitN(r.Header.Get("X-Forwarded-Proto"), ",", 2)[0])
	return strings.EqualFold(proto, "https")
}

func clientIP(r *http.Request) string {
	if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
		first := strings.TrimSpace(strings.SplitN(xff, ",", 2)[0])
		if first != "" {
			return first
		}
	}
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host
	}
	return r.RemoteAddr
}

func (a *adminAuthController) codeMatches(candidate string) bool {
	if a.accessCode == "" || candidate == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(candidate), []byte(a.accessCode)) == 1
}

func (a *adminAuthController) isAuthenticated(r *http.Request) bool {
	if a.accessCode == "" {
		return true
	}
	// 1. Check HttpOnly session cookie(s)
	for _, c := range r.Cookies() {
		if c.Name == adminSessionCookieName &&
			subtle.ConstantTimeCompare([]byte(c.Value), []byte(a.sessionToken)) == 1 {
			return true
		}
	}
	// 2. Support CLI / script access via `Authorization: Bearer <access_code>`
	if auth := strings.TrimSpace(r.Header.Get("Authorization")); strings.HasPrefix(auth, "Bearer ") {
		bearer := strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
		if a.codeMatches(bearer) {
			return true
		}
	}
	return false
}

func (a *adminAuthController) setSessionCookie(w http.ResponseWriter, r *http.Request) {
	c := &http.Cookie{
		Name:     adminSessionCookieName,
		Value:    a.sessionToken,
		Path:     "/",
		HttpOnly: true,
		Secure:   isRequestHTTPS(r),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   adminSessionMaxAgeSec,
	}
	w.Header().Add("Set-Cookie", c.String()+"; Priority=High")
}

func (a *adminAuthController) clearSessionCookie(w http.ResponseWriter, r *http.Request) {
	c := &http.Cookie{
		Name:     adminSessionCookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		Secure:   isRequestHTTPS(r),
		SameSite: http.SameSiteLaxMode,
		MaxAge:   -1,
	}
	w.Header().Add("Set-Cookie", c.String())
}

func (a *adminAuthController) checkRateLimit(ip string, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.attempts) > 2048 {
		for k, v := range a.attempts {
			if now.Sub(v.windowStart) > loginLockWindow {
				delete(a.attempts, k)
			}
		}
	}
	st := a.attempts[ip]
	if st == nil {
		return true
	}
	if now.Sub(st.windowStart) > loginLockWindow {
		delete(a.attempts, ip)
		return true
	}
	return st.fails < loginFailLimit
}

func (a *adminAuthController) recordFailure(ip string, now time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	st := a.attempts[ip]
	if st == nil || now.Sub(st.windowStart) > loginLockWindow {
		a.attempts[ip] = &loginAttemptState{fails: 1, windowStart: now}
		return
	}
	st.fails++
}

func (a *adminAuthController) clearFailures(ip string) {
	a.mu.Lock()
	delete(a.attempts, ip)
	a.mu.Unlock()
}

// Register mounts /api/v1/auth/{session,login,logout} on mux.
func (a *adminAuthController) Register(mux *http.ServeMux) {
	mux.HandleFunc("/api/v1/auth/session", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"authenticated": a.isAuthenticated(r),
			"auth_required": a.accessCode != "",
		})
	})

	mux.HandleFunc("/api/v1/auth/login", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if a.accessCode == "" {
			writeJSON(w, http.StatusOK, map[string]any{"authenticated": true})
			return
		}
		ip := clientIP(r)
		now := time.Now()
		if !a.checkRateLimit(ip, now) {
			writeJSON(w, http.StatusTooManyRequests, map[string]any{
				"error": "连续尝试次数过多，请 5 分钟后再试",
			})
			return
		}
		var req struct {
			Code string `json:"code"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "无效的登录请求格式"})
			return
		}
		if !a.codeMatches(strings.TrimSpace(req.Code)) {
			a.recordFailure(ip, now)
			writeJSON(w, http.StatusUnauthorized, map[string]any{
				"error": "授权码不正确，请核对后重试",
			})
			return
		}
		a.clearFailures(ip)
		a.setSessionCookie(w, r)
		writeJSON(w, http.StatusOK, map[string]any{"authenticated": true})
	})

	mux.HandleFunc("/api/v1/auth/logout", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		a.clearSessionCookie(w, r)
		writeJSON(w, http.StatusOK, map[string]any{"authenticated": false})
	})
}

// Wrap enforces session/Bearer access code auth on /api/v1/* (except /api/v1/auth/*)
// and supports Magpie-style `/?k=<code>` one-click browser sign-in redirect.
func (a *adminAuthController) Wrap(next http.Handler) http.Handler {
	if a.accessCode == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 1. Data plane (/v1/*) and health/readiness probes stay independent of admin console session.
		if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" || strings.HasPrefix(r.URL.Path, "/v1/") {
			next.ServeHTTP(w, r)
			return
		}
		// 2. Magpie-style `?k=<code>` quick-login link on root/SPA navigation:
		// exchanges ?k= for an HttpOnly cookie and redirects to a clean URL without ?k=.
		if !strings.HasPrefix(r.URL.Path, "/api/") && r.Method == http.MethodGet && r.URL.Query().Has("k") {
			rawK := strings.TrimSpace(r.URL.Query().Get("k"))
			q := r.URL.Query()
			q.Del("k")
			cleanURL := *r.URL
			cleanURL.RawQuery = q.Encode()
			ip := clientIP(r)
			now := time.Now()
			if a.checkRateLimit(ip, now) && a.codeMatches(rawK) {
				a.clearFailures(ip)
				a.setSessionCookie(w, r)
			} else {
				a.recordFailure(ip, now)
			}
			target := cleanURL.RequestURI()
			if target == "" {
				target = "/"
			}
			http.Redirect(w, r, target, http.StatusSeeOther)
			return
		}
		// 3. Auth bootstrap endpoints & static SPA bundle load without triggering browser popups.
		if strings.HasPrefix(r.URL.Path, "/api/v1/auth/") || !strings.HasPrefix(r.URL.Path, "/api/") {
			next.ServeHTTP(w, r)
			return
		}
		// 4. All other /api/v1/* management endpoints strictly require valid session or Bearer code.
		if !a.isAuthenticated(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}
