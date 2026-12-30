package codexbridge

import (
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const maxRoutingCookieHeaderBytes = 8192

var codexRoutingCookieNames = []string{"__oailb", "__cflb"}

type routingCookieEntry struct {
	value     string
	expiresAt time.Time // zero means session-scoped (no fixed expiry)
}

type routingAffinityScope struct {
	scheme string
	host   string
	path   string
}

// codexRoutingAffinity captures per-worker ChatGPT routing pin cookies (__oailb, __cflb)
// scoped to an exact origin + endpoint path, matching openai/codex's ChatGptRoutingAffinity.
// Cookies are shared between HTTP and WebSocket connections for the same endpoint without
// leaking across unrelated origins or paths.
type codexRoutingAffinity struct {
	mu      sync.Mutex
	entries map[routingAffinityScope]map[string]routingCookieEntry
}

func normalizeRoutingScope(u *url.URL) (routingAffinityScope, bool) {
	if u == nil {
		return routingAffinityScope{}, false
	}
	scheme := strings.ToLower(strings.TrimSpace(u.Scheme))
	switch scheme {
	case "wss":
		scheme = "https"
	case "ws":
		scheme = "http"
	case "https", "http":
	default:
		return routingAffinityScope{}, false
	}
	host := strings.ToLower(strings.TrimSpace(u.Host))
	if host == "" {
		return routingAffinityScope{}, false
	}
	path := u.Path
	if path == "" {
		path = "/"
	}
	return routingAffinityScope{scheme: scheme, host: host, path: path}, true
}

func isRoutingCookieName(name string) bool {
	for _, candidate := range codexRoutingCookieNames {
		if name == candidate {
			return true
		}
	}
	return false
}

// capture inspects response Set-Cookie headers for __oailb and __cflb and stores valid pins
// scoped to u's normalized origin + path. Oversized (>8KiB) or ambiguous duplicate headers
// for a cookie name are rejected.
func (a *codexRoutingAffinity) capture(u *url.URL, respHeaders http.Header, now time.Time) {
	if a == nil || respHeaders == nil {
		return
	}
	scope, ok := normalizeRoutingScope(u)
	if !ok {
		return
	}
	rawSetCookies := respHeaders.Values("Set-Cookie")
	if len(rawSetCookies) == 0 {
		return
	}

	// Reject ambiguous duplicates or oversized headers per routing cookie name.
	seen := make(map[string]int, len(codexRoutingCookieNames))
	oversized := make(map[string]bool, len(codexRoutingCookieNames))
	for _, raw := range rawSetCookies {
		first, _, _ := strings.Cut(raw, ";")
		name, _, hasEq := strings.Cut(first, "=")
		if !hasEq {
			continue
		}
		name = strings.TrimSpace(name)
		if !isRoutingCookieName(name) {
			continue
		}
		seen[name]++
		if len(raw) > maxRoutingCookieHeaderBytes {
			oversized[name] = true
		}
	}
	if len(seen) == 0 {
		return
	}

	parsed := (&http.Response{Header: respHeaders}).Cookies()
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, c := range parsed {
		if !isRoutingCookieName(c.Name) {
			continue
		}
		if seen[c.Name] != 1 || oversized[c.Name] {
			continue
		}
		var expiresAt time.Time
		expired := false
		switch {
		case c.MaxAge < 0:
			expired = true
		case c.MaxAge > 0:
			expiresAt = now.Add(time.Duration(c.MaxAge) * time.Second)
		case !c.Expires.IsZero():
			if !c.Expires.After(now) {
				expired = true
			} else {
				expiresAt = c.Expires
			}
		}
		if expired || c.Value == "" {
			if byName := a.entries[scope]; byName != nil {
				delete(byName, c.Name)
				if len(byName) == 0 {
					delete(a.entries, scope)
				}
			}
			continue
		}
		if a.entries == nil {
			a.entries = make(map[routingAffinityScope]map[string]routingCookieEntry)
		}
		if a.entries[scope] == nil {
			a.entries[scope] = make(map[string]routingCookieEntry, len(codexRoutingCookieNames))
		}
		a.entries[scope][c.Name] = routingCookieEntry{
			value:     c.Value,
			expiresAt: expiresAt,
		}
	}
}

// mergeHeader merges still-valid __oailb / __cflb cookies for u's origin + path into headers,
// replacing any stale routing cookies while preserving unrelated cookies.
func (a *codexRoutingAffinity) mergeHeader(u *url.URL, headers http.Header, now time.Time) {
	if a == nil || headers == nil {
		return
	}
	scope, ok := normalizeRoutingScope(u)
	if !ok {
		return
	}

	a.mu.Lock()
	byName := a.entries[scope]
	if len(byName) == 0 {
		a.mu.Unlock()
		return
	}
	var pins []string
	for _, name := range codexRoutingCookieNames {
		entry, exists := byName[name]
		if !exists {
			continue
		}
		if !entry.expiresAt.IsZero() && !entry.expiresAt.After(now) {
			delete(byName, name)
			continue
		}
		pins = append(pins, name+"="+entry.value)
	}
	if len(byName) == 0 {
		delete(a.entries, scope)
	}
	a.mu.Unlock()

	if len(pins) == 0 {
		return
	}

	var parts []string
	for _, existing := range headers.Values("Cookie") {
		for _, segment := range strings.Split(existing, ";") {
			seg := strings.TrimSpace(segment)
			if seg == "" {
				continue
			}
			if name, _, hasEq := strings.Cut(seg, "="); hasEq && isRoutingCookieName(strings.TrimSpace(name)) {
				continue
			}
			parts = append(parts, seg)
		}
	}
	parts = append(parts, pins...)
	headers.Set("Cookie", strings.Join(parts, "; "))
}
