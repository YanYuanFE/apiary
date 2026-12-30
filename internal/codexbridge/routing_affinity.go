package codexbridge

import (
	"net/http"
	"net/url"
	"sort"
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

type routingOriginScope struct {
	scheme string
	host   string
}

type routingAffinityScope struct {
	scheme string
	host   string
	path   string
}

// codexRoutingAffinity captures per-worker ChatGPT infrastructure cookies matching
// openai/codex's ChatGptRoutingAffinity + ChatGptCloudflareCookieStore:
//   - __oailb / __cflb routing pins are scoped strictly to origin + exact path.
//   - Cloudflare infrastructure cookies (__cf_bm, _cfuvid, __cfruid, __cfseq,
//     __cfwaitingroom, cf_clearance, cf_ob_info, cf_use_ob, cf_chl_*) are scoped
//     to the origin (scheme + host) and synced bidirectionally across HTTP
//     (/wham/usage, /codex/models, /codex/responses) and WebSocket handshakes.
type codexRoutingAffinity struct {
	mu            sync.Mutex
	entries       map[routingAffinityScope]map[string]routingCookieEntry
	originCookies map[routingOriginScope]map[string]routingCookieEntry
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

// isCloudflareInfraCookieName matches openai/codex's chatgpt_cloudflare_cookies.rs
// allowlist (excluding __oailb/__cflb which are path-scoped routing pins).
func isCloudflareInfraCookieName(name string) bool {
	switch name {
	case "__cf_bm", "__cfruid", "__cfseq", "__cfwaitingroom",
		"_cfuvid", "cf_clearance", "cf_ob_info", "cf_use_ob":
		return true
	}
	return strings.HasPrefix(name, "cf_chl_")
}

func isManagedInfraCookieName(name string) bool {
	return isRoutingCookieName(name) || isCloudflareInfraCookieName(name)
}

// capture inspects response Set-Cookie headers for path-scoped routing pins
// (__oailb, __cflb) and origin-scoped Cloudflare infrastructure cookies.
// Oversized (>8KiB) or ambiguous duplicate headers for a cookie name are rejected.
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

	// Reject ambiguous duplicates or oversized headers per cookie name.
	seen := make(map[string]int)
	oversized := make(map[string]bool)
	for _, raw := range rawSetCookies {
		first, _, _ := strings.Cut(raw, ";")
		name, _, hasEq := strings.Cut(first, "=")
		if !hasEq {
			continue
		}
		name = strings.TrimSpace(name)
		if !isManagedInfraCookieName(name) {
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

	originScope := routingOriginScope{scheme: scope.scheme, host: scope.host}
	parsed := (&http.Response{Header: respHeaders}).Cookies()
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, c := range parsed {
		if !isManagedInfraCookieName(c.Name) {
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

		if isRoutingCookieName(c.Name) {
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
			continue
		}

		// Origin-scoped Cloudflare infrastructure cookie.
		if expired || c.Value == "" {
			if byName := a.originCookies[originScope]; byName != nil {
				delete(byName, c.Name)
				if len(byName) == 0 {
					delete(a.originCookies, originScope)
				}
			}
			continue
		}
		if a.originCookies == nil {
			a.originCookies = make(map[routingOriginScope]map[string]routingCookieEntry)
		}
		if a.originCookies[originScope] == nil {
			a.originCookies[originScope] = make(map[string]routingCookieEntry)
		}
		a.originCookies[originScope][c.Name] = routingCookieEntry{
			value:     c.Value,
			expiresAt: expiresAt,
		}
	}
}

// mergeHeader merges still-valid origin-scoped Cloudflare cookies and exact-path
// __oailb / __cflb routing pins into headers, replacing stale copies of those
// cookie names while preserving unrelated cookies.
func (a *codexRoutingAffinity) mergeHeader(u *url.URL, headers http.Header, now time.Time) {
	if a == nil || headers == nil {
		return
	}
	scope, ok := normalizeRoutingScope(u)
	if !ok {
		return
	}
	originScope := routingOriginScope{scheme: scope.scheme, host: scope.host}

	a.mu.Lock()
	var mergedPairs []string
	replacedNames := make(map[string]bool)

	if cfByName := a.originCookies[originScope]; len(cfByName) > 0 {
		names := make([]string, 0, len(cfByName))
		for name := range cfByName {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			entry := cfByName[name]
			if !entry.expiresAt.IsZero() && !entry.expiresAt.After(now) {
				delete(cfByName, name)
				continue
			}
			mergedPairs = append(mergedPairs, name+"="+entry.value)
			replacedNames[name] = true
		}
		if len(cfByName) == 0 {
			delete(a.originCookies, originScope)
		}
	}

	if byName := a.entries[scope]; len(byName) > 0 {
		for _, name := range codexRoutingCookieNames {
			entry, exists := byName[name]
			if !exists {
				continue
			}
			if !entry.expiresAt.IsZero() && !entry.expiresAt.After(now) {
				delete(byName, name)
				continue
			}
			mergedPairs = append(mergedPairs, name+"="+entry.value)
			replacedNames[name] = true
		}
		if len(byName) == 0 {
			delete(a.entries, scope)
		}
	}
	a.mu.Unlock()

	if len(mergedPairs) == 0 {
		return
	}

	var parts []string
	for _, existing := range headers.Values("Cookie") {
		for _, segment := range strings.Split(existing, ";") {
			seg := strings.TrimSpace(segment)
			if seg == "" {
				continue
			}
			if name, _, hasEq := strings.Cut(seg, "="); hasEq && replacedNames[strings.TrimSpace(name)] {
				continue
			}
			parts = append(parts, seg)
		}
	}
	parts = append(parts, mergedPairs...)
	headers.Set("Cookie", strings.Join(parts, "; "))
}
