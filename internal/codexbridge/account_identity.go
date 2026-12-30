package codexbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"unicode/utf16"

	"github.com/google/uuid"
)

const (
	// Reasonable UUIDv7 millisecond epoch window (2020-01-01 to 2100-01-01 UTC)
	// so raw hash-derived 16-byte strings that happen to land on version 7 / RFC4122
	// are not mistaken for real timestamped UUIDv7 thread/session IDs.
	codexUUIDv7MinUnixMs int64 = 1_577_836_800_000
	codexUUIDv7MaxUnixMs int64 = 4_102_444_800_000
)

var (
	// Linux OS & terminal pools aligned with os_info::get() on Linux and the
	// Linux vendored OpenSSL 3.x TLS fingerprint emitted by apiary-codex-transportd.
	codexLinuxOSLabels = []string{
		"Ubuntu 24.04",
		"Ubuntu 22.04",
		"Debian 12",
		"Fedora 41",
	}
	codexLinuxTerminals = []string{
		"xterm-256color",
		"tmux-256color",
		"ghostty/1.1.3",
		"alacritty",
		"kitty",
		"WezTerm",
		"vscode",
	}

	codexStrippedTracingHeaders = []string{
		"Traceparent",
		"Tracestate",
		"Sentry-Trace",
		"Baggage",
		"X-Oai-Attestation",
		"X-Oai-Is",
		"X-Oai-Is-Update",
	}

	// Aligned with codex-proxy-rs correlation.rs ID_FIELDS + hyphenated header projections.
	// turn_id, parent_turn_id, and root_turn_id are intentionally excluded to preserve
	// official turn lineage semantics.
	codexScopedMetadataFields = []string{
		"session_id",
		"session-id",
		"thread_id",
		"thread-id",
		"window_id",
		"windowId",
		"codexWindowId",
		"x-codex-window-id",
		"context_window_id",
		"parent_thread_id",
		"parentThreadId",
		"x-codex-parent-thread-id",
		"guardian_classifier_source_thread_id",
		"prediction_source_thread_id",
		"forked_from_thread_id",
		"conversation_id",
		"x-client-request-id",
	}

	codexTurnMetadataKeys = []string{
		"x-codex-turn-metadata",
		"turn_metadata",
		"turnMetadata",
	}

	codexPrefixedCorrelationScopes = []string{
		"guardian-v2:",
		"guardian:",
		"memory_consolidation:",
	}
)

// identitySeed returns the account's active fingerprint seed. Prefer
// InstallationID over AccountID so rotating an account's Hive identity
// (ContainerUUID) rotates its Linux UA profile alongside X-Codex-Installation-Id
// and correlation namespace.
func (c *Config) identitySeed() string {
	if c == nil {
		return ""
	}
	if id := strings.TrimSpace(c.InstallationID); id != "" {
		return id
	}
	return strings.TrimSpace(c.AccountID)
}

// resolvedInstallationID returns the account's persistent installation UUID:
// an explicitly configured valid UUID when present, otherwise a deterministic
// UUIDv4 derived from the account's identity seed.
func (c *Config) resolvedInstallationID() string {
	if c == nil {
		return ""
	}
	if raw := strings.TrimSpace(c.InstallationID); raw != "" {
		if parsed, err := uuid.Parse(raw); err == nil {
			return strings.ToLower(parsed.String())
		}
	}
	seed := c.identitySeed()
	if seed == "" {
		return ""
	}
	return deterministicUUIDv4("apiary:codex-install-id:v1:" + seed)
}

func deterministicUUIDv4(material string) string {
	sum := sha256.Sum256([]byte(material))
	var b [16]byte
	copy(b[:], sum[:16])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	u, _ := uuid.FromBytes(b[:])
	return u.String()
}

func codexCorrelationNamespace(installID string) string {
	if installID == "" {
		return ""
	}
	return "apiary:codex-corr:v1:" + installID
}

func codexExpectedOriginator(clientKind string) string {
	if strings.EqualFold(strings.TrimSpace(clientKind), "desktop") {
		return "Codex Desktop"
	}
	return "codex_cli_rs"
}

func codexExpectedClientType(clientKind string) string {
	if strings.EqualFold(strings.TrimSpace(clientKind), "desktop") {
		return "desktop_app"
	}
	return "cli"
}

// codexUserAgentForAccount selects a deterministic Linux User-Agent profile for
// identitySeed so accounts do not share one identical UA string while staying
// consistent with the Linux TLS ClientHello emitted by the transport layer.
func codexUserAgentForAccount(version, clientKind, identitySeed string) string {
	seed := strings.TrimSpace(identitySeed)
	if seed == "" {
		return codexUserAgent(version, clientKind)
	}
	version = strings.TrimSpace(version)
	if version == "" {
		version = LatestCodexVersion()
	}
	sum := sha256.Sum256([]byte("apiary:codex-ua:v1:" + seed))
	osLabel := codexLinuxOSLabels[int(sum[0])%len(codexLinuxOSLabels)]
	term := codexLinuxTerminals[int(sum[1])%len(codexLinuxTerminals)]
	if strings.EqualFold(strings.TrimSpace(clientKind), "desktop") {
		return fmt.Sprintf("Codex Desktop/%s (%s; x86_64) unknown (Codex Desktop; 26.1026.10807)", version, osLabel)
	}
	return fmt.Sprintf("codex_cli_rs/%s (%s; x86_64) %s", version, osLabel, term)
}

// ApplyAccountHeadersForAccount attaches the per-account Codex User-Agent
// without originator, matching Codex Core's account endpoints (/wham/usage).
func ApplyAccountHeadersForAccount(h http.Header, version, clientKind, identitySeed string) {
	h.Set("User-Agent", codexUserAgentForAccount(version, clientKind, identitySeed))
}

// ApplyClientHeadersForAccount attaches the per-account Codex originator and
// User-Agent headers for ChatGPT's Codex and OAuth endpoints.
func ApplyClientHeadersForAccount(h http.Header, version, clientKind, identitySeed string) {
	h.Set("originator", codexExpectedOriginator(clientKind))
	h.Set("User-Agent", codexUserAgentForAccount(version, clientKind, identitySeed))
}

func isStrictUUIDv7(u uuid.UUID) bool {
	if u.Version() != 7 || u.Variant() != uuid.RFC4122 {
		return false
	}
	ms := int64(u[0])<<40 | int64(u[1])<<32 | int64(u[2])<<24 | int64(u[3])<<16 | int64(u[4])<<8 | int64(u[5])
	return ms >= codexUUIDv7MinUnixMs && ms <= codexUUIDv7MaxUnixMs
}

// scopeCodexID maps a caller-supplied correlation identifier into an account's
// private namespace so shared sessions/threads cannot link multiple accounts.
// Valid RFC 4122 UUIDv7 inputs keep their original 48-bit millisecond timestamp
// prefix (matching codex-proxy-rs correlation.rs) and hash only the random tail.
func scopeCodexID(namespace, raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || namespace == "" {
		return trimmed
	}
	if parsed, err := uuid.Parse(trimmed); err == nil {
		canonical := strings.ToLower(parsed.String())
		sum := sha256.Sum256([]byte(namespace + "\x00" + canonical))
		var out [16]byte
		if isStrictUUIDv7(parsed) {
			copy(out[:6], parsed[:6])
			copy(out[6:], sum[:10])
			out[6] = (out[6] & 0x0f) | 0x70
			out[8] = (out[8] & 0x3f) | 0x80
		} else {
			copy(out[:], sum[:16])
			out[6] = (out[6] & 0x0f) | 0x40
			out[8] = (out[8] & 0x3f) | 0x80
		}
		scoped, _ := uuid.FromBytes(out[:])
		return scoped.String()
	}
	sum := sha256.Sum256([]byte(namespace + "\x00" + trimmed))
	return hex.EncodeToString(sum[:16])
}

func isCompositeWindowField(field string) bool {
	// context_window_id is an independent identifier; only composite window fields
	// carry <thread_id>:<window_number> (matching codex-proxy-rs correlation.rs).
	switch strings.ToLower(strings.TrimSpace(field)) {
	case "window_id", "x-codex-window-id", "codexwindowid", "windowid":
		return true
	default:
		return false
	}
}

// scopeCodexFieldID applies field-aware scoping:
//   - composite window fields preserve numeric :<n> suffix (and any prefixed thread base)
//   - known prefixes (guardian:, guardian-v2:, memory_consolidation:) are preserved
func scopeCodexFieldID(namespace, field, raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || namespace == "" {
		return trimmed
	}
	if isCompositeWindowField(field) {
		if idx := strings.LastIndexByte(trimmed, ':'); idx > 0 && idx < len(trimmed)-1 {
			suffix := trimmed[idx+1:]
			if isAllASCIIDigits(suffix) {
				return scopeCodexFieldID(namespace, "", trimmed[:idx]) + ":" + suffix
			}
		}
	}
	for _, pfx := range codexPrefixedCorrelationScopes {
		if strings.HasPrefix(trimmed, pfx) && len(trimmed) > len(pfx) {
			return pfx + scopeCodexID(namespace, trimmed[len(pfx):])
		}
	}
	return scopeCodexID(namespace, trimmed)
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func normalizeTurnMetadataMap(meta map[string]any, namespace, installID, clientKind string) map[string]any {
	out := make(map[string]any, len(meta)+1)
	for k, v := range meta {
		out[k] = v
	}
	// Strip local workspace paths / git remotes / commits and third-party client_name
	// markers to avoid cross-user correlation or non-official client leaks.
	delete(out, "workspaces")
	delete(out, "client_name")
	delete(out, "clientName")
	if installID != "" {
		out["installation_id"] = installID
		if _, hasCamel := out["installationId"]; hasCamel {
			out["installationId"] = installID
		}
	}
	if _, hasClientType := out["client_type"]; hasClientType {
		out["client_type"] = codexExpectedClientType(clientKind)
	}
	if _, hasOriginator := out["originator"]; hasOriginator {
		out["originator"] = codexExpectedOriginator(clientKind)
	}
	for _, field := range codexScopedMetadataFields {
		if raw, ok := out[field].(string); ok && strings.TrimSpace(raw) != "" {
			out[field] = scopeCodexFieldID(namespace, field, raw)
		}
	}
	// Never alter turn_id, parent_turn_id, or root_turn_id.
	return out
}

func rewriteTurnMetadataString(raw, namespace, installID, clientKind string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return raw, false
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	var parsed map[string]any
	if err := dec.Decode(&parsed); err != nil || parsed == nil {
		return raw, false
	}
	normalized := normalizeTurnMetadataMap(parsed, namespace, installID, clientKind)
	b, err := json.Marshal(normalized)
	if err != nil {
		return raw, false
	}
	return escapeNonASCIIJSON(b), true
}

func escapeNonASCIIJSON(raw []byte) string {
	var buf strings.Builder
	buf.Grow(len(raw))
	for _, r := range string(raw) {
		if r <= 0x7f {
			buf.WriteRune(r)
			continue
		}
		if r <= 0xffff {
			fmt.Fprintf(&buf, "\\u%04x", r)
			continue
		}
		r1, r2 := utf16.EncodeRune(r)
		fmt.Fprintf(&buf, "\\u%04x\\u%04x", r1, r2)
	}
	return buf.String()
}

// applyCodexAccountIdentity isolates per-account Codex identity and correlation
// identifiers across outbound HTTP/WS headers, body prompt_cache_key,
// client_metadata, and x-codex-turn-metadata.
//
// It is active whenever the worker has an AccountID or InstallationID configured.
// Callers must pass the returned body to both socketResponse and HTTP Do.
func (h *WorkerHandler) applyCodexAccountIdentity(req *http.Request, body []byte, cacheKey string) ([]byte, string) {
	return h.applyCodexAccountIdentityWithOptions(req, body, cacheKey, true)
}

func (h *WorkerHandler) applyCodexAccountIdentityWithOptions(req *http.Request, body []byte, cacheKey string, synthesizeClientMetadata bool) ([]byte, string) {
	installID := h.cfg.resolvedInstallationID()
	if installID == "" {
		return body, cacheKey
	}
	namespace := codexCorrelationNamespace(installID)

	for _, hdr := range codexStrippedTracingHeaders {
		req.Header.Del(hdr)
	}

	// Always inject the account's persistent installation_id header.
	req.Header.Set("X-Codex-Installation-Id", installID)

	// Scope header-level correlation IDs.
	scopedCacheKey := scopeCodexFieldID(namespace, "prompt_cache_key", cacheKey)
	var scopedSessionID, scopedThreadID string
	if scopedCacheKey != "" {
		scopedSessionID = scopedCacheKey
		scopedThreadID = scopedCacheKey
		req.Header.Set("session-id", scopedSessionID)
		req.Header.Set("thread-id", scopedThreadID)
	} else {
		if sid := strings.TrimSpace(req.Header.Get("session-id")); sid != "" {
			scopedSessionID = scopeCodexFieldID(namespace, "session_id", sid)
			req.Header.Set("session-id", scopedSessionID)
		}
		if tid := strings.TrimSpace(req.Header.Get("thread-id")); tid != "" {
			scopedThreadID = scopeCodexFieldID(namespace, "thread_id", tid)
			req.Header.Set("thread-id", scopedThreadID)
		}
	}
	if scopedThreadID != "" {
		// Official Codex sets x-client-request-id to thread_id on both HTTP and WS.
		req.Header.Set("x-client-request-id", scopedThreadID)
	}
	var scopedWindowID string
	if wid := strings.TrimSpace(req.Header.Get("X-Codex-Window-Id")); wid != "" {
		scopedWindowID = scopeCodexFieldID(namespace, "window_id", wid)
		req.Header.Set("X-Codex-Window-Id", scopedWindowID)
	} else if scopedThreadID != "" {
		scopedWindowID = scopedThreadID + ":0"
		req.Header.Set("X-Codex-Window-Id", scopedWindowID)
	}
	if pid := strings.TrimSpace(req.Header.Get("X-Codex-Parent-Thread-Id")); pid != "" {
		req.Header.Set("X-Codex-Parent-Thread-Id", scopeCodexFieldID(namespace, "parent_thread_id", pid))
	}
	if rawMeta := req.Header.Get("X-Codex-Turn-Metadata"); strings.TrimSpace(rawMeta) != "" {
		if rewritten, ok := rewriteTurnMetadataString(rawMeta, namespace, installID, h.cfg.ClientKind); ok {
			req.Header.Set("X-Codex-Turn-Metadata", rewritten)
		} else {
			// Drop unparseable header metadata rather than forwarding raw unsanitized text.
			req.Header.Del("X-Codex-Turn-Metadata")
		}
	}

	// Rewrite body prompt_cache_key and synthesize/normalize client_metadata (skipped for raw probes).
	rewrittenBody, changed := rewriteCodexBodyIdentity(body, namespace, installID, h.cfg.ClientKind, scopedSessionID, scopedThreadID, scopedWindowID, synthesizeClientMetadata)
	if changed {
		body = rewrittenBody
		req.Body = io.NopCloser(bytes.NewReader(body))
		req.ContentLength = int64(len(body))
		bodyCopy := body
		req.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(bodyCopy)), nil
		}
	}
	return body, scopedCacheKey
}

func rewriteCodexBodyIdentity(body []byte, namespace, installID, clientKind, scopedSessionID, scopedThreadID, scopedWindowID string, synthesizeClientMetadata bool) ([]byte, bool) {
	if len(body) == 0 || namespace == "" {
		return body, false
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil || m == nil {
		return body, false
	}

	var changed bool
	if pck, ok := m["prompt_cache_key"].(string); ok && strings.TrimSpace(pck) != "" {
		scoped := scopeCodexFieldID(namespace, "prompt_cache_key", pck)
		if scoped != pck {
			m["prompt_cache_key"] = scoped
			changed = true
		}
		if scopedSessionID == "" {
			scopedSessionID = scoped
		}
		if scopedThreadID == "" {
			scopedThreadID = scoped
		}
	}

	// Official Codex v0.180.0 includes client_metadata on both HTTP and WS Responses requests
	// (core/src/client.rs build_responses_request). Keep rawProbe minimal without synthesizing it.
	cm, ok := m["client_metadata"].(map[string]any)
	if (!ok || cm == nil) && synthesizeClientMetadata {
		cm = make(map[string]any, 6)
		m["client_metadata"] = cm
		changed = true
	}
	if cm != nil {
		for _, strippedKey := range []string{"workspaces", "client_name", "clientName"} {
			if _, exists := cm[strippedKey]; exists {
				delete(cm, strippedKey)
				changed = true
			}
		}
		if installID != "" {
			if cur, _ := cm["x-codex-installation-id"].(string); cur != installID {
				cm["x-codex-installation-id"] = installID
				changed = true
			}
			if _, exists := cm["installation_id"]; exists {
				if cur, _ := cm["installation_id"].(string); cur != installID {
					cm["installation_id"] = installID
					changed = true
				}
			}
			if _, exists := cm["installationId"]; exists {
				if cur, _ := cm["installationId"].(string); cur != installID {
					cm["installationId"] = installID
					changed = true
				}
			}
		}
		if _, hasClientType := cm["client_type"]; hasClientType {
			expected := codexExpectedClientType(clientKind)
			if cur, _ := cm["client_type"].(string); cur != expected {
				cm["client_type"] = expected
				changed = true
			}
		}
		expectedOriginator := codexExpectedOriginator(clientKind)
		if cur, _ := cm["originator"].(string); cur != expectedOriginator {
			cm["originator"] = expectedOriginator
			changed = true
		}
		for _, field := range codexScopedMetadataFields {
			if raw, ok := cm[field].(string); ok && strings.TrimSpace(raw) != "" {
				scoped := scopeCodexFieldID(namespace, field, raw)
				if scoped != raw {
					cm[field] = scoped
					changed = true
				}
			}
		}
		if scopedSessionID != "" {
			if cur, _ := cm["session_id"].(string); strings.TrimSpace(cur) == "" {
				cm["session_id"] = scopedSessionID
				changed = true
			}
		}
		if scopedThreadID != "" {
			if cur, _ := cm["thread_id"].(string); strings.TrimSpace(cur) == "" {
				cm["thread_id"] = scopedThreadID
				changed = true
			}
		}
		if scopedWindowID != "" {
			if cur, _ := cm["x-codex-window-id"].(string); strings.TrimSpace(cur) == "" {
				cm["x-codex-window-id"] = scopedWindowID
				changed = true
			}
		}
		for _, metaKey := range codexTurnMetadataKeys {
			switch rawTurnMeta := cm[metaKey].(type) {
			case string:
				if rewritten, ok := rewriteTurnMetadataString(rawTurnMeta, namespace, installID, clientKind); ok {
					if rewritten != rawTurnMeta {
						cm[metaKey] = rewritten
						changed = true
					}
				} else if strings.TrimSpace(rawTurnMeta) != "" {
					delete(cm, metaKey)
					changed = true
				}
			case map[string]any:
				cm[metaKey] = normalizeTurnMetadataMap(rawTurnMeta, namespace, installID, clientKind)
				changed = true
			}
		}
	}

	if !changed {
		return body, false
	}
	out, err := json.Marshal(m)
	if err != nil {
		return body, false
	}
	return out, true
}
