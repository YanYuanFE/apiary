package provider

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"
	"time"
)

// ProviderName identifies a subscription provider family.
type ProviderName string

const (
	ProviderClaudeCode ProviderName = "claude_code"
	ProviderCodex      ProviderName = "codex"
	ProviderGrok       ProviderName = "grok"
	ProviderAgy        ProviderName = "agy"
	ProviderGemini     ProviderName = "gemini"
)

// Protocol identifies an external/internal wire API protocol.
type Protocol string

const (
	ProtocolMessages  Protocol = "messages"  // Anthropic /v1/messages
	ProtocolChat      Protocol = "chat"      // OpenAI /v1/chat/completions
	ProtocolResponses Protocol = "responses" // OpenAI /v1/responses
)

// WorkerProviders lists providers with a runnable worker. Recognized model
// namespaces can also include providers with no installed worker.
func WorkerProviders() []ProviderName {
	return []ProviderName{ProviderClaudeCode, ProviderCodex, ProviderGrok, ProviderAgy}
}

// ValidProvider reports whether p is a supported subscription provider.
func ValidProvider(p ProviderName) bool {
	switch p {
	case ProviderClaudeCode, ProviderCodex, ProviderGrok, ProviderAgy, ProviderGemini:
		return true
	default:
		return false
	}
}

// RequiresEgressProxy reports whether accounts of provider p must bind a dedicated egress proxy node.
// Only Claude Code mandates a bound egress proxy; other providers may run either proxied or direct.
func RequiresEgressProxy(p ProviderName) bool {
	return p == ProviderClaudeCode
}

// UsesContainer reports whether accounts of provider p run inside a dedicated per-account Docker container.
// Only Claude Code uses per-account Docker containers + netd isolation; other providers (codex, grok, agy)
// run directly in-process on the host (matching Magpie's architecture).
func UsesContainer(p ProviderName) bool {
	return p == ProviderClaudeCode
}

// NativeProtocol returns the primary wire protocol spoken by each Hive Worker.
// Requests arriving on another protocol are translated via the gateway's Canonical IR.
func (p ProviderName) NativeProtocol() Protocol {
	switch p {
	case ProviderCodex, ProviderGrok:
		return ProtocolResponses
	case ProviderAgy, ProviderGemini:
		return ProtocolChat
	default:
		return ProtocolMessages
	}
}

// EndpointPath returns the canonical HTTP path for a wire protocol.
func (p Protocol) EndpointPath() string {
	switch p {
	case ProtocolResponses:
		return "/v1/responses"
	case ProtocolChat:
		return "/v1/chat/completions"
	default:
		return "/v1/messages"
	}
}

// ProtocolForPath maps a gateway HTTP request path to its wire Protocol.
func ProtocolForPath(path string) Protocol {
	switch strings.TrimSuffix(strings.TrimSpace(path), "/") {
	case "/v1/responses", "/responses", "/v1/responses/compact", "/responses/compact":
		return ProtocolResponses
	case "/v1/chat/completions", "/chat/completions":
		return ProtocolChat
	default:
		return ProtocolMessages
	}
}

// UsageWindow is a normalized rate-limit window reported by any Hive Worker's /_internal/usage.
type UsageWindow struct {
	Name        string   `json:"name"`
	Key         string   `json:"key"`
	Model       string   `json:"model,omitempty"`
	Family      string   `json:"family,omitempty"`
	Pool        string   `json:"pool,omitempty"`
	Models      []string `json:"models,omitempty"`
	Utilization float64  `json:"utilization"` // 0..100
	SpanSeconds int64    `json:"span_seconds,omitempty"`
	ResetsAt    string   `json:"resets_at,omitempty"`
}

// PoolQuota separates the short and long windows of one model pool.
type PoolQuota struct {
	Used5h, Used7d   float64
	Reset5h, Reset7d time.Time
}

// ResolvePool maps a model to the account's reported quota bucket. Some
// Agy plans share Argon with Gemini, others have a dedicated Argon bucket.
func ResolvePool(pool string, quotas map[string]PoolQuota) string {
	if pool == "Gemini 4 Argon" {
		_, dedicated := quotas[pool]
		if _, shared := quotas["Gemini"]; shared && !dedicated {
			return "Gemini"
		}
	}
	return pool
}

const PoolQuotaMetadata = "meta:pool_quota"

// UsageReport is the canonical quota snapshot returned by every Hive Worker's /_internal/usage.
type UsageReport struct {
	UsageScope     string        `json:"usage_scope"` // "full" | "inference_only" | "no_limits"
	Quota5hUsedPct float64       `json:"quota_5h_used_pct"`
	Quota7dUsedPct float64       `json:"quota_7d_used_pct"`
	Reset5hAt      string        `json:"reset_5h_at,omitempty"`
	Reset7dAt      string        `json:"reset_7d_at,omitempty"`
	HasCredits     bool          `json:"has_credits,omitempty"`
	Unlimited      bool          `json:"unlimited,omitempty"`
	CreditsBalance string        `json:"credits_balance,omitempty"`
	PlanType       string        `json:"plan_type,omitempty"`
	Windows        []UsageWindow `json:"windows"`
}

// MessagesRequest is the canonical Anthropic-compatible request passed to a Hive Worker.
type MessagesRequest struct {
	RequestID string          `json:"request_id"`
	SessionID string          `json:"session_id,omitempty"`
	Model     string          `json:"model"`
	Stream    bool            `json:"stream"`
	RawBody   json.RawMessage `json:"raw_body"`
}

// ResponsesRequest is the canonical OpenAI Responses request passed to a Hive Worker.
type ResponsesRequest struct {
	RequestID string          `json:"request_id"`
	SessionID string          `json:"session_id,omitempty"`
	Model     string          `json:"model"`
	Stream    bool            `json:"stream"`
	RawBody   json.RawMessage `json:"raw_body"`
}

// QuotaWindow captures a single rolling or weekly subscription allowance window.
type QuotaWindow struct {
	Name    string        `json:"name"`
	Span    time.Duration `json:"span"`
	UsedPct float64       `json:"used_pct"` // 0..100
	ResetAt time.Time     `json:"reset_at,omitzero"`
	Family  string        `json:"family,omitempty"` // empty = whole account
}

// QuotaSnapshot is returned by ProbeQuota or updated passively from upstream events.
type QuotaSnapshot struct {
	ObservedAt time.Time     `json:"observed_at"`
	Windows    []QuotaWindow `json:"windows"`
}

// EventWriter receives SSE or JSON response chunks from a ProviderDriver.
type EventWriter interface {
	WriteEvent(event string, data []byte) error
	Flush()
}

// ProviderDriver abstracts subscription workers (claude_code, codex, gemini).
type ProviderDriver interface {
	Name() ProviderName
	HandleMessages(ctx context.Context, req *MessagesRequest, w EventWriter) error
	HandleResponses(ctx context.Context, req *ResponsesRequest, w EventWriter) error
	ProbeQuota(ctx context.Context) (*QuotaSnapshot, error)
	HealthCheck(ctx context.Context) error
}

var claudeFamilyRe = regexp.MustCompile(`(?i)(opus|sonnet|haiku|fable|mythos)`)

// ModelFamily normalizes a model ID or alias into its Anthropic limit family.
func ModelFamily(model string) string {
	m := claudeFamilyRe.FindStringSubmatch(strings.TrimSpace(model))
	if m == nil {
		return ""
	}
	return strings.ToLower(m[1])
}
