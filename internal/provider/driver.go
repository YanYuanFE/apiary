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
	ProviderGemini     ProviderName = "gemini"
)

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
