package gateway

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestClassifyStreamFailureStatus(t *testing.T) {
	cases := []struct {
		code string
		msg  string
		want int
	}{
		{"invalid_request_error", "Response input messages must contain the word 'json' in some form to use 'text.format' of type 'json_object'.", http.StatusBadRequest},
		{"context_length_exceeded", "Your input exceeds the context window of this model.", http.StatusBadRequest},
		{"server_is_overloaded", "Our servers are currently overloaded. Please try again later.", 529},
		{"rate_limit_exceeded", "Rate limit reached for gpt-6-luna.", http.StatusTooManyRequests},
		{"insufficient_quota", "Insufficient balance for this request.", http.StatusPaymentRequired},
		{"agy_quota_reached", "Individual quota reached.", http.StatusTooManyRequests},
		{"agy_credits_low", "AI credits balance is too low", http.StatusTooManyRequests},
		{"agy_rate_limited", "Try again later", http.StatusTooManyRequests},
		{"internal_error", "unexpected upstream EOF", http.StatusBadGateway},
	}
	for _, tc := range cases {
		if got := classifyStreamFailureStatus(tc.code, tc.msg); got != tc.want {
			t.Errorf("classifyStreamFailureStatus(%q, %q) = %d, want %d", tc.code, tc.msg, got, tc.want)
		}
	}
}

func TestPeekSSEBeforeCommitOverloadedBeforeOutput(t *testing.T) {
	stream := strings.Join([]string{
		"event: response.created",
		`data: {"type":"response.created","response":{"id":"resp_1","status":"in_progress"}}`,
		"",
		"event: response.in_progress",
		`data: {"type":"response.in_progress","response":{"id":"resp_1","status":"in_progress"}}`,
		"",
		"event: response.failed",
		`data: {"type":"response.failed","response":{"id":"resp_1","status":"failed","error":{"code":"server_is_overloaded","message":"Our servers are currently overloaded. Please try again later."}}}`,
		"",
		"",
	}, "\n")

	res := peekSSEBeforeCommit(strings.NewReader(stream))
	if !res.failed {
		t.Fatalf("expected failed=true, got false")
	}
	if res.status != 529 {
		t.Fatalf("status = %d, want 529", res.status)
	}
	if res.errCode != "server_is_overloaded" {
		t.Fatalf("errCode = %q, want server_is_overloaded", res.errCode)
	}
}

func TestPeekSSEBeforeCommitClientBadRequest(t *testing.T) {
	stream := strings.Join([]string{
		"event: response.created",
		`data: {"type":"response.created","response":{"id":"resp_2","status":"in_progress"}}`,
		"",
		"event: response.failed",
		`data: {"type":"response.failed","response":{"id":"resp_2","status":"failed","error":{"code":"invalid_request_error","message":"Response input messages must contain the word 'json' in some form to use 'text.format' of type 'json_object'."}}}`,
		"",
		"",
	}, "\n")

	res := peekSSEBeforeCommit(strings.NewReader(stream))
	if !res.failed {
		t.Fatalf("expected failed=true, got false")
	}
	if res.status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", res.status)
	}
}

func TestPeekSSEBeforeCommitCommitsOnFirstContent(t *testing.T) {
	stream := strings.Join([]string{
		"event: response.created",
		`data: {"type":"response.created","response":{"id":"resp_3","status":"in_progress"}}`,
		"",
		"event: response.output_text.delta",
		`data: {"type":"response.output_text.delta","delta":"Hello"}`,
		"",
		"event: response.completed",
		`data: {"type":"response.completed","response":{"id":"resp_3","status":"completed"}}`,
		"",
		"",
	}, "\n")

	src := strings.NewReader(stream)
	res := peekSSEBeforeCommit(src)
	if res.failed {
		t.Fatalf("expected failed=false on substantive delta, got status=%d msg=%q", res.status, res.errMsg)
	}
	replayed, err := io.ReadAll(io.MultiReader(bytes.NewReader(res.buffered), src))
	if err != nil {
		t.Fatalf("read replayed stream: %v", err)
	}
	if string(replayed) != stream {
		t.Fatalf("replayed stream mismatch:\ngot:  %q\nwant: %q", string(replayed), stream)
	}
}

func TestPeekSSEBeforeCommitOverloadedAfterReasoning(t *testing.T) {
	stream := strings.Join([]string{
		"event: response.created",
		`data: {"type":"response.created","response":{"id":"resp_4","status":"in_progress"}}`,
		"",
		"event: response.output_item.added",
		`data: {"type":"response.output_item.added","item":{"id":"rs_1","type":"reasoning"}}`,
		"",
		"event: response.reasoning_summary_text.delta",
		`data: {"type":"response.reasoning_summary_text.delta","delta":"Thinking about the answer..."}`,
		"",
		"event: response.output_item.done",
		`data: {"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning"}}`,
		"",
		"event: response.failed",
		`data: {"type":"response.failed","response":{"id":"resp_4","status":"failed","error":{"code":"server_is_overloaded","message":"Our servers are currently overloaded. Please try again later."}}}`,
		"",
		"",
	}, "\n")

	res := peekSSEBeforeCommit(strings.NewReader(stream))
	if !res.failed {
		t.Fatalf("expected failed=true when overloaded happens after reasoning with no assistant text")
	}
	if res.status != 529 {
		t.Fatalf("status = %d, want 529", res.status)
	}
}

func TestPeekSSEBeforeCommitIgnoresCodexAndMetadataLeadEvents(t *testing.T) {
	stream := strings.Join([]string{
		"event: codex.rate_limits",
		`data: {"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":87,"window_minutes":10080}}}`,
		"",
		"event: response.metadata",
		`data: {"type":"response.metadata","request_id":"req_1"}`,
		"",
		"event: response.created",
		`data: {"type":"response.created","response":{"id":"resp_5","status":"in_progress"}}`,
		"",
		"event: response.failed",
		`data: {"type":"response.failed","response":{"id":"resp_5","status":"failed","error":{"code":"server_is_overloaded","message":"Our servers are currently overloaded. Please try again later."}}}`,
		"",
		"",
	}, "\n")

	res := peekSSEBeforeCommit(strings.NewReader(stream))
	if !res.failed || res.status != 529 {
		t.Fatalf("expected failed=true status=529 after codex.rate_limits + response.metadata, got failed=%v status=%d", res.failed, res.status)
	}
}
