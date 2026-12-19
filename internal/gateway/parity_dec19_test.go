package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

func TestMessagesDeltaPromptCountReplacesStartEstimate(t *testing.T) {
	rec := httptest.NewRecorder()
	c := newIRCollector(provider.ProtocolChat, "claude-sonnet-4-5", true, rec)
	feedSSEEvent(provider.ProtocolMessages, "message_start", []byte(`{"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":189513,"output_tokens":1}}}`), c)
	feedSSEEvent(provider.ProtocolMessages, "content_block_start", []byte(`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`), c)
	feedSSEEvent(provider.ProtocolMessages, "content_block_delta", []byte(`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}`), c)
	feedSSEEvent(provider.ProtocolMessages, "message_delta", []byte(`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"input_tokens":0,"cache_read_input_tokens":198996,"cache_creation_input_tokens":0,"output_tokens":12}}`), c)
	feedSSEEvent(provider.ProtocolMessages, "message_stop", []byte(`{"type":"message_stop"}`), c)
	c.finish()

	if c.usage.InputTokens != 0 || c.usage.CacheReadTokens != 198996 || c.usage.OutputTokens != 12 {
		t.Fatalf("expected message_delta to replace message_start estimate (in=0, cr=198996, out=12), got %+v", c.usage)
	}

	// Output-only message_delta must NOT clobber message_start input_tokens.
	rec2 := httptest.NewRecorder()
	c2 := newIRCollector(provider.ProtocolChat, "claude-sonnet-4-5", true, rec2)
	feedSSEEvent(provider.ProtocolMessages, "message_start", []byte(`{"type":"message_start","message":{"id":"msg_2","usage":{"input_tokens":500,"cache_read_input_tokens":100,"output_tokens":1}}}`), c2)
	feedSSEEvent(provider.ProtocolMessages, "message_delta", []byte(`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":42}}`), c2)
	c2.finish()
	if c2.usage.InputTokens != 500 || c2.usage.CacheReadTokens != 100 || c2.usage.OutputTokens != 42 {
		t.Fatalf("output-only delta clobbered prompt tokens: %+v", c2.usage)
	}
}

func TestTruncatedResponsesDropsIncompleteCustomToolCall(t *testing.T) {
	rec := httptest.NewRecorder()
	c := newIRCollector(provider.ProtocolResponses, "gpt-5", false, rec)
	c.tools = map[string]responseTool{
		"apply_patch": {name: "apply_patch", kind: "custom"},
	}
	// Completed earlier custom tool call stays; truncated trailing custom tool call is dropped.
	c.onToolCall("tc_0", "call_done", "apply_patch", `{"input":"*** Begin Patch\n*** End Patch"}`)
	c.endItem(c.toolByKey["tc_0"].item)
	c.onToolCall("tc_1", "call_cut", "apply_patch", `{"input":"*** Begin Patch\ntruncated`)
	c.stopReason = "length"
	c.finish()

	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v (body=%s)", err, rec.Body.String())
	}
	if resp["status"] != "incomplete" {
		t.Fatalf("expected status=incomplete, got %v", resp["status"])
	}
	output, _ := resp["output"].([]any)
	if len(output) != 1 {
		t.Fatalf("expected only 1 completed custom_tool_call in output, got %d: %s", len(output), rec.Body.String())
	}
	if item, _ := output[0].(map[string]any); item["call_id"] != "call_done" {
		t.Fatalf("unexpected surviving output item: %+v", item)
	}
}

func TestWithCarriedWaitAndPolicyRefusals(t *testing.T) {
	// ChatGPT server_is_overloaded embedded retry-after-ms / retry-after headers (#9332).
	overloadBody := []byte(`{"error":{"code":"server_is_overloaded","message":"overloaded","headers":{"retry-after":"371","retry-after-ms":"371000"}}}`)
	hdr := provider.WithCarriedWait(http.Header{}, overloadBody)
	errHdrs := provider.ResponseErrorHeaders(hdr)
	if wait := provider.ParseRetryAfter(errHdrs, time.Now()); wait != 371*time.Second {
		t.Fatalf("expected 371s carried wait, got %v (hdrs=%v)", wait, errHdrs)
	}
	se := provider.DecodeStreamError(overloadBody)
	if se.RetryAfter != "371" || se.RetryAfterMs != "371000" {
		t.Fatalf("DecodeStreamError missed carried wait headers: %+v", se)
	}

	// Flagged invalid_prompt stays code="invalid_prompt" with 400 and IsPolicyRefusal=true (#10412).
	ipBody := []byte(`{"type":"error","status":400,"error":{"code":"invalid_prompt","message":"Invalid prompt: your prompt was flagged as potentially violating our usage policy."}}`)
	ipErr := provider.DecodeStreamError(ipBody)
	if ipErr.Status != 400 || ipErr.Code != "invalid_prompt" || !provider.IsPolicyRefusal(ipErr.Code, ipErr.Type, ipErr.Message) {
		t.Fatalf("unexpected invalid_prompt decode: %+v", ipErr)
	}

	// Anthropic safeguards text upgrades even a 502 wrapper to non-retryable 400 safeguards (#10216).
	sgBody := []byte(`{"error":{"type":"api_error","code":"upstream_error","message":"Anthropic safeguards flagged this message (https://www.anthropic.com/legal/aup)"}}`)
	sgErr := provider.DecodeStreamError(sgBody)
	if sgErr.Status != 400 || sgErr.Code != "safeguards" || !provider.IsPolicyRefusal(sgErr.Code, sgErr.Type, sgErr.Message) {
		t.Fatalf("unexpected safeguards decode: %+v", sgErr)
	}
	var buf bytes.Buffer
	rec := httptest.NewRecorder()
	sgErr.WriteHTTP(rec)
	buf.Write(rec.Body.Bytes())
	if rec.Code != 400 || !strings.Contains(buf.String(), `"safeguards"`) {
		t.Fatalf("unexpected WriteHTTP for safeguards: %d %s", rec.Code, buf.String())
	}
}
