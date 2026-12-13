package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/apiary-dev/apiary/internal/provider"
)

func TestTranslateRequestRoundTrips(t *testing.T) {
	// 1. Anthropic Messages -> OpenAI Responses (with system, tools, tool_use, tool_result, effort)
	msgBody := []byte(`{
		"model": "codex/gpt-5.4",
		"system": "Be concise.",
		"stream": false,
		"max_tokens": 2048,
		"thinking": {"type": "adaptive"},
		"output_config": {"effort": "high"},
		"tools": [{"name": "get_weather", "description": "Get weather", "input_schema": {"type": "object", "properties": {"city": {"type": "string"}}}}],
		"messages": [
			{"role": "user", "content": "Weather in Tokyo?"},
			{"role": "assistant", "content": [{"type": "tool_use", "id": "call_1", "name": "get_weather", "input": {"city": "Tokyo"}}]},
			{"role": "user", "content": [{"type": "tool_result", "tool_use_id": "call_1", "content": "Sunny 22C"}]}
		]
	}`)
	out, clientStream, err := TranslateRequestBody(provider.ProtocolMessages, provider.ProtocolResponses, msgBody, "gpt-5.4")
	if err != nil {
		t.Fatalf("Messages->Responses failed: %v", err)
	}
	if clientStream {
		t.Fatal("expected clientStream=false")
	}
	var respReq map[string]any
	if err := json.Unmarshal(out, &respReq); err != nil {
		t.Fatal(err)
	}
	if respReq["model"] != "gpt-5.4" || respReq["instructions"] != "Be concise." || respReq["stream"] != true {
		t.Fatalf("unexpected responses payload: %s", string(out))
	}
	if r, _ := respReq["reasoning"].(map[string]any); r == nil || r["effort"] != "high" {
		t.Fatalf("expected reasoning effort=high, got %v", respReq["reasoning"])
	}
	if inp, _ := respReq["input"].([]any); len(inp) != 3 {
		t.Fatalf("expected 3 input items (msg, function_call, function_call_output), got %d: %s", len(inp), string(out))
	}

	// 2. OpenAI Responses -> OpenAI Chat Completions (for Agy TUI native chat)
	chatOut, _, err := TranslateRequestBody(provider.ProtocolResponses, provider.ProtocolChat, out, "claude-opus-5-5")
	if err != nil {
		t.Fatalf("Responses->Chat failed: %v", err)
	}
	var chatReq map[string]any
	if err := json.Unmarshal(chatOut, &chatReq); err != nil {
		t.Fatal(err)
	}
	if chatReq["model"] != "claude-opus-5-5" || chatReq["reasoning_effort"] != "high" {
		t.Fatalf("unexpected chat payload: %s", string(chatOut))
	}
	if msgs, _ := chatReq["messages"].([]any); len(msgs) != 4 {
		t.Fatalf("expected 4 chat messages (system + user + assistant + tool), got %d: %s", len(msgs), string(chatOut))
	}

	// 3. Same protocol only strips explicit provider prefix without altering native fields.
	sameOut, _, err := TranslateRequestBody(provider.ProtocolResponses, provider.ProtocolResponses, []byte(`{"model":"grok/grok-4.7","input":"hi","x_custom":123}`), "grok-4.7")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(sameOut), `"model":"grok-4.7"`) || !strings.Contains(string(sameOut), `"x_custom":123`) {
		t.Fatalf("same protocol rewrite dropped native field: %s", string(sameOut))
	}
}

func TestTranslateUpstreamResponsesSSEToMessagesAndChat(t *testing.T) {
	sse := strings.Join([]string{
		"event: response.reasoning_summary_text.delta",
		`data: {"type":"response.reasoning_summary_text.delta","delta":"Thinking..."}`,
		"",
		"event: response.output_text.delta",
		`data: {"type":"response.output_text.delta","delta":"Hello "}`,
		"",
		"event: response.output_text.delta",
		`data: {"type":"response.output_text.delta","delta":"world!"}`,
		"",
		"event: response.output_item.added",
		`data: {"type":"response.output_item.added","item":{"type":"function_call","id":"fc_1","call_id":"call_abc","name":"lookup","arguments":""}}`,
		"",
		"event: response.function_call_arguments.delta",
		`data: {"type":"response.function_call_arguments.delta","item_id":"fc_1","delta":"{\"q\":\"go\"}"}`,
		"",
		"event: response.completed",
		`data: {"type":"response.completed","response":{"usage":{"input_tokens":100,"output_tokens":42,"input_tokens_details":{"cached_tokens":20}}}}`,
		"",
		`: apiary-quota {"usage_scope":"full","quota_5h_used_pct":37.5}`,
		"",
	}, "\n")

	// Non-streaming Anthropic Messages target
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(sse)),
	}
	rec := httptest.NewRecorder()
	var gotIn, gotOut, gotCR int64
	var gotQuota float64
	TranslateUpstreamResponse(
		context.Background(),
		provider.ProtocolMessages,
		provider.ProtocolResponses,
		"gpt-5.4",
		false,
		resp,
		rec,
		nil,
		func(inTok, outTok, _, crTok int64) { gotIn, gotOut, gotCR = inTok, outTok, crTok },
		func(rep *provider.UsageReport) { gotQuota = rep.Quota5hUsedPct },
	)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var msg map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &msg); err != nil {
		t.Fatalf("invalid anthropic json: %v body=%s", err, rec.Body.String())
	}
	if msg["stop_reason"] != "tool_use" {
		t.Fatalf("expected stop_reason=tool_use, got %v", msg["stop_reason"])
	}
	if gotIn != 100 || gotOut != 42 || gotCR != 20 || gotQuota != 37.5 {
		t.Fatalf("unexpected callbacks: in=%d out=%d cr=%d quota=%.1f", gotIn, gotOut, gotCR, gotQuota)
	}

	// Streaming Chat Completions target
	resp2 := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(sse)),
	}
	rec2 := httptest.NewRecorder()
	TranslateUpstreamResponse(
		context.Background(),
		provider.ProtocolChat,
		provider.ProtocolResponses,
		"gpt-5.4",
		true,
		resp2,
		rec2,
		nil,
		nil,
		nil,
	)
	body2 := rec2.Body.String()
	if !strings.Contains(body2, `"reasoning_content":"Thinking..."`) ||
		!strings.Contains(body2, `"content":"Hello "`) ||
		!strings.Contains(body2, `"name":"lookup"`) ||
		!strings.Contains(body2, `data: [DONE]`) {
		t.Fatalf("unexpected streaming chat output:\n%s", body2)
	}
}

func TestInferProviderAndModelPool(t *testing.T) {
	cases := []struct {
		in        string
		wantProv  provider.ProviderName
		wantModel string
	}{
		{"codex/gpt-5.4", provider.ProviderCodex, "gpt-5.4"},
		{"grok/grok-4.7", provider.ProviderGrok, "grok-4.7"},
		{"grok-4-fast", provider.ProviderGrok, "grok-4-fast"},
		{"agy/claude-opus-5-5", provider.ProviderAgy, "claude-opus-5-5"},
		{"agy-tui/gemini-4-hydrogen", provider.ProviderAgy, "gemini-4-hydrogen"},
		{"gpt-oss-120b", provider.ProviderAgy, "gpt-oss-120b"},
		{"gemini-4-argon", provider.ProviderAgy, "gemini-4-argon"},
		{"gpt-5.3-codex", provider.ProviderCodex, "gpt-5.3-codex"},
		{"claude-sonnet-5-5", provider.ProviderClaudeCode, "claude-sonnet-5-5"},
	}
	for _, tc := range cases {
		p, m := provider.InferProvider(tc.in)
		if p != tc.wantProv || m != tc.wantModel {
			t.Errorf("InferProvider(%q) = (%q, %q), want (%q, %q)", tc.in, p, m, tc.wantProv, tc.wantModel)
		}
	}
	if got := provider.ModelPool(provider.ProviderAgy, "claude-opus-5-5"); got != "Claude & GPT" {
		t.Fatalf("expected Claude & GPT pool, got %q", got)
	}
	if got := provider.ModelPool(provider.ProviderAgy, "gemini-4-argon"); got != "Gemini 4 Argon" {
		t.Fatalf("expected Gemini 4 Argon pool, got %q", got)
	}
	if got := provider.ModelPool(provider.ProviderAgy, "gemini-4-hydrogen"); got != "Gemini" {
		t.Fatalf("expected Gemini pool, got %q", got)
	}
}

func TestTranslateUpstreamFailureAndSeveredStream(t *testing.T) {
	// 1. Upstream emits response.failed -> non-streaming must NOT return 200; streaming must emit error, not normal stop.
	failedSSE := strings.Join([]string{
		"event: response.output_text.delta",
		`data: {"type":"response.output_text.delta","delta":"partial"}`,
		"",
		"event: response.failed",
		`data: {"type":"response.failed","response":{"status":"failed","error":{"message":"upstream quota exceeded"}}}`,
		"",
	}, "\n")

	recNonStream := httptest.NewRecorder()
	TranslateUpstreamResponse(
		context.Background(),
		provider.ProtocolMessages,
		provider.ProtocolResponses,
		"gpt-5.4",
		false,
		&http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(failedSSE)),
		},
		recNonStream,
		nil, nil, nil,
	)
	if recNonStream.Code != http.StatusBadGateway || !strings.Contains(recNonStream.Body.String(), "upstream quota exceeded") {
		t.Fatalf("expected 502 error on response.failed, got %d %s", recNonStream.Code, recNonStream.Body.String())
	}

	recStream := httptest.NewRecorder()
	TranslateUpstreamResponse(
		context.Background(),
		provider.ProtocolMessages,
		provider.ProtocolResponses,
		"gpt-5.4",
		true,
		&http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(failedSSE)),
		},
		recStream,
		nil, nil, nil,
	)
	if !strings.Contains(recStream.Body.String(), "event: error") || strings.Contains(recStream.Body.String(), "event: message_stop") {
		t.Fatalf("streaming failure must emit error and never message_stop: %s", recStream.Body.String())
	}

	// 2. Severed stream (EOF with no completion event) -> non-streaming must return 502; streaming must NOT emit [DONE].
	severedSSE := "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"cut off\"}\n\n"
	recSevered := httptest.NewRecorder()
	TranslateUpstreamResponse(
		context.Background(),
		provider.ProtocolChat,
		provider.ProtocolResponses,
		"gpt-5.4",
		false,
		&http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(severedSSE)),
		},
		recSevered,
		nil, nil, nil,
	)
	if recSevered.Code != http.StatusBadGateway {
		t.Fatalf("expected 502 on severed non-streaming response, got %d %s", recSevered.Code, recSevered.Body.String())
	}

	recSeveredStream := httptest.NewRecorder()
	TranslateUpstreamResponse(
		context.Background(),
		provider.ProtocolChat,
		provider.ProtocolResponses,
		"gpt-5.4",
		true,
		&http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
			Body:       io.NopCloser(strings.NewReader(severedSSE)),
		},
		recSeveredStream,
		nil, nil, nil,
	)
	if strings.Contains(recSeveredStream.Body.String(), "data: [DONE]") || !strings.Contains(recSeveredStream.Body.String(), "prematurely") {
		t.Fatalf("severed stream must not emit [DONE]: %s", recSeveredStream.Body.String())
	}
}
