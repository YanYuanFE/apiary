package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
)

func newTestGeminiGateway(t *testing.T, fwd func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool)) (*http.ServeMux, string) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, filepath.Join(t.TempDir(), "apiary.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	_, rawKey, err := st.CreateGatewayKey(ctx, "gk-gemini-test", "gemini-test", nil, 0, 0)
	if err != nil {
		t.Fatalf("create key: %v", err)
	}

	gw := &Gateway{
		Store:    st,
		Guard:    guard.New(guard.Config{}),
		Strategy: scheduler.StrategyLeastUsed,
		SeatsFunc: func(context.Context) ([]scheduler.Seat, error) {
			return []scheduler.Seat{
				{AccountID: "agy-1", Provider: provider.ProviderAgy, Status: hive.StatusReady, MaxActive: 4, Quota5hUsedPct: 10},
			}, nil
		},
		ModelsFunc: func(context.Context) ([]provider.ModelOption, error) {
			return []provider.ModelOption{
				{ID: "gemini-4-carbon", Name: "Gemini 4 Carbon", Family: "Gemini", Provider: provider.ProviderAgy},
				{ID: "gemini-4-hydrogen", Name: "Gemini 4 Hydrogen", Family: "Gemini", Provider: provider.ProviderAgy},
			}, nil
		},
		Forward: fwd,
	}
	mux := http.NewServeMux()
	gw.Register(mux)
	return mux, rawKey
}

func TestGeminiModelsAndCountTokensAndAuthVariants(t *testing.T) {
	mux, key := newTestGeminiGateway(t, func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
		t.Fatalf("unexpected upstream call: %s", r.URL.Path)
		return 500, false
	})

	// 1. GET /v1beta/models with x-goog-api-key header.
	req := httptest.NewRequest(http.MethodGet, "/v1beta/models", nil)
	req.Header.Set("x-goog-api-key", key)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1beta/models status=%d body=%s", rec.Code, rec.Body.String())
	}
	var listResp struct {
		Models []struct {
			Name                       string   `json:"name"`
			DisplayName                string   `json:"displayName"`
			SupportedGenerationMethods []string `json:"supportedGenerationMethods"`
		} `json:"models"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("decode models: %v", err)
	}
	if len(listResp.Models) != 2 || listResp.Models[0].Name != "models/gemini-4-carbon" {
		t.Fatalf("unexpected models response: %+v", listResp)
	}

	// 2. GET /v1beta/models/{model} with ?key= query param.
	req2 := httptest.NewRequest(http.MethodGet, "/v1beta/models/gemini-4-carbon?key="+key, nil)
	rec2 := httptest.NewRecorder()
	mux.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || !strings.Contains(rec2.Body.String(), `"models/gemini-4-carbon"`) {
		t.Fatalf("GET single model status=%d body=%s", rec2.Code, rec2.Body.String())
	}

	// 3. POST /v1beta/models/gemini-4-carbon:countTokens with generateContentRequest wrapper.
	countBody := `{"generate_content_request":{"contents":[{"role":"user","parts":[{"text":"hello world from gemini cli"}]}]}}`
	req3 := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-carbon:countTokens?key="+key, strings.NewReader(countBody))
	rec3 := httptest.NewRecorder()
	mux.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusOK {
		t.Fatalf("countTokens status=%d body=%s", rec3.Code, rec3.Body.String())
	}
	var ct struct {
		TotalTokens int `json:"totalTokens"`
	}
	if err := json.Unmarshal(rec3.Body.Bytes(), &ct); err != nil || ct.TotalTokens <= 0 {
		t.Fatalf("unexpected countTokens body=%s", rec3.Body.String())
	}
}

func TestGeminiGenerateContentRequestAndResponseParity(t *testing.T) {
	var capturedBody map[string]any
	mux, key := newTestGeminiGateway(t, func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
		if r.URL.Path != "/v1/chat/completions" {
			t.Fatalf("expected /v1/chat/completions, got %s", r.URL.Path)
		}
		_ = json.Unmarshal(body, &capturedBody)

		reply := `{
			"id": "chatcmpl-test-1",
			"model": "gemini-4-carbon",
			"choices": [{
				"index": 0,
				"finish_reason": "tool_calls",
				"message": {
					"role": "assistant",
					"reasoning_content": "Let me look up the weather.",
					"content": "Checking now.",
					"tool_calls": [{
						"id": "call_abc",
						"type": "function",
						"function": {"name": "get_weather", "arguments": "{\"city\":\"Tokyo\"}"}
					}]
				}
			}],
			"usage": {
				"prompt_tokens": 120,
				"completion_tokens": 45,
				"total_tokens": 165,
				"prompt_tokens_details": {"cached_tokens": 60},
				"completion_tokens_details": {"reasoning_tokens": 15}
			}
		}`
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, reply)
		return http.StatusOK, false
	})

	// Snake-case + OpenAPI schema + thinkingConfig + functionResponse under role=model (#650).
	body := `{
		"system_instruction": {"parts": [{"text": "Be concise."}]},
		"contents": [
			{"role": "user", "parts": [{"text": "Weather in Tokyo?"}, {"inline_data": {"mime_type": "image/png", "data": "QUJD"}}]},
			{"role": "model", "parts": [{"function_call": {"name": "get_weather", "args": {"snake_key": "Tokyo"}}}]},
			{"role": "model", "parts": [{"function_response": {"name": "get_weather", "response": {"output": "22C sunny"}}}]}
		],
		"tools": [{
			"function_declarations": [
				{
					"name": "get_weather",
					"description": "Get city weather",
					"parameters": {
						"type": "OBJECT",
						"properties": {
							"city": {"type": "STRING", "nullable": true, "example": "Paris"},
							"type": {"type": "STRING"}
						},
						"required": ["city"]
					}
				},
				{
					"name": "unused_tool",
					"parameters": {"type": "OBJECT"}
				}
			]
		}],
		"tool_config": {
			"function_calling_config": {
				"mode": "ANY",
				"allowed_function_names": ["get_weather"]
			}
		},
		"generation_config": {
			"max_output_tokens": 512,
			"temperature": 0.2,
			"response_mime_type": "application/json",
			"response_schema": {"type": "OBJECT", "properties": {"temp": {"type": "INTEGER"}}},
			"thinking_config": {"thinking_level": "HIGH", "include_thoughts": true}
		}
	}`

	req := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-carbon:generateContent", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Verify translated OpenAI request body.
	if capturedBody["model"] != "gemini-4-carbon" {
		t.Fatalf("model=%v", capturedBody["model"])
	}
	if capturedBody["reasoning_effort"] != "high" {
		t.Fatalf("reasoning_effort=%v, want high", capturedBody["reasoning_effort"])
	}
	tools, _ := capturedBody["tools"].([]any)
	if len(tools) != 1 {
		t.Fatalf("expected allowedFunctionNames to filter to 1 tool, got %d", len(tools))
	}
	fn := tools[0].(map[string]any)["function"].(map[string]any)
	params := fn["parameters"].(map[string]any)
	if params["type"] != "object" {
		t.Fatalf("expected lowercased schema type=object, got %v", params["type"])
	}
	props := params["properties"].(map[string]any)
	cityProp := props["city"].(map[string]any)
	if _, hasExample := cityProp["example"]; hasExample {
		t.Fatalf("expected Gemini example keyword stripped, got %#v", cityProp)
	}
	if _, hasTypeProp := props["type"]; !hasTypeProp {
		t.Fatalf("expected property literally named 'type' preserved, got %#v", props)
	}
	msgs := capturedBody["messages"].([]any)
	// system + user(image+text) + assistant(tool_call) + tool(tool_result)
	if len(msgs) != 4 {
		t.Fatalf("expected 4 OpenAI messages, got %d: %#v", len(msgs), msgs)
	}
	if msgs[3].(map[string]any)["role"] != "tool" || msgs[3].(map[string]any)["content"] != "22C sunny" {
		t.Fatalf("expected tool message from role=model functionResponse, got %#v", msgs[3])
	}
	// Verify caller-owned snake_key inside function_call.args was NOT camelCased.
	tcArgs := msgs[2].(map[string]any)["tool_calls"].([]any)[0].(map[string]any)["function"].(map[string]any)["arguments"].(string)
	if !strings.Contains(tcArgs, `"snake_key"`) {
		t.Fatalf("expected caller-owned args key snake_key preserved, got %s", tcArgs)
	}

	// Verify Gemini response JSON.
	var resp struct {
		ModelVersion  string `json:"modelVersion"`
		ResponseID    string `json:"responseId"`
		UsageMetadata struct {
			PromptTokenCount        int `json:"promptTokenCount"`
			CandidatesTokenCount    int `json:"candidatesTokenCount"`
			TotalTokenCount         int `json:"totalTokenCount"`
			CachedContentTokenCount int `json:"cachedContentTokenCount"`
			ThoughtsTokenCount      int `json:"thoughtsTokenCount"`
		} `json:"usageMetadata"`
		Candidates []struct {
			FinishReason string `json:"finishReason"`
			Content      struct {
				Role  string       `json:"role"`
				Parts []geminiPart `json:"parts"`
			} `json:"content"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode gemini resp: %v", err)
	}
	if resp.ModelVersion != "gemini-4-carbon" || resp.ResponseID != "chatcmpl-test-1" {
		t.Fatalf("unexpected metadata: %+v", resp)
	}
	if resp.UsageMetadata.PromptTokenCount != 120 || resp.UsageMetadata.CandidatesTokenCount != 30 ||
		resp.UsageMetadata.CachedContentTokenCount != 60 || resp.UsageMetadata.ThoughtsTokenCount != 15 {
		t.Fatalf("unexpected usageMetadata: %+v", resp.UsageMetadata)
	}
	if len(resp.Candidates) != 1 || len(resp.Candidates[0].Content.Parts) != 3 {
		t.Fatalf("expected 3 parts (thought + text + functionCall), got %+v", resp.Candidates)
	}
	if !resp.Candidates[0].Content.Parts[0].Thought || resp.Candidates[0].Content.Parts[2].FunctionCall == nil {
		t.Fatalf("unexpected parts: %+v", resp.Candidates[0].Content.Parts)
	}
}

func TestGeminiStreamGenerateContentSSEAndErrorTranslation(t *testing.T) {
	sseReply := strings.Join([]string{
		`data: {"id":"chatcmpl-s1","model":"gemini-4-carbon","choices":[{"index":0,"delta":{"reasoning_content":"Thinking..."}}]}`,
		``,
		`data: {"id":"chatcmpl-s1","model":"gemini-4-carbon","choices":[{"index":0,"delta":{"content":"Hello "}}]}`,
		``,
		`data: {"id":"chatcmpl-s1","model":"gemini-4-carbon","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","function":{"name":"lookup","arguments":"{\"q\":"}}]}}]}`,
		``,
		`data: {"id":"chatcmpl-s1","model":"gemini-4-carbon","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"go\"}"}}]}}]}`,
		``,
		`data: {"id":"chatcmpl-s1","model":"gemini-4-carbon","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":10,"completion_tokens":8,"total_tokens":18}}`,
		``,
		`data: [DONE]`,
		``,
	}, "\n")

	mux, key := newTestGeminiGateway(t, func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, sseReply)
		return http.StatusOK, false
	})

	// 1. SSE mode (?alt=sse) with includeThoughts=false (default) hides thought chunks.
	req := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-carbon:streamGenerateContent?alt=sse",
		bytes.NewBufferString(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`))
	req.Header.Set("x-goog-api-key", key)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("stream status=%d body=%s", rec.Code, rec.Body.String())
	}
	out := rec.Body.String()
	if strings.Contains(out, "Thinking...") {
		t.Fatalf("expected thoughts hidden by default, got: %s", out)
	}
	if !strings.Contains(out, `"text":"Hello "`) || !strings.Contains(out, `"functionCall":{"args":{"q":"go"},"id":"call_1","name":"lookup"}`) || !strings.Contains(out, `"finishReason":"STOP"`) {
		t.Fatalf("unexpected Gemini SSE stream:\n%s", out)
	}

	// 2. Non-SSE mode (no alt=sse) returns a valid JSON array of chunks.
	reqArr := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-carbon:streamGenerateContent",
		bytes.NewBufferString(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`))
	reqArr.Header.Set("x-goog-api-key", key)
	recArr := httptest.NewRecorder()
	mux.ServeHTTP(recArr, reqArr)
	var arr []map[string]any
	if err := json.Unmarshal(recArr.Body.Bytes(), &arr); err != nil || len(arr) < 2 {
		t.Fatalf("expected valid JSON array stream, err=%v body=%s", err, recArr.Body.String())
	}

	// 3. Upstream 403 error translates to Google RPC PERMISSION_DENIED error JSON.
	errMux, errKey := newTestGeminiGateway(t, func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"error":{"type":"permission_error","code":"agy_license_invalid","message":"You do not have a valid license (#3501)"}}`)
		return http.StatusForbidden, false
	})
	reqErr := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-carbon:generateContent",
		bytes.NewBufferString(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`))
	reqErr.Header.Set("x-goog-api-key", errKey)
	recErr := httptest.NewRecorder()
	errMux.ServeHTTP(recErr, reqErr)
	if recErr.Code != http.StatusForbidden {
		t.Fatalf("expected 403, got %d body=%s", recErr.Code, recErr.Body.String())
	}
	if !strings.Contains(recErr.Body.String(), `"status":"PERMISSION_DENIED"`) || !strings.Contains(recErr.Body.String(), `"reason":"agy_license_invalid"`) {
		t.Fatalf("unexpected Gemini error payload: %s", recErr.Body.String())
	}
}

func TestGeminiReviewRegressionsP0AndP1(t *testing.T) {
	// P0 #2: Numeric mid-stream SSE error code must emit Gemini error and NOT emit a trailing fake STOP chunk.
	numErrSSE := "data: {\"error\":{\"code\":503,\"message\":\"backend overloaded\"}}\n\n"
	muxErr, keyErr := newTestGeminiGateway(t, func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, numErrSSE)
		return http.StatusOK, false
	})
	req1 := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-carbon:streamGenerateContent?alt=sse",
		bytes.NewBufferString(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`))
	// Also tests P1 #6: empty Bearer falls back to x-goog-api-key.
	req1.Header.Set("Authorization", "Bearer   ")
	req1.Header.Set("x-goog-api-key", keyErr)
	rec1 := httptest.NewRecorder()
	muxErr.ServeHTTP(rec1, req1)
	if !strings.Contains(rec1.Body.String(), `"status":"UNAVAILABLE"`) || strings.Contains(rec1.Body.String(), `"finishReason":"STOP"`) {
		t.Fatalf("expected error-only SSE without fake STOP, got: %s", rec1.Body.String())
	}

	// P0 #4: JSON fallback when upstream returns application/json on :streamGenerateContent.
	muxJSON, keyJSON := newTestGeminiGateway(t, func(ctx context.Context, seat scheduler.Seat, r *http.Request, body []byte, w http.ResponseWriter) (int, bool) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"id":"chatcmpl-fb","model":"gemini-4-carbon","choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"fallback reply"}}]}`)
		return http.StatusOK, false
	})
	req2 := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-4-carbon:streamGenerateContent?alt=sse",
		bytes.NewBufferString(`{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}`))
	req2.Header.Set("x-goog-api-key", keyJSON)
	rec2 := httptest.NewRecorder()
	muxJSON.ServeHTTP(rec2, req2)
	if !strings.Contains(rec2.Body.String(), `"text":"fallback reply"`) {
		t.Fatalf("expected JSON fallback emitted as Gemini SSE chunk, got: %s", rec2.Body.String())
	}

	// P0 #3: Trailing multimodal user message after role=tool preserves tool call ID extraction for sticky pod routing.
	openAIBody, _, err := geminiToOpenAIChat(geminiCamel([]byte(`{
		"contents": [
			{"role": "model", "parts": [{"function_call": {"id": "call_sticky_1", "name": "read_img", "args": {}}}]},
			{"role": "model", "parts": [{"function_response": {"id": "call_sticky_1", "name": "read_img", "response": {"output": "ok"}, "parts": [{"inline_data": {"mime_type": "application/pdf", "data": "JVBERi0="}}]}}]}
		],
		"generation_config": {"thinking_config": {"thinking_level": "none"}}
	}`)), "gemini-4-carbon", false)
	if err != nil {
		t.Fatalf("geminiToOpenAIChat: %v", err)
	}
	ids := extractIncomingToolUseIDs(openAIBody)
	if len(ids) != 1 || ids[0] != "call_sticky_1" {
		t.Fatalf("expected sticky tool call id call_sticky_1 preserved, got %v", ids)
	}
	// P1 #1 & P1 #2: PDF inlineData uses type="file" (not image_url), and thinking_level="none" omits reasoning_effort.
	if strings.Contains(string(openAIBody), `"image_url"`) || !strings.Contains(string(openAIBody), `"type":"file"`) {
		t.Fatalf("expected PDF inlineData mapped to file part, got: %s", string(openAIBody))
	}
	if strings.Contains(string(openAIBody), `"reasoning_effort"`) {
		t.Fatalf("expected thinking_level=none to omit reasoning_effort, got: %s", string(openAIBody))
	}
}
