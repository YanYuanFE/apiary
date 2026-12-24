package codexbridge

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSanitizeCodexToolsAndCallPairs(t *testing.T) {
	tools := []any{
		map[string]any{"type": "file_search"},
		map[string]any{
			"type": "function",
			"name": "run_sql",
			"parameters": map[string]any{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"oneOf": []any{
					map[string]any{
						"type": "object",
						"properties": map[string]any{
							"branch_param": map[string]any{"type": "integer"},
						},
					},
				},
				"allOf": []any{
					map[string]any{
						"type": "object",
						"properties": map[string]any{
							"shared_id": map[string]any{"type": "string"},
						},
						"required": []any{"shared_id"},
						"anyOf": []any{
							map[string]any{
								"type": "object",
								"properties": map[string]any{
									"nested_opt": map[string]any{"type": "boolean"},
								},
							},
						},
					},
				},
				"properties": map[string]any{
					"query": map[string]any{"type": "string", "$id": "q"},
				},
			},
		},
	}
	cleaned := sanitizeCodexTools(tools)
	if len(cleaned) != 1 {
		t.Fatalf("expected 1 function tool after filtering file_search, got %d", len(cleaned))
	}
	params := cleaned[0].(map[string]any)["parameters"].(map[string]any)
	if params["type"] != "object" {
		t.Fatalf("expected type=object, got %v", params["type"])
	}
	if _, has := params["$schema"]; has {
		t.Fatal("expected $schema stripped")
	}
	if _, has := params["oneOf"]; has {
		t.Fatal("expected top-level oneOf stripped")
	}
	if _, has := params["allOf"]; has {
		t.Fatal("expected top-level allOf stripped")
	}
	props := params["properties"].(map[string]any)
	q := props["query"].(map[string]any)
	if _, has := q["$id"]; has {
		t.Fatal("expected nested $id stripped")
	}
	if _, has := props["branch_param"]; !has {
		t.Fatalf("expected oneOf branch property preserved, got %#v", props)
	}
	if _, has := props["shared_id"]; !has {
		t.Fatalf("expected allOf branch property preserved, got %#v", props)
	}
	if _, has := props["nested_opt"]; !has {
		t.Fatalf("expected nested allOf->anyOf branch property preserved, got %#v", props)
	}
	if req, ok := params["required"].([]any); !ok || len(req) != 1 || req[0] != "shared_id" {
		t.Fatalf("expected allOf required preserved, got %#v", params["required"])
	}

	// Repair orphaned function_call_output, dangling function_call, item_reference and rs_/msg_ IDs.
	items := []any{
		map[string]any{"type": "item_reference", "id": "rs_ref_1"},
		map[string]any{"type": "function_call_output", "call_id": "orphan_1", "output": "stale"},
		map[string]any{"type": "function_call", "id": "fc_123", "call_id": "call_dangling", "name": "ls"},
		map[string]any{"type": "message", "id": "rs_chatcmpl-abc_0", "role": "user", "content": "continue"},
	}
	repaired := sanitizeCodexInputCalls(items)
	if len(repaired) != 3 {
		t.Fatalf("expected orphan note, call and user message, got %d: %#v", len(repaired), repaired)
	}
	if _, hasID := repaired[2].(map[string]any)["id"]; hasID {
		t.Fatalf("expected rs_ item id stripped for store=false backend, got %#v", repaired[2])
	}
	if repaired[0].(map[string]any)["content"] != "[Previous tool result; call_id=orphan_1]: stale" || repaired[1].(map[string]any)["call_id"] != "call_dangling" {
		t.Fatalf("lost a historical result or changed the pending call: %v", repaired)
	}
}

func TestStandaloneOutputKeptOnCodex(t *testing.T) {
	h := &WorkerHandler{modelsFetched: time.Now()}
	for _, typ := range []string{"function_call_output", "custom_tool_call_output"} {
		for _, id := range []string{"", `,"call_id":""`} {
			req := fmt.Sprintf(`{"model":"gpt-5","input":[{"id":"fc_notification","type":%q,"name":"send_message_to_thread","namespace":"codex_app","output":"native notice"%s}]}`, typ, id)
			body, _, _, err := h.prepareResponsesBody(t.Context(), []byte(req))
			var got, want struct{ Input []any }
			if err != nil || json.Unmarshal([]byte(req), &want) != nil || json.Unmarshal(body, &got) != nil || !reflect.DeepEqual(got, want) {
				t.Fatal(string(body), err)
			}
		}
	}
}

func TestSanitizeCodexTextFormatStrict(t *testing.T) {
	h := &WorkerHandler{modelsFetched: time.Now()}
	h.basePrompts = map[string]string{"gpt-6-luna": "base"}

	// Real-world failing schema: nested object property missing from required.
	missingRequired := `{"type":"object","additionalProperties":false,"required":["analyses"],"properties":{"analyses":{"type":"array","items":{"type":"object","additionalProperties":false,"required":["analysis"],"properties":{"analysis":{"type":"object","additionalProperties":false,"required":["entities"],"properties":{"entities":{"type":"array","items":{"type":"object","additionalProperties":false,"required":["name"],"properties":{"name":{"type":"string"},"recommendationScore":{"type":"number"}}}}}}}}}}}`
	for _, strictField := range []string{"", `,"strict":true`} {
		req := fmt.Sprintf(`{"model":"gpt-6-luna","input":"analyze","text":{"format":{"type":"json_schema","name":"geo_answer_analysis_batch"%s,"schema":%s}}}`, strictField, missingRequired)
		body, _, _, err := h.prepareResponsesBody(t.Context(), []byte(req))
		if err != nil {
			t.Fatalf("prepare (%s): %v", strictField, err)
		}
		var out struct {
			Text struct {
				Format struct {
					Type   string `json:"type"`
					Name   string `json:"name"`
					Strict *bool  `json:"strict"`
				} `json:"format"`
			} `json:"text"`
		}
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if out.Text.Format.Type != "json_schema" || out.Text.Format.Strict == nil || *out.Text.Format.Strict {
			t.Fatalf("strictField=%q: expected strict=false downgrade, got %+v (body=%s)", strictField, out.Text.Format, string(body))
		}
	}

	// Valid strict schema using oneOf should stay strict and rewrite oneOf -> anyOf.
	oneOfSchema := `{"type":"object","additionalProperties":false,"required":["val"],"properties":{"val":{"oneOf":[{"type":"string"},{"type":"number"}]}}}`
	reqOneOf := fmt.Sprintf(`{"model":"gpt-6-luna","input":"analyze","text":{"format":{"type":"json_schema","name":"ok_schema","strict":true,"schema":%s}}}`, oneOfSchema)
	bodyOneOf, _, _, err := h.prepareResponsesBody(t.Context(), []byte(reqOneOf))
	if err != nil {
		t.Fatalf("prepare oneOf: %v", err)
	}
	if !strings.Contains(string(bodyOneOf), `"strict":true`) || !strings.Contains(string(bodyOneOf), `"anyOf"`) || strings.Contains(string(bodyOneOf), `"oneOf"`) {
		t.Fatalf("expected strict=true with oneOf->anyOf rewrite, got %s", string(bodyOneOf))
	}
}

func TestSanitizeCodexTextFormatNullSchemaAndJSONObjectPrompt(t *testing.T) {
	h := &WorkerHandler{modelsFetched: time.Now()}
	h.basePrompts = map[string]string{"gpt-6-luna": "base"}

	// 1. json_schema with schema:null must downgrade to json_object AND ensure input mentions "json".
	reqNull := `{"model":"gpt-6-luna","input":"analyze this","text":{"format":{"type":"json_schema","name":"resp","schema":null}}}`
	bodyNull, _, _, err := h.prepareResponsesBody(t.Context(), []byte(reqNull))
	if err != nil {
		t.Fatalf("prepare null schema: %v", err)
	}
	if strings.Contains(string(bodyNull), `"schema":null`) || !strings.Contains(string(bodyNull), `"type":"json_object"`) {
		t.Fatalf("expected json_object downgrade without schema:null, got %s", string(bodyNull))
	}
	if !strings.Contains(strings.ToLower(string(bodyNull)), "respond with a single json object") {
		t.Fatalf("expected developer json instruction injected into input, got %s", string(bodyNull))
	}

	// 2. json_object whose input already mentions JSON must NOT duplicate a developer instruction.
	reqWithJSON := `{"model":"gpt-6-luna","input":"Return valid JSON for this item","text":{"format":{"type":"json_object"}}}`
	bodyWithJSON, _, _, err := h.prepareResponsesBody(t.Context(), []byte(reqWithJSON))
	if err != nil {
		t.Fatalf("prepare json_object with json word: %v", err)
	}
	if strings.Contains(strings.ToLower(string(bodyWithJSON)), "respond with a single json object") {
		t.Fatalf("expected no duplicate json instruction when input already mentions json, got %s", string(bodyWithJSON))
	}
}
