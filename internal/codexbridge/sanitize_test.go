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

func TestSanitizeCodexGeminiToolSchemasAndCommonParams(t *testing.T) {
	h := &WorkerHandler{modelsFetched: time.Now()}
	h.basePrompts = map[string]string{"gpt-6-luna": "base"}

	// Real-world failing shapes from production logs:
	// - uppercase Gemini schema types ("OBJECT", "INTEGER", "STRING", ["STRING", "NULL"])
	// - protobuf-stringified int64/number bounds ("maxItems": "12", "minLength": "1", "minimum": "0")
	// - property literally named "type" or "maxItems", and enum ["STRING"] must NOT be mangled
	// - empty tool_choice: {} -> "auto"
	// - uppercase reasoning.effort: "MINIMAL" -> "minimal"
	// - stream_options.include_usage stripped while native include_obfuscation is kept
	raw := `{
		"model": "gpt-6-luna",
		"input": "plan",
		"stream": true,
		"stream_options": {"include_usage": true, "include_obfuscation": false},
		"tool_choice": {},
		"reasoning": {"effort": "MINIMAL"},
		"tools": [
			{
				"type": "function",
				"name": "update_steps",
				"parameters": {
					"type": "OBJECT",
					"properties": {
						"steps": {
							"type": "ARRAY",
							"maxItems": "12",
							"items": {
								"type": "OBJECT",
								"properties": {
									"type": {"type": "STRING", "enum": ["STRING", "INTEGER"], "default": "12"},
									"maxItems": {"type": "INTEGER", "minimum": "1"}
								}
							}
						},
						"count": {"type": ["INTEGER", "NULL"], "minLength": "1"}
					}
				}
			}
		]
	}`

	body, _, _, err := h.prepareResponsesBody(t.Context(), []byte(raw))
	if err != nil {
		t.Fatalf("prepareResponsesBody: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got["tool_choice"] != "auto" {
		t.Fatalf("expected empty tool_choice {} -> auto, got %#v", got["tool_choice"])
	}
	reasoning, _ := got["reasoning"].(map[string]any)
	if reasoning["effort"] != "minimal" {
		t.Fatalf("expected MINIMAL -> minimal, got %#v", reasoning["effort"])
	}
	so, _ := got["stream_options"].(map[string]any)
	if _, hasUsage := so["include_usage"]; hasUsage {
		t.Fatalf("expected stream_options.include_usage stripped, got %#v", so)
	}
	if so["include_obfuscation"] != false {
		t.Fatalf("expected native stream_options.include_obfuscation preserved, got %#v", so)
	}

	tools, _ := got["tools"].([]any)
	fn, _ := tools[0].(map[string]any)
	params, _ := fn["parameters"].(map[string]any)
	props, _ := params["properties"].(map[string]any)
	steps, _ := props["steps"].(map[string]any)
	if steps["type"] != "array" {
		t.Fatalf("expected ARRAY -> array, got %#v", steps["type"])
	}
	if steps["maxItems"] != float64(12) {
		t.Fatalf("expected maxItems \"12\" -> 12, got %T %#v", steps["maxItems"], steps["maxItems"])
	}
	items, _ := steps["items"].(map[string]any)
	if items["type"] != "object" {
		t.Fatalf("expected items OBJECT -> object, got %#v", items["type"])
	}
	itemProps, _ := items["properties"].(map[string]any)
	typeProp, _ := itemProps["type"].(map[string]any)
	if typeProp["type"] != "string" {
		t.Fatalf("expected property named 'type' to keep its name and normalize inner type -> string, got %#v", typeProp)
	}
	if enumVals, ok := typeProp["enum"].([]any); !ok || len(enumVals) != 2 || enumVals[0] != "STRING" || enumVals[1] != "INTEGER" {
		t.Fatalf("enum values must not be lowercased, got %#v", typeProp["enum"])
	}
	if typeProp["default"] != "12" {
		t.Fatalf("default string value must not be coerced, got %#v", typeProp["default"])
	}
	maxItemsProp, _ := itemProps["maxItems"].(map[string]any)
	if maxItemsProp["type"] != "integer" || maxItemsProp["minimum"] != float64(1) {
		t.Fatalf("expected property named 'maxItems' normalized properly, got %#v", maxItemsProp)
	}
	countProp, _ := props["count"].(map[string]any)
	if countProp["minLength"] != float64(1) {
		t.Fatalf("expected minLength \"1\" -> 1, got %#v", countProp["minLength"])
	}
	if ct, ok := countProp["type"].([]any); !ok || len(ct) != 2 || ct[0] != "integer" || ct[1] != "null" {
		t.Fatalf("expected type array lowercased, got %#v", countProp["type"])
	}

	// stream_options containing ONLY include_usage must be deleted entirely.
	onlyUsage := `{"model":"gpt-6-luna","input":"hi","stream":true,"stream_options":{"include_usage":true},"tool_choice":{"name":"read_file"}}`
	body2, _, _, err := h.prepareResponsesBody(t.Context(), []byte(onlyUsage))
	if err != nil {
		t.Fatalf("prepare onlyUsage: %v", err)
	}
	var got2 map[string]any
	_ = json.Unmarshal(body2, &got2)
	if _, hasSO := got2["stream_options"]; hasSO {
		t.Fatalf("expected empty stream_options removed after stripping include_usage, got %#v", got2["stream_options"])
	}
	tc2, _ := got2["tool_choice"].(map[string]any)
	if tc2["type"] != "function" || tc2["name"] != "read_file" {
		t.Fatalf("expected named tool_choice missing type repaired to function, got %#v", got2["tool_choice"])
	}
}

func TestSanitizeToolsPreservesCollaborationNamespace(t *testing.T) {
	tools := []any{
		map[string]any{
			"type": "namespace",
			"name": "collaboration",
			"tools": []any{
				map[string]any{
					"type": "function",
					"name": "followup_task",
					"parameters": map[string]any{
						"$schema": "http://json-schema.org/draft-07/schema#",
						"type":    "object",
						"not":     map[string]any{"required": []any{"forbidden"}},
						"properties": map[string]any{
							"target":  map[string]any{"type": "string"},
							"message": map[string]any{"type": "string", "encrypted": true},
						},
					},
				},
			},
		},
	}
	cleaned := sanitizeCodexTools(tools)
	ns := cleaned[0].(map[string]any)
	nested := ns["tools"].([]any)
	fn := nested[0].(map[string]any)
	if fn["strict"] != false {
		t.Fatalf("expected missing strict defaulted to false, got %v", fn["strict"])
	}
	params := fn["parameters"].(map[string]any)
	if params["$schema"] != "http://json-schema.org/draft-07/schema#" {
		t.Fatalf("collaboration.followup_task $schema must be preserved verbatim, got %#v", params)
	}
	if _, hasNot := params["not"]; !hasNot {
		t.Fatalf("collaboration.followup_task schema keywords must not be mutated, got %#v", params)
	}
}
