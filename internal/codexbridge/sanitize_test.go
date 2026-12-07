package codexbridge

import (
	"testing"
)

func TestSanitizeCodexToolsAndCallPairs(t *testing.T) {
	tools := []any{
		map[string]any{"type": "file_search"},
		map[string]any{
			"type": "function",
			"name": "run_sql",
			"parameters": map[string]any{
				"$schema": "https://json-schema.org/draft/2020-12/schema",
				"oneOf":   []any{map[string]any{"type": "object"}},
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
	q := params["properties"].(map[string]any)["query"].(map[string]any)
	if _, has := q["$id"]; has {
		t.Fatal("expected nested $id stripped")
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
		t.Fatalf("expected 3 repaired items (call + synthetic output + user), got %d: %#v", len(repaired), repaired)
	}
	if _, hasID := repaired[2].(map[string]any)["id"]; hasID {
		t.Fatalf("expected rs_ item id stripped for store=false backend, got %#v", repaired[2])
	}
	if repaired[0].(map[string]any)["call_id"] != "call_dangling" {
		t.Fatalf("expected orphan dropped and call_dangling first, got %#v", repaired[0])
	}
	if repaired[1].(map[string]any)["type"] != "function_call_output" || repaired[1].(map[string]any)["call_id"] != "call_dangling" {
		t.Fatalf("expected synthetic output for dangling call, got %#v", repaired[1])
	}
}
