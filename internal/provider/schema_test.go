package provider

import (
	"testing"
)

func TestNormalizeJSONSchema(t *testing.T) {
	schema := map[string]any{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"type":    "OBJECT",
		"properties": map[string]any{
			"steps": map[string]any{
				"type":     "ARRAY",
				"maxItems": "12",
				"minItems": "0",
				"items": map[string]any{
					"type": "OBJECT",
					"$id":  "step-item",
					"properties": map[string]any{
						"type":     map[string]any{"type": "STRING", "enum": []any{"STRING", "INTEGER"}, "default": "12"},
						"maxItems": map[string]any{"type": "INTEGER", "minimum": "1", "maximum": "99.5"},
					},
				},
			},
			"nullableCount": map[string]any{
				"type":      []any{"INTEGER", "NULL"},
				"minLength": "1",
				"maxLength": "-5", // invalid negative bound must stay untouched by conservative normalizer
			},
			"union": map[string]any{
				"anyOf": []any{
					map[string]any{"type": "BOOLEAN"},
					map[string]any{"type": "NUMBER", "multipleOf": "0.5"},
				},
			},
		},
	}

	if !NormalizeJSONSchema(schema) {
		t.Fatal("expected NormalizeJSONSchema to report changes")
	}
	if NormalizeJSONSchema(schema) {
		t.Fatal("expected NormalizeJSONSchema to be idempotent on second pass")
	}

	if schema["type"] != "object" {
		t.Fatalf("root type=%#v, want object", schema["type"])
	}
	props := schema["properties"].(map[string]any)
	steps := props["steps"].(map[string]any)
	if steps["type"] != "array" || steps["maxItems"] != int64(12) || steps["minItems"] != int64(0) {
		t.Fatalf("unexpected steps schema: %#v", steps)
	}
	itemProps := steps["items"].(map[string]any)["properties"].(map[string]any)
	typeProp := itemProps["type"].(map[string]any)
	if typeProp["type"] != "string" {
		t.Fatalf("property named 'type' inner type=%#v, want string", typeProp["type"])
	}
	if enumVals := typeProp["enum"].([]any); enumVals[0] != "STRING" || enumVals[1] != "INTEGER" {
		t.Fatalf("enum data must not be lowercased: %#v", enumVals)
	}
	if typeProp["default"] != "12" {
		t.Fatalf("default data must not be coerced: %#v", typeProp["default"])
	}
	maxItemsProp := itemProps["maxItems"].(map[string]any)
	if maxItemsProp["type"] != "integer" || maxItemsProp["minimum"] != int64(1) || maxItemsProp["maximum"] != float64(99.5) {
		t.Fatalf("unexpected maxItemsProp: %#v", maxItemsProp)
	}
	nc := props["nullableCount"].(map[string]any)
	if ct := nc["type"].([]any); ct[0] != "integer" || ct[1] != "null" {
		t.Fatalf("unexpected type array: %#v", ct)
	}
	if nc["minLength"] != int64(1) || nc["maxLength"] != "-5" {
		t.Fatalf("unexpected nullableCount bounds: %#v", nc)
	}
	union := props["union"].(map[string]any)["anyOf"].([]any)
	if union[0].(map[string]any)["type"] != "boolean" {
		t.Fatalf("unexpected anyOf[0]: %#v", union[0])
	}
	if union[1].(map[string]any)["type"] != "number" || union[1].(map[string]any)["multipleOf"] != float64(0.5) {
		t.Fatalf("unexpected anyOf[1]: %#v", union[1])
	}

	if !StripSchemaMetaKeys(schema) {
		t.Fatal("expected StripSchemaMetaKeys to remove $schema/$id")
	}
	if _, has := schema["$schema"]; has {
		t.Fatal("expected $schema removed")
	}
	if _, has := steps["items"].(map[string]any)["$id"]; has {
		t.Fatal("expected nested $id removed")
	}
	if StripSchemaMetaKeys(schema) {
		t.Fatal("expected StripSchemaMetaKeys to be idempotent")
	}
}

func TestSchemaEdgeCases_TupleItemsMetaPropertyNamesAndNonJSONNumbers(t *testing.T) {
	// 1. Draft-07 tuple items array must be normalized and stripped safely.
	// 2. Properties literally named "$schema"/"$id" and default/const objects holding them must be preserved.
	// 3. Go-only float syntax ("1_000", "0x1p2") must NOT be coerced as JSON numbers.
	schema := map[string]any{
		"$schema": "https://json-schema.org/draft/2020-12/schema",
		"type":    "OBJECT",
		"properties": map[string]any{
			"$schema": map[string]any{"type": "STRING", "$id": "drop-me"},
			"$id":     map[string]any{"type": "INTEGER"},
			"tuple": map[string]any{
				"type": "ARRAY",
				"items": []any{
					map[string]any{"type": "STRING", "$id": "tuple-0"},
					map[string]any{"type": "INTEGER", "minimum": "1_000", "maximum": "0x1p2"},
				},
			},
			"metaData": map[string]any{
				"type":    "OBJECT",
				"default": map[string]any{"$schema": "keep-data", "$id": "keep-id"},
			},
		},
	}

	if !NormalizeJSONSchema(schema) {
		t.Fatal("expected NormalizeJSONSchema changes")
	}
	if !StripSchemaMetaKeys(schema) {
		t.Fatal("expected StripSchemaMetaKeys changes")
	}

	if _, has := schema["$schema"]; has {
		t.Fatal("expected root $schema removed")
	}
	props := schema["properties"].(map[string]any)
	schemaProp, ok := props["$schema"].(map[string]any)
	if !ok || schemaProp["type"] != "string" {
		t.Fatalf("property named '$schema' must be preserved and normalized, got %#v", props["$schema"])
	}
	if _, has := schemaProp["$id"]; has {
		t.Fatal("expected $id meta keyword inside '$schema' property schema removed")
	}
	if idProp, ok := props["$id"].(map[string]any); !ok || idProp["type"] != "integer" {
		t.Fatalf("property named '$id' must be preserved and normalized, got %#v", props["$id"])
	}
	tupleItems := props["tuple"].(map[string]any)["items"].([]any)
	if tupleItems[0].(map[string]any)["type"] != "string" {
		t.Fatalf("expected tuple items[0] normalized, got %#v", tupleItems[0])
	}
	if _, has := tupleItems[0].(map[string]any)["$id"]; has {
		t.Fatal("expected $id inside tuple items[0] removed")
	}
	t1 := tupleItems[1].(map[string]any)
	if t1["type"] != "integer" || t1["minimum"] != "1_000" || t1["maximum"] != "0x1p2" {
		t.Fatalf("Go-specific numeric literals must not be coerced, got %#v", t1)
	}
	def := props["metaData"].(map[string]any)["default"].(map[string]any)
	if def["$schema"] != "keep-data" || def["$id"] != "keep-id" {
		t.Fatalf("default data keys named $schema/$id must not be stripped, got %#v", def)
	}
}
