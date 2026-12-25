package provider

import (
	"math"
	"regexp"
	"strconv"
	"strings"
)

var (
	schemaDecimalNumberRe = regexp.MustCompile(`^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$`)

	jsonSchemaMaps = map[string]bool{
		"properties": true, "$defs": true, "definitions": true,
		"patternProperties": true, "dependentSchemas": true,
	}
	jsonSchemaOne = map[string]bool{
		"items": true, "additionalProperties": true, "not": true, "if": true,
		"then": true, "else": true, "contains": true, "propertyNames": true,
		"unevaluatedProperties": true, "unevaluatedItems": true, "contentSchema": true,
	}
	jsonSchemaList = map[string]bool{
		"anyOf": true, "oneOf": true, "allOf": true, "prefixItems": true,
	}
	jsonSchemaTypes = map[string]string{
		"string":  "string",
		"integer": "integer",
		"number":  "number",
		"boolean": "boolean",
		"object":  "object",
		"array":   "array",
		"null":    "null",
	}
	// NonNegIntSchemaKeys are JSON Schema keywords requiring non-negative integers
	// that Gemini/Protobuf JSON encoders frequently serialize as strings (e.g. "12").
	NonNegIntSchemaKeys = []string{
		"minLength", "maxLength", "minItems", "maxItems",
		"minProperties", "maxProperties", "minContains", "maxContains",
	}
	// NumberSchemaKeys are JSON Schema keywords requiring finite numbers.
	NumberSchemaKeys = []string{
		"minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf",
	}
)

// NormalizeSchemaType lowercases a known JSON Schema / Gemini OpenAPI type name
// (e.g. "STRING" -> "string", "INTEGER" -> "integer"). Returns ("", false) for unknown values.
func NormalizeSchemaType(raw string) (string, bool) {
	lower, ok := jsonSchemaTypes[strings.ToLower(strings.TrimSpace(raw))]
	return lower, ok
}

// ParseSchemaNonNegIntString parses a plain base-10 non-negative integer string
// (no leading sign) as used by Protobuf JSON int64 fields like "12" or "0".
func ParseSchemaNonNegIntString(raw string) (int64, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.HasPrefix(trimmed, "-") || strings.HasPrefix(trimmed, "+") {
		return 0, false
	}
	n, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// ParseSchemaNumberString parses a finite JSON decimal number string into int64 (when integral)
// or float64. Rejects non-JSON Go syntax such as underscores ("1_000") and hex floats ("0x1p2").
func ParseSchemaNumberString(raw string) (any, bool) {
	trimmed := strings.TrimSpace(raw)
	if !schemaDecimalNumberRe.MatchString(trimmed) {
		return nil, false
	}
	if n, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
		return n, true
	}
	f, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, false
	}
	return f, true
}

// NormalizeJSONSchema recursively normalizes Gemini/Protobuf-shaped JSON Schema nodes
// in place without touching property names or data values (enum/const/default/examples):
//   - Uppercase type names ("STRING", "INTEGER", ["INTEGER", "NULL"]) -> lowercase JSON Schema types
//   - Stringified int64/number bounds ("maxItems": "12", "minLength": "1", "minimum": "0") -> numbers
//
// Returns true if any node was modified.
func NormalizeJSONSchema(v any) bool {
	return normalizeJSONSchemaDepth(v, 0)
}

func normalizeJSONSchemaDepth(v any, depth int) bool {
	if depth > 32 || v == nil {
		return false
	}
	s, ok := v.(map[string]any)
	if !ok {
		return false
	}
	changed := false
	if rawType, hasType := s["type"]; hasType {
		switch t := rawType.(type) {
		case string:
			if lower, ok := NormalizeSchemaType(t); ok && lower != t {
				s["type"] = lower
				changed = true
			}
		case []any:
			for i, el := range t {
				if str, ok := el.(string); ok {
					if lower, ok := NormalizeSchemaType(str); ok && lower != str {
						t[i] = lower
						changed = true
					}
				}
			}
		}
	}
	for _, k := range NonNegIntSchemaKeys {
		raw, exists := s[k]
		if !exists {
			continue
		}
		if str, ok := raw.(string); ok {
			if n, ok := ParseSchemaNonNegIntString(str); ok {
				s[k] = n
				changed = true
			}
		}
	}
	for _, k := range NumberSchemaKeys {
		raw, exists := s[k]
		if !exists {
			continue
		}
		if str, ok := raw.(string); ok {
			if num, ok := ParseSchemaNumberString(str); ok {
				s[k] = num
				changed = true
			}
		}
	}
	for k, child := range s {
		switch {
		case jsonSchemaMaps[k]:
			if m, ok := child.(map[string]any); ok {
				for _, sub := range m {
					if normalizeJSONSchemaDepth(sub, depth+1) {
						changed = true
					}
				}
			}
		case jsonSchemaOne[k]:
			if k == "items" {
				if arr, ok := child.([]any); ok {
					for _, sub := range arr {
						if normalizeJSONSchemaDepth(sub, depth+1) {
							changed = true
						}
					}
					continue
				}
			}
			if normalizeJSONSchemaDepth(child, depth+1) {
				changed = true
			}
		case jsonSchemaList[k]:
			if arr, ok := child.([]any); ok {
				for _, sub := range arr {
					if normalizeJSONSchemaDepth(sub, depth+1) {
						changed = true
					}
				}
			}
		}
	}
	return changed
}

// StripSchemaMetaKeys recursively removes "$schema" and "$id" meta keywords from
// JSON Schema nodes without modifying property definitions or data values named "$schema"/"$id".
// Returns true if any key was removed.
func StripSchemaMetaKeys(v any) bool {
	return stripSchemaMetaKeysDepth(v, 0)
}

func stripSchemaMetaKeysDepth(v any, depth int) bool {
	if depth > 32 || v == nil {
		return false
	}
	s, ok := v.(map[string]any)
	if !ok {
		return false
	}
	changed := false
	if _, ok := s["$schema"]; ok {
		delete(s, "$schema")
		changed = true
	}
	if _, ok := s["$id"]; ok {
		delete(s, "$id")
		changed = true
	}
	for k, child := range s {
		switch {
		case jsonSchemaMaps[k]:
			if m, ok := child.(map[string]any); ok {
				for _, sub := range m {
					if stripSchemaMetaKeysDepth(sub, depth+1) {
						changed = true
					}
				}
			}
		case jsonSchemaOne[k]:
			if k == "items" {
				if arr, ok := child.([]any); ok {
					for _, sub := range arr {
						if stripSchemaMetaKeysDepth(sub, depth+1) {
							changed = true
						}
					}
					continue
				}
			}
			if stripSchemaMetaKeysDepth(child, depth+1) {
				changed = true
			}
		case jsonSchemaList[k]:
			if arr, ok := child.([]any); ok {
				for _, sub := range arr {
					if stripSchemaMetaKeysDepth(sub, depth+1) {
						changed = true
					}
				}
			}
		}
	}
	return changed
}
