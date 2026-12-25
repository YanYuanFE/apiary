package codexbridge

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"slices"
	"strings"

	"github.com/apiary-dev/apiary/internal/provider"
)

// Validate the complete tree before committing oneOf substitutions. A
// property literally called "oneOf" is data and must keep its name.
func codexCheckStrictSchema(root map[string]any) (bool, []map[string]any) {
	if root == nil || root["type"] != "object" {
		return false, nil
	}
	var unions []map[string]any
	var valid func(any) bool
	valid = func(raw any) bool {
		s, ok := raw.(map[string]any)
		if !ok {
			return false
		}
		for k := range s {
			switch k {
			case "type", "properties", "required", "additionalProperties", "items", "anyOf", "oneOf", "$ref", "$defs", "definitions", "enum", "const", "description", "title", "default", "pattern", "format", "minLength", "maxLength", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf", "minItems", "maxItems", "$schema", "$id", "$comment", "examples":
			default:
				return false
			}
		}
		kind := s["type"]
		kinds, _ := kind.([]any)
		if pattern, ok := s["pattern"].(string); ok {
			for _, v := range []string{"(?=", "(?!", "(?<=", "(?<!"} {
				if strings.Contains(pattern, v) {
					return false
				}
			}
		}
		union, hasUnion := s["anyOf"]
		if one, exists := s["oneOf"]; exists {
			if hasUnion {
				return false
			}
			union, hasUnion = one, true
			unions = append(unions, s)
		}
		if kind == nil && !hasUnion && s["$ref"] == nil && s["enum"] == nil {
			return false
		}
		if hasUnion {
			options, _ := union.([]any)
			if len(options) == 0 {
				return false
			}
			for _, opt := range options {
				if !valid(opt) {
					return false
				}
			}
		}
		if kind == "object" || slices.Contains(kinds, any("object")) {
			props, ok := s["properties"].(map[string]any)
			if !ok || s["additionalProperties"] != false {
				return false
			}
			required := map[string]bool{}
			list, _ := s["required"].([]any)
			for _, name := range list {
				if str, ok := name.(string); ok {
					required[str] = true
				}
			}
			for name, prop := range props {
				if !required[name] || !valid(prop) {
					return false
				}
			}
		} else if _, has := s["additionalProperties"]; has {
			return false
		}
		if (kind == "array" || slices.Contains(kinds, any("array"))) && !valid(s["items"]) {
			return false
		}
		for _, name := range []string{"$defs", "definitions"} {
			if raw, ok := s[name]; ok {
				defs, ok := raw.(map[string]any)
				if !ok {
					return false
				}
				for _, v := range defs {
					if !valid(v) {
						return false
					}
				}
			}
		}
		return true
	}
	if !valid(root) {
		return false, nil
	}
	return true, unions
}

func codexStrict(fn map[string]any, params map[string]any) {
	if fn["strict"] != true {
		fn["strict"] = false
		return
	}
	ok, unions := codexCheckStrictSchema(params)
	if !ok {
		fn["strict"] = false
		return
	}
	for _, s := range unions {
		s["anyOf"] = s["oneOf"]
		delete(s, "oneOf")
	}
}

// Responses text.format defaults strict to true when omitted, so downgrade
// schemas that violate Codex's strict grammar rules before sending upstream.
func sanitizeCodexTextFormat(m map[string]any) {
	text, _ := m["text"].(map[string]any)
	format, _ := text["format"].(map[string]any)
	if format == nil {
		return
	}
	if format["type"] == "json_schema" {
		schema, ok := format["schema"].(map[string]any)
		if !ok || schema == nil {
			// Match Magpie openAIFormat + sentRaw: a json_schema with missing or null schema
			// means any JSON object; sending schema: null fails OpenAI Responses with HTTP 400.
			format = map[string]any{"type": "json_object"}
			text["format"] = format
		} else {
			provider.NormalizeJSONSchema(schema)
			if s, hasStrict := format["strict"].(bool); !hasStrict || s {
				strictOK, unions := codexCheckStrictSchema(schema)
				if !strictOK {
					format["strict"] = false
				} else {
					for _, u := range unions {
						u["anyOf"] = u["oneOf"]
						delete(u, "oneOf")
					}
				}
			}
		}
	}
	if format["type"] == "json_object" && !codexInputMentionsJSON(m["input"]) {
		// OpenAI Responses rejects text.format={type:"json_object"} unless input messages
		// contain the word "json". Append a minimal developer instruction in input.
		items, _ := m["input"].([]any)
		m["input"] = append(items, codexDeveloperMessage("Respond with a single JSON object and nothing else."))
	}
}

func codexInputMentionsJSON(v any) bool {
	switch x := v.(type) {
	case string:
		return strings.Contains(strings.ToLower(x), "json")
	case []any:
		for _, el := range x {
			if codexInputMentionsJSON(el) {
				return true
			}
		}
	case map[string]any:
		for _, k := range []string{"text", "content", "output"} {
			if val, ok := x[k]; ok && codexInputMentionsJSON(val) {
				return true
			}
		}
	}
	return false
}

var validToolName = regexp.MustCompile(`^[a-zA-Z0-9_.-]+$`)

func codexToolName(name string) string {
	if validToolName.MatchString(name) {
		return name
	}
	hash := sha256.Sum256([]byte(name))
	prefix := []byte(name[:min(len(name), 55)])
	for i, c := range prefix {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '-') {
			prefix[i] = '_'
		}
	}
	return string(prefix) + "_" + hex.EncodeToString(hash[:4])
}

// Only names belonging to declarations are mapped back in replies. A
// conversation may also carry invalid calls from another provider.
func codexToolNames(m map[string]any) map[string]string {
	var back map[string]string
	var visit func([]any)
	visit = func(items []any) {
		for _, v := range items {
			item, _ := v.(map[string]any)
			switch item["type"] {
			case "namespace", "additional_tools", "tool_search_output", "allowed_tools":
				tools, _ := item["tools"].([]any)
				visit(tools)
			case "function", "custom", "function_call", "custom_tool_call":
				n, ok := item["name"].(string)
				if !ok {
					continue
				}
				alias := codexToolName(n)
				if alias == n {
					continue
				}
				item["name"] = alias
				if item["type"] == "function" || item["type"] == "custom" {
					if back == nil {
						back = make(map[string]string)
					}
					back[alias] = n
				}
			}
		}
	}
	for _, key := range []string{"tools", "input"} {
		items, _ := m[key].([]any)
		visit(items)
	}
	visit([]any{m["tool_choice"]})
	return back
}

// Restore only call names, never arbitrary strings in arguments or text.
func (e *responseEvent) restoreToolNames(prepared []*preparedResponses) {
	if len(prepared) == 0 || len(prepared[0].names) == 0 || !strings.Contains(e.data, `"name"`) {
		return
	}
	var envelope map[string]any
	d := json.NewDecoder(strings.NewReader(e.data))
	d.UseNumber()
	if d.Decode(&envelope) != nil {
		return
	}
	changed := false
	restore := func(v any) {
		item, _ := v.(map[string]any)
		if item["type"] != "function_call" && item["type"] != "custom_tool_call" {
			return
		}
		n, _ := item["name"].(string)
		if original, ok := prepared[0].names[n]; ok {
			item["name"] = original
			changed = true
		}
	}
	restore(envelope["item"])
	resp, _ := envelope["response"].(map[string]any)
	items, _ := resp["output"].([]any)
	for _, item := range items {
		restore(item)
	}
	if changed {
		raw, _ := json.Marshal(envelope)
		e.data = string(raw)
		if resp != nil {
			e.Response, _ = json.Marshal(resp)
		}
	}
}
