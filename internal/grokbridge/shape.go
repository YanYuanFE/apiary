package grokbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
)

const liteNamespace = "functions"

// allowedGrokTools matches the exact tool types accepted by cli-chat-proxy.grok.com.
var allowedGrokTools = map[string]bool{
	"function":           true,
	"web_search":         true,
	"x_search":           true,
	"image_generation":   true,
	"collections_search": true,
	"file_search":        true,
	"code_execution":     true,
	"code_interpreter":   true,
	"mcp":                true,
	"shell":              true,
	"tool_search":        true,
}

// FlatName encodes a namespaced function name into Grok's flat 64-char limit.
func FlatName(namespace, name string) string {
	flat := namespace + "__" + name
	if len(flat) <= 64 {
		return flat
	}
	sum := sha256.Sum256([]byte(namespace + "\x00" + name))
	return flat[:55] + "_" + hex.EncodeToString(sum[:4])
}

// ShapeResponsesBody normalizes an OpenAI Responses request body for Grok's backend:
//   - Filters unsupported tool types and strips `external_web_access` from web_search.
//   - Flattens `type: "namespace"` tools into top-level functions (`namespace__name`).
//   - Folds top-level `anyOf`/`oneOf`/`allOf` in function parameters into a plain object root.
//   - Drops `tool_choice` when no tools remain (avoids Grok 400).
//   - Strips `"content": null` on `type: "reasoning"` input items.
//   - Converts unsealed Codex `agent_message` items into plain user messages.
func ShapeResponsesBody(body []byte) []byte {
	if !bytes.Contains(body, []byte(`"tools"`)) &&
		!bytes.Contains(body, []byte(`"reasoning"`)) &&
		!bytes.Contains(body, []byte(`"tool_choice"`)) &&
		!bytes.Contains(body, []byte(`"namespace"`)) &&
		!bytes.Contains(body, []byte(`"agent_message"`)) {
		return body
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var m map[string]any
	if dec.Decode(&m) != nil || m == nil {
		return body
	}
	dirty := false

	if tools, ok := m["tools"].([]any); ok {
		kept := make([]any, 0, len(tools))
		for _, t := range tools {
			tm, ok := t.(map[string]any)
			if !ok {
				kept = append(kept, t)
				continue
			}
			ty, _ := tm["type"].(string)
			if ty == "namespace" {
				dirty = true
				kept = append(kept, flattenNamespace(tm)...)
				continue
			}
			if !allowedGrokTools[ty] {
				dirty = true
				continue
			}
			if _, ok := tm["external_web_access"]; ok {
				delete(tm, "external_web_access")
				dirty = true
			}
			kept = append(kept, tm)
		}
		for _, t := range kept {
			if tm, ok := t.(map[string]any); ok && tm["type"] == "function" {
				if ps, ok := tm["parameters"].(map[string]any); ok && ObjectRoot(ps) {
					dirty = true
				}
			}
		}
		m["tools"] = kept
		if tc, ok := m["tool_choice"].(map[string]any); ok {
			if flattenCallName(tc) {
				dirty = true
			}
			if ty, _ := tc["type"].(string); ty != "" && !allowedGrokTools[ty] {
				delete(m, "tool_choice")
				dirty = true
			}
		}
	}

	if tools, _ := m["tools"].([]any); len(tools) == 0 {
		if _, ok := m["tool_choice"]; ok {
			delete(m, "tool_choice")
			dirty = true
		}
	}

	if input, ok := m["input"].([]any); ok {
		for i, it := range input {
			if msg, ok := convertAgentMessage(it); ok {
				input[i], it = msg, msg
				dirty = true
			}
			if im, ok := it.(map[string]any); ok {
				if flattenCallName(im) {
					dirty = true
				}
				if im["type"] == "reasoning" {
					if c, has := im["content"]; has && c == nil {
						delete(im, "content")
						dirty = true
					}
				}
			}
		}
	}

	if !dirty {
		return body
	}
	b, err := json.Marshal(m)
	if err != nil {
		return body
	}
	return b
}

func flattenNamespace(ns map[string]any) []any {
	space, _ := ns["name"].(string)
	nested, _ := ns["tools"].([]any)
	var out []any
	for _, n := range nested {
		nm, _ := n.(map[string]any)
		name, _ := nm["name"].(string)
		if nm == nil || nm["type"] != "function" || name == "" {
			continue
		}
		if space != "" && space != liteNamespace {
			nm["name"] = FlatName(space, name)
		}
		out = append(out, nm)
	}
	return out
}

func flattenCallName(m map[string]any) bool {
	space, _ := m["namespace"].(string)
	name, _ := m["name"].(string)
	if space == "" || name == "" {
		return false
	}
	delete(m, "namespace")
	if space != liteNamespace {
		m["name"] = FlatName(space, name)
	}
	return true
}

func convertAgentMessage(it any) (map[string]any, bool) {
	im, ok := it.(map[string]any)
	if !ok || im["type"] != "agent_message" {
		return nil, false
	}
	if _, sealed := im["encrypted_content"]; sealed {
		return nil, false
	}
	parts, _ := im["content"].([]any)
	if len(parts) == 0 {
		return nil, false
	}
	for _, p := range parts {
		pm, ok := p.(map[string]any)
		if !ok {
			return nil, false
		}
		if _, sealed := pm["encrypted_content"]; sealed {
			return nil, false
		}
		_, isText := pm["text"].(string)
		_, isURL := pm["image_url"].(string)
		if !(pm["type"] == "input_text" && isText || pm["type"] == "input_image" && isURL) {
			return nil, false
		}
	}
	from, _ := im["author"].(string)
	to, _ := im["recipient"].(string)
	header := ""
	switch {
	case from != "" && to != "":
		header = "From " + from + " to " + to
	case from != "":
		header = "From " + from
	case to != "":
		header = "To " + to
	}
	content := parts
	if header != "" {
		content = append([]any{map[string]any{"type": "input_text", "text": header + "\n\n"}}, parts...)
	}
	return map[string]any{"type": "message", "role": "user", "content": content}, true
}

// ObjectRoot folds top-level anyOf/oneOf/allOf into a plain JSON Schema object root.
func ObjectRoot(ps map[string]any) bool {
	return objectRootIn(ps, ps, 0)
}

func objectRootIn(root, ps map[string]any, depth int) bool {
	if depth > 6 {
		return false
	}
	_, hasAny := ps["anyOf"]
	_, hasOne := ps["oneOf"]
	_, hasAll := ps["allOf"]
	if ps["type"] == "object" && !hasAny && !hasOne && !hasAll {
		return false
	}
	props, _ := ps["properties"].(map[string]any)
	if props == nil {
		props = map[string]any{}
	}
	reqSet := map[string]bool{}
	var required []any
	if r, ok := ps["required"].([]any); ok {
		for _, v := range r {
			if s, ok := v.(string); ok && !reqSet[s] {
				reqSet[s] = true
				required = append(required, s)
			}
		}
	}

	if allList, ok := ps["allOf"].([]any); ok {
		for _, b := range allList {
			bm := resolveLocalRef(root, b)
			if bm == nil {
				continue
			}
			objectRootIn(root, bm, depth+1)
			if bp, ok := bm["properties"].(map[string]any); ok {
				for k, v := range bp {
					if _, exists := props[k]; !exists {
						props[k] = v
					}
				}
			}
			if br, ok := bm["required"].([]any); ok {
				for _, v := range br {
					if s, ok := v.(string); ok && !reqSet[s] {
						reqSet[s] = true
						required = append(required, s)
					}
				}
			}
		}
	}

	for _, unionKey := range []string{"anyOf", "oneOf"} {
		branches, ok := ps[unionKey].([]any)
		if !ok || len(branches) == 0 {
			continue
		}
		var branchReqs []map[string]bool
		for _, b := range branches {
			bm := resolveLocalRef(root, b)
			if bm == nil {
				continue
			}
			objectRootIn(root, bm, depth+1)
			bp, ok := bm["properties"].(map[string]any)
			if !ok && bm["type"] != "object" {
				continue
			}
			for k, v := range bp {
				if _, exists := props[k]; !exists {
					props[k] = v
				}
			}
			rs := map[string]bool{}
			if br, ok := bm["required"].([]any); ok {
				for _, v := range br {
					if s, ok := v.(string); ok {
						rs[s] = true
					}
				}
			}
			branchReqs = append(branchReqs, rs)
		}
		if len(branchReqs) > 0 {
			for k := range branchReqs[0] {
				inAll := true
				for _, rs := range branchReqs[1:] {
					if !rs[k] {
						inAll = false
						break
					}
				}
				if inAll && !reqSet[k] {
					reqSet[k] = true
					required = append(required, k)
				}
			}
		}
	}

	delete(ps, "anyOf")
	delete(ps, "oneOf")
	delete(ps, "allOf")
	ps["type"] = "object"
	ps["properties"] = props
	if len(required) > 0 {
		ps["required"] = required
	}
	return true
}

func resolveLocalRef(root map[string]any, raw any) map[string]any {
	bm, ok := raw.(map[string]any)
	if !ok {
		return nil
	}
	ref, _ := bm["$ref"].(string)
	if !strings.HasPrefix(ref, "#/$defs/") {
		return bm
	}
	name := strings.TrimPrefix(ref, "#/$defs/")
	defs, _ := root["$defs"].(map[string]any)
	if target, ok := defs[name].(map[string]any); ok {
		return target
	}
	return bm
}
