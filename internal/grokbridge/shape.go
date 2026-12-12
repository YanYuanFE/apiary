package grokbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strconv"
	"strings"
)

const liteNamespace = "functions"

var grokSafeIDRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,60}$`)

var grokRequiredIDPrefix = map[string]string{
	"custom_tool_call":   "ctc_",
	"tool_search_call":   "tsc_",
	"tool_search_output": "tso_",
}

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

// ShapeResponsesBody normalizes an OpenAI Responses request body for Grok's backend.
func ShapeResponsesBody(body []byte) []byte {
	return ShapeResponsesBodyWithOptions(body, false)
}

// ShapeResponsesBodyWithOptions normalizes an OpenAI Responses request body for Grok's backend
// (matching Magpie @magpie-community/opencode-grok-auth@0.2.16):
//   - Filters unsupported tool types and strips `external_web_access` from web_search.
//   - Optionally injects `{type: "x_search"}` when autoXSearch is enabled and tool_choice is empty/"auto".
//   - Flattens `type: "namespace"` tools into top-level functions (`namespace__name`).
//   - Folds top-level `anyOf`/`oneOf`/`allOf` in function parameters into a plain object root.
//   - Drops `tool_choice` when no tools remain (avoids Grok 400).
//   - Strips `"output.encrypted_content"` from `include` (deletes `include` if emptied).
//   - Synthesizes deterministic `id` (`ctc_`/`tsc_`/`tso_`) for `custom_tool_call`/`tool_search_call`/`tool_search_output`.
//   - Strips `"content": null` on `type: "reasoning"` input items.
//   - Converts unsealed Codex `agent_message` items into plain user messages.
func ShapeResponsesBodyWithOptions(body []byte, autoXSearch bool) []byte {
	if !autoXSearch &&
		!bytes.Contains(body, []byte(`"tools"`)) &&
		!bytes.Contains(body, []byte(`"reasoning"`)) &&
		!bytes.Contains(body, []byte(`"tool_choice"`)) &&
		!bytes.Contains(body, []byte(`"namespace"`)) &&
		!bytes.Contains(body, []byte(`"agent_message"`)) &&
		!bytes.Contains(body, []byte(`"include"`)) &&
		!bytes.Contains(body, []byte(`"custom_tool_call"`)) &&
		!bytes.Contains(body, []byte(`"tool_search_call"`)) &&
		!bytes.Contains(body, []byte(`"tool_search_output"`)) {
		return body
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var m map[string]any
	if dec.Decode(&m) != nil || m == nil {
		return body
	}
	dirty := false

	// P0 #4: Grok rejects "output.encrypted_content" inside `include`.
	if inc, ok := m["include"].([]any); ok {
		keptInc := make([]any, 0, len(inc))
		for _, v := range inc {
			if s, ok := v.(string); ok && s == "output.encrypted_content" {
				dirty = true
				continue
			}
			keptInc = append(keptInc, v)
		}
		if len(keptInc) == 0 {
			if len(inc) > 0 {
				dirty = true
			}
			delete(m, "include")
		} else if len(keptInc) != len(inc) {
			m["include"] = keptInc
		}
	}

	// Snapshot original tool_choice before filtering (for autoXSearch eligibility, matching Magpie).
	origToolChoice := m["tool_choice"]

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
			tm, ok := t.(map[string]any)
			if !ok || tm["type"] != "function" {
				continue
			}
			if ps, ok := tm["parameters"].(map[string]any); ok && ObjectRoot(ps) {
				dirty = true
			}
			if fn, ok := tm["function"].(map[string]any); ok {
				if ps, ok := fn["parameters"].(map[string]any); ok && ObjectRoot(ps) {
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

	// Optional auto x_search injection (matching Magpie x-search.test.mjs):
	// only when original tool_choice is omitted or "auto" (NEVER when it is an object or "none"/"required")
	// AND either tool_choice was explicitly "auto" or the request already carried tools.
	if autoXSearch {
		tcStr, isStr := origToolChoice.(string)
		tcAllowsAuto := origToolChoice == nil || (isStr && tcStr == "auto")
		tools, _ := m["tools"].([]any)
		if tcAllowsAuto && ((isStr && tcStr == "auto") || len(tools) > 0) {
			hasXSearch := false
			for _, t := range tools {
				if tm, ok := t.(map[string]any); ok && tm["type"] == "x_search" {
					hasXSearch = true
					break
				}
			}
			if !hasXSearch {
				m["tools"] = append(tools, map[string]any{"type": "x_search"})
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
		usedIDs := map[string]bool{}
		for _, it := range input {
			if im, ok := it.(map[string]any); ok {
				if id, _ := im["id"].(string); id != "" {
					usedIDs[id] = true
				}
			}
		}
		for i, it := range input {
			if msg, ok := convertAgentMessage(it); ok {
				input[i], it = msg, msg
				dirty = true
			}
			if im, ok := it.(map[string]any); ok {
				if flattenCallName(im) {
					dirty = true
				}
				if ensureGrokItemID(im, i, usedIDs) {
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

// ensureGrokItemID fills missing `id` on custom_tool_call / tool_search_call / tool_search_output
// input items (xAI Responses rejects missing `id` with HTTP 400, plugins#2150).
func ensureGrokItemID(im map[string]any, idx int, used map[string]bool) bool {
	ty, _ := im["type"].(string)
	prefix, needed := grokRequiredIDPrefix[ty]
	if !needed {
		return false
	}
	if id, _ := im["id"].(string); strings.TrimSpace(id) != "" {
		return false
	}
	callID, _ := im["call_id"].(string)
	callID = strings.TrimSpace(callID)
	var base string
	if callID != "" && grokSafeIDRe.MatchString(callID) {
		if strings.HasPrefix(callID, prefix) {
			base = callID
		} else {
			base = prefix + callID
		}
		if len(base) > 64 {
			sum := sha256.Sum256([]byte(ty + "\x00" + callID))
			base = prefix + hex.EncodeToString(sum[:12])
		}
	} else {
		raw, _ := json.Marshal(im)
		sum := sha256.Sum256(append([]byte(fmt.Sprintf("%s:%d:", ty, idx)), raw...))
		base = prefix + hex.EncodeToString(sum[:12])
	}
	cand := base
	for n := 2; used[cand]; n++ {
		suf := "_" + strconv.Itoa(n)
		head := base
		if len(head)+len(suf) > 64 {
			head = head[:64-len(suf)]
		}
		cand = head + suf
	}
	used[cand] = true
	im["id"] = cand
	return true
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

	// Track keys already defined on root or allOf so anyOf/oneOf branches never overwrite them (Magpie schema.test.mjs).
	baseKeys := make(map[string]bool, len(props))
	for k := range props {
		baseKeys[k] = true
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
				if baseKeys[k] {
					continue
				}
				if existing, exists := props[k]; !exists {
					props[k] = v
				} else if !reflect.DeepEqual(existing, v) {
					props[k] = mergePropSchemas(existing, v)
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

func mergePropSchemas(a, b any) map[string]any {
	var alts []any
	addUnique := func(x any) {
		if xm, ok := x.(map[string]any); ok {
			if sub, ok := xm["anyOf"].([]any); ok && len(xm) == 1 {
				for _, e := range sub {
					dup := false
					for _, prev := range alts {
						if reflect.DeepEqual(prev, e) {
							dup = true
							break
						}
					}
					if !dup {
						alts = append(alts, e)
					}
				}
				return
			}
		}
		for _, prev := range alts {
			if reflect.DeepEqual(prev, x) {
				return
			}
		}
		alts = append(alts, x)
	}
	addUnique(a)
	addUnique(b)
	return map[string]any{"anyOf": alts}
}

func resolveLocalRef(root map[string]any, raw any) map[string]any {
	bm, ok := raw.(map[string]any)
	if !ok {
		return nil
	}
	ref, _ := bm["$ref"].(string)
	var containerKey, name string
	switch {
	case strings.HasPrefix(ref, "#/$defs/"):
		containerKey = "$defs"
		name = strings.TrimPrefix(ref, "#/$defs/")
	case strings.HasPrefix(ref, "#/definitions/"):
		containerKey = "definitions"
		name = strings.TrimPrefix(ref, "#/definitions/")
	default:
		return bm
	}
	defs, _ := root[containerKey].(map[string]any)
	if target, ok := defs[name].(map[string]any); ok {
		// Shallow-clone so unfolding nested anyOf/oneOf never mutates shared $defs/definitions.
		clone := make(map[string]any, len(target))
		for k, v := range target {
			clone[k] = v
		}
		return clone
	}
	return bm
}
