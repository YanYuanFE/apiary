package grokbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/apiary-dev/apiary/internal/provider"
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
func FlatName(namespace, name string) string { return provider.FlatName(namespace, name) }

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
		!bytes.Contains(body, []byte(`"stream_options"`)) &&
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

	// Snapshot original tool_choice BEFORE SanitizeToolChoice so malformed object
	// tool_choice (e.g. {}) never becomes nil and triggers autoXSearch injection.
	origToolChoice := m["tool_choice"]

	// P0 #4: Grok rejects "output.encrypted_content" inside `include`, Chat-only stream_options.include_usage,
	// malformed object tool_choice missing "type", and uppercase reasoning.effort.
	if provider.StripIncludeValue(m, "output.encrypted_content") {
		dirty = true
	}
	if provider.SanitizeResponsesStreamOptions(m) {
		dirty = true
	}
	if provider.SanitizeToolChoice(m) {
		dirty = true
	}
	if r, ok := m["reasoning"].(map[string]any); ok {
		if effortStr, ok := r["effort"].(string); ok {
			if std, ok := provider.NormalizeEffort(effortStr); ok && std != effortStr {
				r["effort"] = std
				dirty = true
			}
		}
	}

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
			if ps, ok := tm["parameters"].(map[string]any); ok {
				if provider.NormalizeJSONSchema(ps) {
					dirty = true
				}
				if ObjectRoot(ps) {
					dirty = true
				}
			}
			if fn, ok := tm["function"].(map[string]any); ok {
				if ps, ok := fn["parameters"].(map[string]any); ok {
					if provider.NormalizeJSONSchema(ps) {
						dirty = true
					}
					if ObjectRoot(ps) {
						dirty = true
					}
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

// ObjectRoot forwards to the shared provider.ObjectRoot helper.
func ObjectRoot(ps map[string]any) bool { return provider.ObjectRoot(ps) }
