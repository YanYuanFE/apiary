package provider

import "strings"

// NormalizeEffort trims and lowercases a standard reasoning effort level.
// Returns (normalized, true) for recognized standard levels; caller-specific aliases
// (such as Codex "ultra" -> "max" or "persistent" -> "disabled") stay in the caller.
func NormalizeEffort(raw string) (string, bool) {
	norm := strings.ToLower(strings.TrimSpace(raw))
	switch norm {
	case "none", "minimal", "low", "medium", "high", "xhigh", "max", "disabled":
		return norm, true
	default:
		return "", false
	}
}

// SanitizeResponsesStreamOptions removes the Chat-Completions-only "include_usage" key
// from m["stream_options"] while preserving native Responses stream_options fields
// (e.g. "include_obfuscation", "reasoning_summary_delivery"). Removes "stream_options"
// altogether if it becomes empty. Returns true if m was modified.
func SanitizeResponsesStreamOptions(m map[string]any) bool {
	if m == nil {
		return false
	}
	so, ok := m["stream_options"].(map[string]any)
	if !ok {
		return false
	}
	if len(so) == 0 {
		delete(m, "stream_options")
		return true
	}
	if _, hasUsage := so["include_usage"]; !hasUsage {
		return false
	}
	delete(so, "include_usage")
	if len(so) == 0 {
		delete(m, "stream_options")
	}
	return true
}

// SanitizeToolChoice repairs or removes malformed object tool_choice values missing "type":
//   - {"name": "read_file"} -> {"type": "function", "name": "read_file"}
//   - {"function": {"name": "read_file"}} -> {"type": "function", "name": "read_file"}
//   - {} (empty / no type and no name) -> deletes "tool_choice"
//   - trims surrounding whitespace on string "type" / "name"
//
// Returns true if m was modified.
func SanitizeToolChoice(m map[string]any) bool {
	if m == nil {
		return false
	}
	tc, ok := m["tool_choice"].(map[string]any)
	if !ok {
		return false
	}
	changed := false
	rawTyp, hasTyp := tc["type"].(string)
	typ := strings.TrimSpace(rawTyp)
	if hasTyp && typ != "" {
		if typ != rawTyp {
			tc["type"] = typ
			changed = true
		}
		if rawName, ok := tc["name"].(string); ok {
			if trimmed := strings.TrimSpace(rawName); trimmed != rawName {
				tc["name"] = trimmed
				changed = true
			}
		}
		return changed
	}
	if rawName, ok := tc["name"].(string); ok {
		if name := strings.TrimSpace(rawName); name != "" {
			tc["type"] = "function"
			tc["name"] = name
			return true
		}
	}
	if fn, ok := tc["function"].(map[string]any); ok {
		if rawName, ok := fn["name"].(string); ok {
			if name := strings.TrimSpace(rawName); name != "" {
				delete(tc, "function")
				tc["type"] = "function"
				tc["name"] = name
				return true
			}
		}
	}
	delete(m, "tool_choice")
	return true
}

// StripIncludeValue removes any entry equal to target (case-insensitively) from m["include"],
// deleting m["include"] if it is empty (including pre-existing empty slices). Returns true if m was modified.
func StripIncludeValue(m map[string]any, target string) bool {
	if m == nil {
		return false
	}
	inc, ok := m["include"].([]any)
	if !ok {
		return false
	}
	if len(inc) == 0 {
		delete(m, "include")
		return true
	}
	kept := make([]any, 0, len(inc))
	changed := false
	for _, v := range inc {
		if s, ok := v.(string); ok && strings.EqualFold(strings.TrimSpace(s), target) {
			changed = true
			continue
		}
		kept = append(kept, v)
	}
	if !changed {
		return false
	}
	if len(kept) == 0 {
		delete(m, "include")
	} else {
		m["include"] = kept
	}
	return true
}
