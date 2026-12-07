package codexbridge

import (
	"slices"
	"strings"
)

// sanitizeCodexTools filters unsupported hosted tools and normalizes function JSON schemas
// so ChatGPT's Codex backend does not reject valid third-party MCP/Agent tool definitions.
func sanitizeCodexTools(tools []any) []any {
	filtered := filterCodexTools(tools)
	for _, raw := range filtered {
		tm, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		typ, _ := tm["type"].(string)
		if typ == "function" {
			if params, ok := tm["parameters"].(map[string]any); ok {
				tm["parameters"] = sanitizeTopLevelSchema(params)
			} else if fn, ok := tm["function"].(map[string]any); ok {
				if params, ok := fn["parameters"].(map[string]any); ok {
					fn["parameters"] = sanitizeTopLevelSchema(params)
				} else {
					fn["parameters"] = map[string]any{"type": "object", "properties": map[string]any{}}
				}
			} else {
				tm["parameters"] = map[string]any{"type": "object", "properties": map[string]any{}}
			}
		}
	}
	return filtered
}

func sanitizeTopLevelSchema(schema map[string]any) map[string]any {
	if schema == nil {
		return map[string]any{"type": "object", "properties": map[string]any{}}
	}
	props, ok := schema["properties"].(map[string]any)
	if !ok || props == nil {
		props = map[string]any{}
	}
	// Recursively preserve parameter properties defined inside top-level oneOf/anyOf/allOf
	// branches (including nested combinators) before stripping them at the root.
	var mergedReq []any
	reqSeen := make(map[string]bool)
	if existingReq, ok := schema["required"].([]any); ok {
		for _, r := range existingReq {
			if s, ok := r.(string); ok && !reqSeen[s] {
				reqSeen[s] = true
				mergedReq = append(mergedReq, s)
			}
		}
	}
	mergeSchemaCombinators(schema, props, &mergedReq, reqSeen, true, 0)
	if len(mergedReq) > 0 {
		schema["required"] = mergedReq
	}
	for _, bad := range []string{"$schema", "$id", "oneOf", "anyOf", "allOf", "not"} {
		delete(schema, bad)
	}
	schema["type"] = "object"
	schema["properties"] = props
	stripMetaSchemaKeys(schema)
	return schema
}

func mergeSchemaCombinators(node map[string]any, props map[string]any, mergedReq *[]any, reqSeen map[string]bool, collectAllOfReq bool, depth int) {
	if depth > 8 || node == nil {
		return
	}
	for _, comb := range []string{"allOf", "anyOf", "oneOf"} {
		branches, ok := node[comb].([]any)
		if !ok {
			continue
		}
		keepReq := collectAllOfReq && comb == "allOf"
		for _, br := range branches {
			bm, ok := br.(map[string]any)
			if !ok {
				continue
			}
			if bProps, ok := bm["properties"].(map[string]any); ok {
				for k, v := range bProps {
					if _, exists := props[k]; !exists {
						props[k] = v
					}
				}
			}
			if keepReq {
				if bReq, ok := bm["required"].([]any); ok {
					for _, r := range bReq {
						if s, ok := r.(string); ok && !reqSeen[s] {
							reqSeen[s] = true
							*mergedReq = append(*mergedReq, s)
						}
					}
				}
			}
			mergeSchemaCombinators(bm, props, mergedReq, reqSeen, keepReq, depth+1)
		}
	}
}

func stripMetaSchemaKeys(v any) {
	switch cur := v.(type) {
	case map[string]any:
		delete(cur, "$schema")
		delete(cur, "$id")
		for _, child := range cur {
			stripMetaSchemaKeys(child)
		}
	case []any:
		for _, child := range cur {
			stripMetaSchemaKeys(child)
		}
	}
}

// sanitizeCodexInputCalls repairs broken function_call / function_call_output chains in Responses
// input lists (dropping orphaned outputs with no preceding call and synthesizing an interrupted
// output for dangling calls) to prevent ChatGPT backend 400 "No tool call found" rejections.
func sanitizeCodexInputCalls(items []any) []any {
	if len(items) == 0 {
		return items
	}
	seenCalls := make(map[string]bool)
	answeredCalls := make(map[string]bool)
	for _, raw := range items {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		typ, _ := m["type"].(string)
		// Drop item_reference entries and strip server-side rs_/msg_ IDs that ChatGPT's
		// store=false backend rejects with 404 "Item with id '...' not found".
		if typ == "item_reference" {
			continue
		}
		if id, ok := m["id"].(string); ok {
			if strings.HasPrefix(id, "rs_") || strings.HasPrefix(id, "msg_") || strings.HasPrefix(id, "fc_") {
				delete(m, "id")
			}
		}
		cid, _ := m["call_id"].(string)
		cid = strings.TrimSpace(cid)
		switch typ {
		case "function_call":
			if cid != "" {
				seenCalls[cid] = true
			}
			if _, ok := m["arguments"].(string); !ok {
				m["arguments"] = "{}"
			}
		case "function_call_output":
			if cid != "" && seenCalls[cid] {
				answeredCalls[cid] = true
			}
			if _, ok := m["output"]; !ok || m["output"] == nil {
				m["output"] = ""
			}
		}
	}

	out := make([]any, 0, len(items))
	emittedCalls := make(map[string]bool)
	var danglingOrder []string
	for _, raw := range items {
		m, ok := raw.(map[string]any)
		if !ok {
			out = append(out, raw)
			continue
		}
		typ, _ := m["type"].(string)
		// Drop item_reference entries and strip server-side rs_/msg_ IDs that ChatGPT's
		// store=false backend rejects with 404 "Item with id '...' not found".
		if typ == "item_reference" {
			continue
		}
		if id, ok := m["id"].(string); ok {
			if strings.HasPrefix(id, "rs_") || strings.HasPrefix(id, "msg_") || strings.HasPrefix(id, "fc_") {
				delete(m, "id")
			}
		}
		cid, _ := m["call_id"].(string)
		cid = strings.TrimSpace(cid)
		switch typ {
		case "function_call":
			if cid != "" {
				emittedCalls[cid] = true
				if !answeredCalls[cid] && !slices.Contains(danglingOrder, cid) {
					danglingOrder = append(danglingOrder, cid)
				}
			}
			out = append(out, m)
		case "function_call_output":
			if cid == "" || !emittedCalls[cid] {
				// Drop orphaned function_call_output with no preceding function_call.
				continue
			}
			out = append(out, m)
		default:
			// Flush any unanswered function_calls before the next user message.
			if len(danglingOrder) > 0 && m["role"] == "user" {
				for _, dcid := range danglingOrder {
					out = append(out, map[string]any{
						"type":    "function_call_output",
						"call_id": dcid,
						"output":  "[interrupted]",
					})
				}
				danglingOrder = nil
			}
			out = append(out, m)
		}
	}
	for _, dcid := range danglingOrder {
		out = append(out, map[string]any{
			"type":    "function_call_output",
			"call_id": dcid,
			"output":  "[interrupted]",
		})
	}
	return out
}
