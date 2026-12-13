package gateway

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/apiary-dev/apiary/internal/provider"
)

// Responses tools are offered to Messages and Chat as ordinary functions.
// Keep the reverse mapping on this turn only, including tools found by search.
type responseTool struct{ name, namespace, kind string }
type responseTools map[string]responseTool

func responseToolName(m map[string]any) string {
	name, _ := m["name"].(string)
	if ns, _ := m["namespace"].(string); ns != "" {
		return provider.FlatName(ns, name)
	}
	return strings.TrimSpace(name)
}

// Codex Responses Lite puts its declarations in the input. Its default
// namespace denotes plain functions. Other namespaces still round-trip.
func (req *IRRequest) offerAdditionalTools(input []any, choice any) error {
	var tools []any
	lite := false
	for _, raw := range input {
		item, _ := raw.(map[string]any)
		if item["type"] != "additional_tools" {
			continue
		}
		lite = true
		more, _ := item["tools"].([]any)
		for _, tool := range more {
			m, _ := tool.(map[string]any)
			if m["type"] == "namespace" && m["name"] == "functions" {
				nested, _ := m["tools"].([]any)
				tools = append(tools, nested...)
			} else {
				tools = append(tools, tool)
			}
		}
	}
	if !lite {
		return nil
	}
	plain := func(raw any) {
		m, _ := raw.(map[string]any)
		if m["namespace"] == "functions" {
			delete(m, "namespace")
		}
	}
	for _, item := range input {
		plain(item)
	}
	plain(choice)
	tc, _ := choice.(map[string]any)
	allowed, _ := tc["tools"].([]any)
	for _, tool := range allowed {
		plain(tool)
	}
	_, err := req.offerResponseTools(tools, "")
	return err
}

func (req *IRRequest) offerResponseTools(tools []any, namespace string) ([]string, error) {
	var names []string
	for _, v := range tools {
		m, _ := v.(map[string]any)
		kind, _ := m["type"].(string)
		if strings.HasPrefix(kind, "web_search") && namespace == "" {
			req.WebSearch = true
			if access, ok := m["external_web_access"].(bool); ok {
				req.WebAccess = &access
			}
			continue
		}
		if kind == "function" && m["name"] == nil {
			m, _ = m["function"].(map[string]any)
		}
		name, _ := m["name"].(string)
		name = strings.TrimSpace(name)
		desc, _ := m["description"].(string)
		params, _ := json.Marshal(m["parameters"])
		if string(params) == "null" {
			params = []byte(`{"type":"object","properties":{}}`)
		}
		switch kind {
		case "namespace":
			if namespace != "" || name == "" {
				return nil, fmt.Errorf("invalid tool namespace")
			}
			nested, _ := m["tools"].([]any)
			sub, err := req.offerResponseTools(nested, name)
			if err != nil {
				return nil, err
			}
			names = append(names, sub...)
			continue
		case "tool_search":
			if m["execution"] != "client" {
				continue
			}
			name = "tool_search"
		case "custom":
			params = []byte(`{"type":"object","properties":{"input":{"type":"string"}},"required":["input"],"additionalProperties":false}`)
			desc = strings.TrimSpace(desc + "\n\nPass the complete free-form tool input verbatim in the input string.")
			if f, ok := m["format"].(map[string]any); ok && f["type"] == "grammar" {
				if grammar, _ := f["definition"].(string); grammar != "" {
					syntax, _ := f["syntax"].(string)
					desc += "\n\nInput grammar (" + syntax + ")\n" + grammar
				}
			}
		case "function":
		default:
			continue
		}
		if name == "" {
			continue
		}
		flat := name
		if namespace != "" {
			flat = provider.FlatName(namespace, name)
		}
		names = append(names, flat)
		ref := responseTool{name, namespace, kind}
		if old, ok := req.responseTools[flat]; ok {
			if old != ref {
				return nil, fmt.Errorf("ambiguous tool name %q", flat)
			}
			continue
		}
		req.responseTools[flat] = ref
		t := IRTool{Name: flat, Description: desc, Parameters: params}
		if strict, ok := m["strict"].(bool); ok {
			t.Strict = &strict
		}
		req.Tools = append(req.Tools, t)
	}
	return names, nil
}

func customInput(args string) string {
	var wrapper struct{ Input *string }
	if json.Unmarshal([]byte(args), &wrapper) == nil && wrapper.Input != nil {
		return *wrapper.Input
	}
	var text string
	if json.Unmarshal([]byte(args), &text) == nil {
		return text
	}
	return args
}
