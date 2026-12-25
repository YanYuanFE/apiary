package codexbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"regexp"
	"strconv"
	"strings"
)

// sanitizeCodexTools filters unsupported hosted tools and normalizes function JSON schemas
// so ChatGPT's Codex backend does not reject valid third-party MCP/Agent tool definitions.
func sanitizeCodexTools(tools []any) []any {
	return sanitizeToolsForMode(tools, false)
}

func sanitizeToolsForMode(tools []any, siwc bool) []any {
	filtered := filterToolsForMode(tools, siwc)
	for _, raw := range filtered {
		tm, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		typ, _ := tm["type"].(string)
		switch typ {
		case "namespace":
			if nested, ok := tm["tools"].([]any); ok {
				tm["tools"] = sanitizeToolsForMode(nested, siwc)
			}
		case "function":
			if fn, ok := tm["function"].(map[string]any); ok && tm["parameters"] == nil {
				tm = fn
			}
			params, _ := tm["parameters"].(map[string]any)
			params = sanitizeTopLevelSchema(params)
			codexStrict(tm, params)
			tm["parameters"] = params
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
	normalizeCodexSchemaNode(schema, 0)
	stripMetaSchemaKeys(schema)
	return schema
}

var (
	codexSchemaMaps = map[string]bool{
		"properties": true, "$defs": true, "definitions": true,
		"patternProperties": true, "dependentSchemas": true,
	}
	codexSchemaOne = map[string]bool{
		"items": true, "additionalProperties": true, "not": true, "if": true,
		"then": true, "else": true, "contains": true, "propertyNames": true,
		"unevaluatedProperties": true, "unevaluatedItems": true, "contentSchema": true,
	}
	codexSchemaList = map[string]bool{
		"anyOf": true, "oneOf": true, "allOf": true, "prefixItems": true,
	}
	codexSchemaTypes = map[string]string{
		"string":  "string",
		"integer": "integer",
		"number":  "number",
		"boolean": "boolean",
		"object":  "object",
		"array":   "array",
		"null":    "null",
	}
	codexNonNegIntSchemaKeys = []string{
		"minLength", "maxLength", "minItems", "maxItems",
		"minProperties", "maxProperties", "minContains", "maxContains",
	}
	codexNumberSchemaKeys = []string{
		"minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf",
	}
)

// normalizeCodexSchemaNode recursively normalizes Gemini/Protobuf-shaped JSON Schema
// nodes in-place without touching data values (enum/const/default/examples) or
// property names:
//   - Uppercase Gemini type names ("STRING", "INTEGER", ...) -> lowercase JSON Schema types
//   - Stringified int64/number bounds ("maxItems": "12", "minLength": "1", ...) -> numbers
func normalizeCodexSchemaNode(v any, depth int) {
	if depth > 32 || v == nil {
		return
	}
	s, ok := v.(map[string]any)
	if !ok {
		return
	}
	if rawType, hasType := s["type"]; hasType {
		switch t := rawType.(type) {
		case string:
			if lower, ok := codexSchemaTypes[strings.ToLower(strings.TrimSpace(t))]; ok {
				s["type"] = lower
			}
		case []any:
			for i, el := range t {
				if str, ok := el.(string); ok {
					if lower, ok := codexSchemaTypes[strings.ToLower(strings.TrimSpace(str))]; ok {
						t[i] = lower
					}
				}
			}
		}
	}
	for _, k := range codexNonNegIntSchemaKeys {
		raw, exists := s[k]
		if !exists {
			continue
		}
		if str, ok := raw.(string); ok {
			trimmed := strings.TrimSpace(str)
			if trimmed != "" && !strings.HasPrefix(trimmed, "-") && !strings.HasPrefix(trimmed, "+") {
				if n, err := strconv.ParseInt(trimmed, 10, 64); err == nil && n >= 0 {
					s[k] = n
				}
			}
		}
	}
	for _, k := range codexNumberSchemaKeys {
		raw, exists := s[k]
		if !exists {
			continue
		}
		if str, ok := raw.(string); ok {
			trimmed := strings.TrimSpace(str)
			if n, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
				s[k] = n
			} else if f, err := strconv.ParseFloat(trimmed, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) {
				s[k] = f
			}
		}
	}
	for k, child := range s {
		switch {
		case codexSchemaMaps[k]:
			if m, ok := child.(map[string]any); ok {
				for _, sub := range m {
					normalizeCodexSchemaNode(sub, depth+1)
				}
			}
		case codexSchemaOne[k]:
			normalizeCodexSchemaNode(child, depth+1)
		case codexSchemaList[k]:
			if arr, ok := child.([]any); ok {
				for _, sub := range arr {
					normalizeCodexSchemaNode(sub, depth+1)
				}
			}
		}
	}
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

// A store=false request has no upstream item references. Only standalone
// notices retain item IDs. call_id is a distinct, paired identifier.
func sanitizeCodexInputCalls(items []any) []any {
	calls := make(map[string]string)
	for _, v := range items {
		it, _ := v.(map[string]any)
		id, _ := it["call_id"].(string)
		if len(id) > 64 {
			sum := sha256.Sum256([]byte(strings.TrimSpace(id)))
			id = hex.EncodeToString(sum[:])
			it["call_id"] = id
		}
		switch kind, _ := it["type"].(string); kind {
		case "function_call", "local_shell_call", "custom_tool_call":
			if id != "" {
				calls[strings.TrimSpace(id)] = kind + "_output"
			}
		}
	}
	out := make([]any, 0, len(items))
	for _, v := range items {
		it, ok := v.(map[string]any)
		if !ok {
			out = append(out, v)
			continue
		}
		kind, _ := it["type"].(string)
		if kind == "item_reference" {
			continue
		}
		id, _ := it["call_id"].(string)
		id = strings.TrimSpace(id)
		if id == "" && (kind == "function_call_output" || kind == "custom_tool_call_output") {
			out = append(out, it)
			continue
		}
		delete(it, "id")
		switch kind {
		case "", "message", "reasoning":
			delete(it, "status")
			if it["role"] == "system" {
				it["role"] = "developer"
			}
		case "function_call_output", "custom_tool_call_output", "local_shell_call_output":
			expected := calls[id]
			if expected != kind && !(kind == "function_call_output" && expected == "local_shell_call_output") {
				name, _ := it["name"].(string)
				if name == "" {
					name = "tool"
				}
				if id == "" {
					id = "unknown"
				}
				text, ok := it["output"].(string)
				if !ok {
					b, _ := json.Marshal(it["output"])
					text = string(b)
				}
				if len(text) > 16000 {
					text = strings.ToValidUTF8(text[:16000], "") + "\\n...[truncated]"
				}
				it = map[string]any{"type": "message", "role": "assistant", "content": "[Previous " + name + " result; call_id=" + id + "]: " + text}
			}
		}
		out = append(out, it)
	}
	return out
}

// An agent_message can contain a plain NEW_TASK header followed by the
// task itself in an encrypted part. Keep it intact even on a retry.
func sanitizeCodexEncryptedContent(m map[string]any, stripAll bool) bool {
	if m == nil {
		return false
	}
	changed := false
	if inc, ok := m["include"].([]any); ok {
		kept := make([]any, 0, len(inc))
		for _, v := range inc {
			if s, ok := v.(string); ok && strings.EqualFold(strings.TrimSpace(s), "output.encrypted_content") {
				changed = true
				continue
			}
			kept = append(kept, v)
		}
		if len(kept) == 0 {
			delete(m, "include")
		} else {
			m["include"] = kept
		}
	}
	items, ok := m["input"].([]any)
	if !ok {
		return changed
	}
	cleaned := make([]any, 0, len(items))
	for _, raw := range items {
		it, ok := raw.(map[string]any)
		if !ok {
			cleaned = append(cleaned, raw)
			continue
		}
		typ, _ := it["type"].(string)
		if typ == "agent_message" {
			cleaned = append(cleaned, it)
			continue
		}
		isSealCarrier := typ == "reasoning" || typ == "compaction" || typ == "compaction_summary" || typ == "context_compaction"
		if _, hasEnc := it["encrypted_content"]; hasEnc {
			if stripAll || !isSealCarrier {
				delete(it, "encrypted_content")
				changed = true
			}
		}
		if parts, ok := it["content"].([]any); ok {
			keptParts := make([]any, 0, len(parts))
			for _, pr := range parts {
				pm, ok := pr.(map[string]any)
				if !ok {
					keptParts = append(keptParts, pr)
					continue
				}
				if pt, _ := pm["type"].(string); pt == "encrypted_content" {
					changed = true
					continue
				}
				if _, hasEnc := pm["encrypted_content"]; hasEnc {
					delete(pm, "encrypted_content")
					changed = true
				}
				keptParts = append(keptParts, pm)
			}
			it["content"] = keptParts
		}
		if stripAll && isSealCarrier {
			summary, _ := it["summary"].([]any)
			content, _ := it["content"].([]any)
			if len(summary) == 0 && len(content) == 0 {
				changed = true
				continue
			}
		}
		cleaned = append(cleaned, it)
	}
	m["input"] = cleaned
	return changed
}

// withoutSealedAgentMessage replaces encrypted_content parts inside an
// agent_message item when it carries "Message Type: MESSAGE\n" (leaving
// NEW_TASK and unlabeled task items untouched), matching Magpie #7830.
func withoutSealedAgentMessage(raw []byte) ([]byte, bool) {
	var item map[string]json.RawMessage
	if json.Unmarshal(raw, &item) != nil {
		return nil, false
	}
	var typ string
	if json.Unmarshal(item["type"], &typ) != nil || typ != "agent_message" {
		return nil, false
	}
	var parts []map[string]any
	dec := json.NewDecoder(bytes.NewReader(item["content"]))
	dec.UseNumber()
	if dec.Decode(&parts) != nil {
		return nil, false
	}
	isMessage, hasSealed := false, false
	for _, p := range parts {
		switch p["type"] {
		case "input_text":
			if t, _ := p["text"].(string); strings.HasPrefix(t, "Message Type: MESSAGE\n") {
				isMessage = true
			}
		case "encrypted_content":
			if c, _ := p["encrypted_content"].(string); c != "" {
				hasSealed = true
			}
		}
	}
	if !isMessage || !hasSealed {
		return nil, false
	}
	var author string
	_ = json.Unmarshal(item["author"], &author)
	if author == "" {
		author = "another agent"
	}
	note := "[This message from " + author + " was sealed by the server that answered that agent, and only that server can open it, so it was left out here. An agent's final result still reaches the agent that spawned it as text.]"
	for i, p := range parts {
		if c, _ := p["encrypted_content"].(string); p["type"] == "encrypted_content" && c != "" {
			parts[i] = map[string]any{"type": "input_text", "text": note}
		}
	}
	contentBytes, err := json.Marshal(parts)
	if err != nil {
		return nil, false
	}
	item["content"] = contentBytes
	out, err := json.Marshal(item)
	if err != nil {
		return nil, false
	}
	return out, true
}

// Remove foreign reasoning and sealed agent_message MESSAGE items first.
// A compaction may be the only copy of earlier turns, and may still be
// readable by this account; NEW_TASK agent_message items stay untouched.
func withoutRejectedCodexContent(body []byte, protectedCheckpoint bool) ([]byte, bool) {
	// Only unrecognized foreign compactions can be removed. A known
	// writer's refusal must reach the caller even when all else is text.
	dropForeign := func() ([]byte, bool) {
		if protectedCheckpoint {
			return nil, false
		}
		return stripAllEncryptedContentFromBody(body)
	}
	if !bytes.Contains(body, []byte(`"reasoning"`)) && !bytes.Contains(body, []byte(`"agent_message"`)) {
		return dropForeign()
	}
	var m map[string]json.RawMessage
	var items []json.RawMessage
	if json.Unmarshal(body, &m) != nil || json.Unmarshal(m["input"], &items) != nil {
		return nil, false
	}
	kept := make([]json.RawMessage, 0, len(items))
	changed := false
	for _, raw := range items {
		var item struct{ Type string }
		if json.Unmarshal(raw, &item) == nil {
			switch item.Type {
			case "reasoning":
				changed = true
				continue
			case "agent_message":
				if rewritten, ok := withoutSealedAgentMessage(raw); ok {
					raw = rewritten
					changed = true
				}
			}
		}
		kept = append(kept, raw)
	}
	if !changed {
		return dropForeign()
	}
	m["input"], _ = json.Marshal(kept)
	out, err := json.Marshal(m)
	return out, err == nil
}

// A request with no reasoning may carry an unreadable foreign compaction.
func stripAllEncryptedContentFromBody(body []byte) ([]byte, bool) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil || m == nil {
		return nil, false
	}
	if !sanitizeCodexEncryptedContent(m, true) {
		return nil, false
	}
	out, err := json.Marshal(m)
	if err != nil {
		return nil, false
	}
	return out, true
}

// codexAgentMessageRefusedRE matches Magpie codex_backend.go (1bcab610f):
// ChatGPT backend refusing MultiAgentV2 agent_message items on models without V2.
var codexAgentMessageRefusedRE = regexp.MustCompile(`(?i)unsupported input item\s*:?\s*["']?agent_message`)

func isUnsupportedAgentMessageError(msg string, rawBody []byte) bool {
	return codexAgentMessageRefusedRE.MatchString(msg) || codexAgentMessageRefusedRE.Match(rawBody)
}

var codexInvalidJSONSchemaFormatRE = regexp.MustCompile(`(?i)invalid_json_schema|invalid schema for (?:response_format|text\.format)`)

func isInvalidJSONSchemaFormatError(code, msg string, rawBody []byte) bool {
	if strings.EqualFold(strings.TrimSpace(code), "invalid_json_schema") {
		return true
	}
	return codexInvalidJSONSchemaFormatRE.MatchString(msg) || codexInvalidJSONSchemaFormatRE.Match(rawBody)
}

// Downgrade a rejected json_schema text.format to json_object plus a developer
// schema instruction for this single request only, without poisoning account or
// model capability state.
func withoutCodexJSONSchemaFormat(body []byte) ([]byte, bool) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var m map[string]any
	if dec.Decode(&m) != nil || m == nil {
		return body, false
	}
	text, _ := m["text"].(map[string]any)
	format, _ := text["format"].(map[string]any)
	if format == nil || format["type"] != "json_schema" {
		return body, false
	}
	var instruction string
	if schema, exists := format["schema"]; exists && schema != nil {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(schema); err != nil {
			return body, false
		}
		schemaStr := strings.TrimSpace(buf.String())
		instruction = "Respond with a single JSON value and nothing else, matching this JSON schema:\n" + schemaStr + "."
	} else {
		instruction = "Respond with a single JSON object and nothing else."
	}
	text["format"] = map[string]any{"type": "json_object"}
	items, _ := m["input"].([]any)
	m["input"] = append(items, codexDeveloperMessage(instruction))
	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)
	if enc.Encode(m) != nil {
		return body, false
	}
	return bytes.TrimSuffix(out.Bytes(), []byte("\n")), true
}

// withoutCodexAgentMessages rewrites plain agent_message items into user messages while leaving
// sealed, empty, or unrecognized items untouched so the sealed-task guard still sees them.
func withoutCodexAgentMessages(body []byte) ([]byte, bool) {
	var q map[string]json.RawMessage
	if json.Unmarshal(body, &q) != nil {
		return body, false
	}
	var items []json.RawMessage
	if json.Unmarshal(q["input"], &items) != nil {
		return body, false
	}
	changed := false
	for i, raw := range items {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber()
		var item map[string]any
		if dec.Decode(&item) != nil {
			continue
		}
		msg, ok := codexAgentMessageAsUser(item)
		if !ok {
			continue
		}
		b, err := json.Marshal(msg)
		if err != nil {
			continue
		}
		items[i], changed = b, true
	}
	if !changed {
		return body, false
	}
	var err error
	if q["input"], err = json.Marshal(items); err != nil {
		return body, false
	}
	nb, err := json.Marshal(q)
	if err != nil {
		return body, false
	}
	return nb, true
}

func codexAgentMessageAsUser(item map[string]any) (map[string]any, bool) {
	if item["type"] != "agent_message" {
		return nil, false
	}
	if _, sealed := item["encrypted_content"]; sealed {
		return nil, false
	}
	parts, _ := item["content"].([]any)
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
	from, _ := item["author"].(string)
	to, _ := item["recipient"].(string)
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

// sanitizeCodexCommonParams normalizes request-level fields shared by both
// ChatGPT Codex and SIWC Responses backends:
//   - strips Chat-Completions-only stream_options.include_usage while keeping native
//     Responses stream_options keys (e.g. include_obfuscation, reasoning_summary_delivery)
//   - repairs or drops malformed tool_choice objects missing "type" (e.g. {})
//   - lowercases valid reasoning.effort values (e.g. "MINIMAL" -> "minimal")
func sanitizeCodexCommonParams(m map[string]any, siwc bool) {
	if so, ok := m["stream_options"].(map[string]any); ok {
		delete(so, "include_usage")
		if len(so) == 0 {
			delete(m, "stream_options")
		}
	}
	if tc, ok := m["tool_choice"].(map[string]any); ok {
		typ, _ := tc["type"].(string)
		if strings.TrimSpace(typ) == "" {
			if name, _ := tc["name"].(string); strings.TrimSpace(name) != "" {
				tc["type"] = "function"
			} else {
				delete(m, "tool_choice")
			}
		}
	}
	if r, ok := m["reasoning"].(map[string]any); ok {
		if effortStr, ok := r["effort"].(string); ok {
			norm := strings.ToLower(strings.TrimSpace(effortStr))
			switch norm {
			case "ultra":
				if !siwc {
					r["effort"] = "max"
				}
			case "persistent":
				if !siwc {
					// The backend names this CLI level "disabled". It still carries encrypted reasoning.
					r["effort"] = "disabled"
				}
			case "none", "minimal", "low", "medium", "high", "xhigh", "max", "disabled":
				r["effort"] = norm
			}
		}
	}
}

func applyCodexDefaults(m map[string]any, lite, hasLiteHeader bool) {
	switch m["service_tier"] {
	case "fast":
		m["service_tier"] = "priority"
	case "priority", "ultrafast":
	default:
		delete(m, "service_tier")
	}
	// Keep explicit choices, including none on title requests.
	if choice := m["tool_choice"]; choice == nil || choice == "" {
		m["tool_choice"] = "auto"
	}
	// OpenAI's Codex backend strictly rejects requests carrying the
	// X-OpenAI-Internal-Codex-Responses-Lite header unless parallel_tool_calls is false.
	if hasLiteHeader {
		m["parallel_tool_calls"] = false
	} else if _, ok := m["parallel_tool_calls"]; !ok {
		m["parallel_tool_calls"] = true
	}
	if _, ok := m["text"]; !ok {
		m["text"] = map[string]any{"verbosity": "medium"}
	}
	r, _ := m["reasoning"].(map[string]any)
	effortStr, _ := r["effort"].(string)
	switch strings.ToLower(strings.TrimSpace(effortStr)) {
	case "ultra":
		r["effort"] = "max"
	case "persistent":
		// The backend names this CLI level "disabled". It still carries encrypted reasoning.
		r["effort"] = "disabled"
	case "none":
		r["effort"] = "none"
	case "minimal", "low", "medium", "high", "xhigh", "max", "disabled":
		r["effort"] = strings.ToLower(strings.TrimSpace(effortStr))
	}
	if r["effort"] == "none" {
		delete(m, "include")
	} else {
		if r != nil && !lite {
			if _, ok := r["summary"]; !ok {
				r["summary"] = "auto"
			}
		}
		list, _ := m["include"].([]any)
		found := false
		for _, v := range list {
			if v == "reasoning.encrypted_content" {
				found = true
			}
		}
		if !found {
			m["include"] = append(list, "reasoning.encrypted_content")
		}
	}
	declareReplayedSearch(m)
}

func offersSearch(tools []any) bool {
	for _, v := range tools {
		t, _ := v.(map[string]any)
		kind, _ := t["type"].(string)
		if strings.HasPrefix(kind, "web_search") || kind == "function" && t["name"] == "web.run" {
			return true
		}
		if kind == "namespace" && t["name"] == "web" {
			inner, _ := t["tools"].([]any)
			for _, f := range inner {
				fn, _ := f.(map[string]any)
				if fn["type"] == "function" && fn["name"] == "run" {
					return true
				}
			}
		}
	}
	return false
}

// Historical searches require a declaration even if the current turn
// enables no tools. Never grant live search just for history replay.
func declareReplayedSearch(m map[string]any) {
	items, _ := m["input"].([]any)
	tools, _ := m["tools"].([]any)
	offered := len(tools) > 0
	searched := false
	var extra map[string]any
	for _, raw := range items {
		item, _ := raw.(map[string]any)
		switch item["type"] {
		case "web_search_call":
			searched = true
		case "additional_tools":
			have, _ := item["tools"].([]any)
			if offersSearch(have) {
				return
			}
			offered = offered || len(have) > 0
			if extra == nil {
				extra = item
			}
		}
	}
	if !searched || offersSearch(tools) {
		return
	}
	search := map[string]any{"type": "web_search", "external_web_access": false}
	switch {
	case extra != nil:
		have, _ := extra["tools"].([]any)
		extra["tools"] = append(have, search)
	case isCodexLite(m, items):
		m["input"] = append([]any{map[string]any{"type": "additional_tools", "role": "developer", "tools": []any{search}}}, items...)
	default:
		m["tools"] = append(tools, search)
	}
	if !offered && (m["tool_choice"] == nil || m["tool_choice"] == "auto" || m["tool_choice"] == "") {
		m["tool_choice"] = "none"
	}
}
