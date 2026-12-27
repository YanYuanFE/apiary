package codexbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"strings"

	"github.com/apiary-dev/apiary/internal/provider"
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
			if nsName, _ := tm["name"].(string); strings.EqualFold(strings.TrimSpace(nsName), "collaboration") {
				// Codex built-in collaboration tools (e.g. followup_task, spawn_agent)
				// are reserved by OpenAI and must match their exact configured schema.
				// Only default missing strict to false without mutating parameters,
				// matching Magpie's codexToolStrict.
				if nested, ok := tm["tools"].([]any); ok {
					for _, n := range nested {
						if nm, ok := n.(map[string]any); ok && nm["type"] == "function" {
							if _, hasStrict := nm["strict"].(bool); !hasStrict {
								nm["strict"] = false
							}
						}
					}
				}
				continue
			}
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
	provider.NormalizeJSONSchema(schema)
	provider.ObjectRoot(schema)
	delete(schema, "not")
	schema["type"] = "object"
	if _, ok := schema["properties"].(map[string]any); !ok {
		schema["properties"] = map[string]any{}
	}
	provider.StripSchemaMetaKeys(schema)
	return schema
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
	changed := provider.StripIncludeValue(m, "output.encrypted_content")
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
			if keptParts, partsChanged := stripEncryptedContentParts(parts); partsChanged {
				it["content"] = keptParts
				changed = true
			}
		}
		if stripAll {
			if outParts, ok := it["output"].([]any); ok {
				if keptParts, partsChanged := stripEncryptedContentParts(outParts); partsChanged {
					if len(keptParts) == 0 {
						it["output"] = ""
					} else {
						it["output"] = keptParts
					}
					changed = true
				}
			}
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

func stripEncryptedContentParts(parts []any) ([]any, bool) {
	keptParts := make([]any, 0, len(parts))
	changed := false
	for _, pr := range parts {
		pm, ok := pr.(map[string]any)
		if !ok {
			keptParts = append(keptParts, pr)
			continue
		}
		if pt, _ := pm["type"].(string); pt == "encrypted_content" || pt == "encrypted_function_output" {
			changed = true
			continue
		}
		if _, hasEnc := pm["encrypted_content"]; hasEnc {
			delete(pm, "encrypted_content")
			changed = true
		}
		if _, hasEncOut := pm["encrypted_output"]; hasEncOut {
			delete(pm, "encrypted_output")
			changed = true
		}
		if nested, ok := pm["content"].([]any); ok {
			if keptNested, nestedChanged := stripEncryptedContentParts(nested); nestedChanged {
				pm["content"] = keptNested
				changed = true
			}
		}
		keptParts = append(keptParts, pm)
	}
	return keptParts, changed
}

// withoutItemSeal matches Magpie's affinity.go withoutItemSeal: strips top-level
// encrypted_content from any non-seal-carrier item (message, function_call,
// web_search_call, mcp_call, etc.) while keeping every other field intact.
func withoutItemSeal(raw []byte) ([]byte, bool) {
	if !bytes.Contains(raw, []byte("encrypted_content")) {
		return nil, false
	}
	var item map[string]json.RawMessage
	if json.Unmarshal(raw, &item) != nil {
		return nil, false
	}
	var typ string
	_ = json.Unmarshal(item["type"], &typ)
	switch typ {
	case "reasoning", "compaction", "compaction_summary", "context_compaction", "agent_message":
		return nil, false
	}
	rawEnc, ok := item["encrypted_content"]
	if !ok {
		return nil, false
	}
	var enc string
	if json.Unmarshal(rawEnc, &enc) != nil || enc == "" {
		return nil, false
	}
	delete(item, "encrypted_content")
	out, err := json.Marshal(item)
	if err != nil {
		return nil, false
	}
	return out, true
}

// withoutEncryptedFunctionOutput strips encrypted_content / encrypted_output parts
// from a function_call_output, custom_tool_call_output, or local_shell_call_output
// item (supporting both array and object output forms) while preserving readable
// text/image parts and leaving compaction items untouched.
func withoutEncryptedFunctionOutput(raw []byte) ([]byte, bool) {
	if !hasEncryptedBytes(raw) {
		return nil, false
	}
	var item map[string]json.RawMessage
	if json.Unmarshal(raw, &item) != nil {
		return nil, false
	}
	var typ string
	if json.Unmarshal(item["type"], &typ) != nil {
		return nil, false
	}
	if typ != "function_call_output" && typ != "custom_tool_call_output" && typ != "local_shell_call_output" {
		return nil, false
	}
	changed := false
	if _, hasTopEnc := item["encrypted_content"]; hasTopEnc {
		delete(item, "encrypted_content")
		changed = true
	}
	if _, hasTopEncOut := item["encrypted_output"]; hasTopEncOut {
		delete(item, "encrypted_output")
		changed = true
	}
	if rawOut, ok := item["output"]; ok && len(rawOut) > 0 && hasEncryptedBytes(rawOut) {
		var parsed any
		dec := json.NewDecoder(bytes.NewReader(rawOut))
		dec.UseNumber()
		if dec.Decode(&parsed) == nil {
			switch outVal := parsed.(type) {
			case []any:
				if kept, partsChanged := stripEncryptedContentParts(outVal); partsChanged {
					if len(kept) == 0 {
						item["output"] = json.RawMessage(`""`)
					} else if b, err := json.Marshal(kept); err == nil {
						item["output"] = b
					}
					changed = true
				}
			case map[string]any:
				pt, _ := outVal["type"].(string)
				if pt == "encrypted_content" || pt == "encrypted_function_output" {
					item["output"] = json.RawMessage(`""`)
					changed = true
				} else {
					objChanged := false
					if _, hasEnc := outVal["encrypted_content"]; hasEnc {
						delete(outVal, "encrypted_content")
						objChanged = true
					}
					if _, hasEncOut := outVal["encrypted_output"]; hasEncOut {
						delete(outVal, "encrypted_output")
						objChanged = true
					}
					if nested, ok := outVal["content"].([]any); ok {
						if keptNested, nestedChanged := stripEncryptedContentParts(nested); nestedChanged {
							outVal["content"] = keptNested
							objChanged = true
						}
					}
					if objChanged {
						if b, err := json.Marshal(outVal); err == nil {
							item["output"] = b
							changed = true
						}
					}
				}
			}
		}
	}
	if !changed {
		return nil, false
	}
	out, err := json.Marshal(item)
	if err != nil {
		return nil, false
	}
	return out, true
}

// withoutSealedAgentMessage replaces encrypted_content parts inside an
// agent_message item when it carries "Message Type: MESSAGE" or "Message Type: FINAL_ANSWER",
// leaving NEW_TASK items untouched, matching Magpie #7830.
func withoutSealedAgentMessage(raw []byte) ([]byte, bool) {
	return withoutSealedAgentMessageMode(raw, false, false)
}

func withoutSealedAgentMessageMode(raw []byte, allowNonTask, allowNewTask bool) ([]byte, bool) {
	var item map[string]json.RawMessage
	if json.Unmarshal(raw, &item) != nil {
		return nil, false
	}
	var typ string
	if json.Unmarshal(item["type"], &typ) != nil || typ != "agent_message" {
		return nil, false
	}
	hasTopEnc := false
	if rawEnc, ok := item["encrypted_content"]; ok {
		var s string
		if json.Unmarshal(rawEnc, &s) == nil && s != "" {
			hasTopEnc = true
		}
	}
	var parts []map[string]any
	if len(item["content"]) > 0 {
		dec := json.NewDecoder(bytes.NewReader(item["content"]))
		dec.UseNumber()
		_ = dec.Decode(&parts)
	}
	isMessage, isNewTask, hasSealed := false, false, hasTopEnc
	for _, p := range parts {
		switch p["type"] {
		case "input_text":
			if t, _ := p["text"].(string); strings.HasPrefix(t, "Message Type: MESSAGE\n") ||
				strings.HasPrefix(t, "Message Type: FINAL_ANSWER\n") {
				isMessage = true
			} else if strings.HasPrefix(t, "Message Type: NEW_TASK") {
				isNewTask = true
			}
		case "encrypted_content":
			if c, _ := p["encrypted_content"].(string); c != "" {
				hasSealed = true
			}
		}
	}
	allowed := isMessage || (allowNonTask && !isNewTask) || (allowNewTask && isNewTask)
	if !hasSealed || !allowed {
		return nil, false
	}
	if hasTopEnc {
		delete(item, "encrypted_content")
	}
	var author string
	_ = json.Unmarshal(item["author"], &author)
	note := sealedAgentMessageNote(author)
	if len(parts) > 0 {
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
	}
	out, err := json.Marshal(item)
	if err != nil {
		return nil, false
	}
	return out, true
}

// unreadableItemRE matches Magpie's codex_backend.go unreadableItem regex,
// extracting the specific item ID OpenAI refused to decrypt (e.g. amsg_*, rs_*).
var unreadableItemRE = regexp.MustCompile(`(?i)(?:encrypted content for item|item with id|referenced reasoning item) '?([A-Za-z]+_[A-Za-z0-9_-]+)'?`)

func withoutNamedUnreadableItem(body []byte, itemID string) ([]byte, bool) {
	var m map[string]json.RawMessage
	var items []json.RawMessage
	if json.Unmarshal(body, &m) != nil || json.Unmarshal(m["input"], &items) != nil {
		return nil, false
	}
	kept := make([]json.RawMessage, 0, len(items))
	found := false
	for _, raw := range items {
		var it struct {
			ID   string `json:"id"`
			Type string `json:"type"`
		}
		if json.Unmarshal(raw, &it) == nil && it.ID == itemID {
			found = true
			if it.Type == "agent_message" {
				if rewritten, ok := withoutSealedAgentMessageMode(raw, true, false); ok {
					kept = append(kept, rewritten)
					continue
				}
			}
			continue
		}
		kept = append(kept, raw)
	}
	if !found {
		return nil, false
	}
	m["input"], _ = json.Marshal(kept)
	out, err := json.Marshal(m)
	return out, err == nil
}

func withoutSealedAgentMessagesInBody(body []byte, allowNonTask, allowNewTask bool) ([]byte, bool) {
	var m map[string]json.RawMessage
	var items []json.RawMessage
	if json.Unmarshal(body, &m) != nil || json.Unmarshal(m["input"], &items) != nil {
		return nil, false
	}
	kept := make([]json.RawMessage, 0, len(items))
	changed := false
	for _, raw := range items {
		if rewritten, ok := withoutSealedAgentMessageMode(raw, allowNonTask, allowNewTask); ok {
			raw = rewritten
			changed = true
		}
		kept = append(kept, raw)
	}
	if !changed {
		return nil, false
	}
	m["input"], _ = json.Marshal(kept)
	out, err := json.Marshal(m)
	return out, err == nil
}

// withoutRejectedCodexContentForError aligns with Magpie's withoutUnreadable:
// when the error names a specific unreadable item ID (such as amsg_*), strip
// that item first (or strip sealed agent_message payloads when OpenAI's server-side
// amsg_* ID is not echoed in the request), and also sweep sibling foreign seals
// (reasoning, encrypted function outputs, non-compaction item seals) in the same
// retry so contentRetries is never exhausted before reaching the refused item.
func withoutRejectedCodexContentForError(body []byte, errMsg string, protectedCheckpoint bool) ([]byte, bool) {
	if sub := unreadableItemRE.FindStringSubmatch(errMsg); sub != nil {
		itemID := sub[1]
		var cur []byte
		namedChanged := false
		if out, ok := withoutNamedUnreadableItem(body, itemID); ok {
			cur, namedChanged = out, true
		} else if strings.HasPrefix(strings.ToLower(itemID), "amsg_") {
			if out, ok := withoutSealedAgentMessagesInBody(body, true, false); ok {
				cur, namedChanged = out, true
			} else if out, ok := withoutSealedAgentMessagesInBody(body, true, true); ok {
				// OpenAI explicitly refused an amsg_* item and the only remaining
				// sealed agent_message is a NEW_TASK whose ID was stripped; replace
				// its encrypted payload with the explanatory note so the retry can succeed.
				cur, namedChanged = out, true
			}
		}
		if namedChanged {
			// Also sweep sibling foreign seals in the same retry while keeping
			// any protected checkpoint intact.
			if swept, ok := withoutRejectedCodexContent(cur, true); ok {
				cur = swept
			}
			return cur, true
		}
	}
	return withoutRejectedCodexContent(body, protectedCheckpoint)
}

// Remove foreign reasoning, sealed agent_message MESSAGE/FINAL_ANSWER items,
// encrypted function_call_output parts, and top-level encrypted_content on
// non-compaction items (Magpie withoutSeals). A compaction may be the only
// copy of earlier turns, and may still be readable by this account; NEW_TASK
// agent_message items stay untouched unless explicitly refused by ID.
func withoutRejectedCodexContent(body []byte, protectedCheckpoint bool) ([]byte, bool) {
	// Only unrecognized foreign compactions can be removed. A known
	// writer's refusal must reach the caller even when all else is text.
	dropForeign := func() ([]byte, bool) {
		if protectedCheckpoint {
			return nil, false
		}
		return stripAllEncryptedContentFromBody(body)
	}
	if !bytes.Contains(body, []byte(`"reasoning"`)) && !hasEncryptedBytes(body) {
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
			case "function_call_output", "custom_tool_call_output", "local_shell_call_output":
				if rewritten, ok := withoutEncryptedFunctionOutput(raw); ok {
					raw = rewritten
					changed = true
				}
			case "compaction", "compaction_summary", "context_compaction":
				// Preserved in pass 1; handled by dropForeign when !protectedCheckpoint.
			default:
				if rewritten, ok := withoutItemSeal(raw); ok {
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
// ChatGPT Codex and SIWC Responses backends via shared provider primitives.
func sanitizeCodexCommonParams(m map[string]any, siwc bool) {
	provider.SanitizeResponsesStreamOptions(m)
	provider.SanitizeToolChoice(m)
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
			default:
				if std, ok := provider.NormalizeEffort(effortStr); ok {
					r["effort"] = std
				}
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
	default:
		if std, ok := provider.NormalizeEffort(effortStr); ok {
			r["effort"] = std
		}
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
