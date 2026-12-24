package agybridge

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	agyToolTokenBudget = 18000
	agyMinDescBytes    = 24
	agyCalledPrefix    = "[called "
)

var (
	agyToolNameValidRe = regexp.MustCompile(`^[A-Za-z0-9_.:-]+$`)
	agyCalledLineRe    = regexp.MustCompile(`^\[called ([A-Za-z0-9_.:-]+) (\{.*\}) as [A-Za-z0-9_.:-]{1,128}\]$`)
	agyExamplesBlockRe = regexp.MustCompile(`(?is)\s*\bExamples?:[\s\S]*$`)
	agyDecimalBoundRe  = regexp.MustCompile(`^\s*[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?\s*$`)
	agyNonNegIntStrRe  = regexp.MustCompile(`^\s*\d+\s*$`)
	agyNonNegIntKeys   = []string{
		"minLength", "maxLength", "minItems", "maxItems",
		"minProperties", "maxProperties", "minContains", "maxContains",
	}
	agyNumberBoundKeys = []string{
		"minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf",
	}
	agyDecorKeywords   = map[string]bool{
		"$schema":  true,
		"title":    true,
		"examples": true,
	}
)

type agyTextToolCall struct {
	ID        string
	Name      string
	Arguments string
}

// parseOpenAIToolsWithChoice converts OpenAI `tools` + `tool_choice` into sanitized,
// budget-fitted MCP tools (matching Magpie tools.mjs + tool-budget.mjs + re2-pattern.mjs).
func parseOpenAIToolsWithChoice(rawTools []any, toolChoice any) ([]agyMCPTool, error) {
	if len(rawTools) == 0 {
		return nil, nil
	}
	var selectedName string
	switch tc := toolChoice.(type) {
	case string:
		if strings.EqualFold(strings.TrimSpace(tc), "none") {
			return nil, nil
		}
	case map[string]any:
		typ, _ := tc["type"].(string)
		if strings.EqualFold(strings.TrimSpace(typ), "none") {
			return nil, nil
		}
		if strings.EqualFold(strings.TrimSpace(typ), "function") {
			if fn, ok := tc["function"].(map[string]any); ok {
				selectedName, _ = fn["name"].(string)
			}
			if selectedName == "" {
				selectedName, _ = tc["name"].(string)
			}
			selectedName = strings.TrimSpace(selectedName)
		}
	}

	seen := make(map[string]bool, len(rawTools))
	usedShort := make(map[string]bool, len(rawTools))
	out := make([]agyMCPTool, 0, len(rawTools))

	for _, raw := range rawTools {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if typ, _ := m["type"].(string); typ != "" && typ != "function" {
			return nil, fmt.Errorf("agy-tui offers function tools only; the request has a %s tool", typ)
		}
		fn := m
		if inner, ok := m["function"].(map[string]any); ok {
			fn = inner
		}
		name, _ := fn["name"].(string)
		name = strings.TrimSpace(name)
		if name == "" || !agyToolNameValidRe.MatchString(name) {
			return nil, fmt.Errorf("a tool without a valid name (%q)", name)
		}
		if seen[name] {
			return nil, fmt.Errorf("the tool %s is declared twice", name)
		}
		seen[name] = true
		if selectedName != "" && name != selectedName {
			continue
		}

		desc, _ := fn["description"].(string)
		var schemaMap map[string]any
		switch p := fn["parameters"].(type) {
		case nil:
			schemaMap = map[string]any{"type": "object", "properties": map[string]any{}}
		case map[string]any:
			schemaMap = p
		default:
			return nil, fmt.Errorf("the tool %s has a schema that isn't an object", name)
		}

		sanitized := sanitizeAgyInputSchema(schemaMap)
		if sanitized == nil {
			sanitized = map[string]any{"type": "object", "properties": map[string]any{}}
		}
		if _, hasType := sanitized["type"]; !hasType {
			sanitized["type"] = "object"
		}
		hasToolSummary := false
		if props, ok := sanitized["properties"].(map[string]any); ok {
			if _, exists := props["toolSummary"]; exists {
				hasToolSummary = true
			}
		}
		// agy injects its own required toolSummary and strips it before calling MCP;
		// remove toolSummary from required here and restore it on callback (Magpie tools.mjs:209).
		if rawRequired, ok := schemaMap["required"].([]any); ok && !hasToolSummary {
			for _, key := range rawRequired {
				if key == "toolSummary" {
					props, _ := sanitized["properties"].(map[string]any)
					if props == nil {
						props = map[string]any{}
						sanitized["properties"] = props
					}
					props["toolSummary"] = map[string]any{"type": "string"}
					hasToolSummary = true
					break
				}
			}
		}
		if reqList, ok := sanitized["required"].([]any); ok {
			filtered := make([]any, 0, len(reqList))
			for _, item := range reqList {
				if s, ok := item.(string); ok && s != "toolSummary" {
					filtered = append(filtered, s)
				}
			}
			if len(filtered) > 0 {
				sanitized["required"] = filtered
			} else {
				delete(sanitized, "required")
			}
		}

		schemaBytes, err := json.Marshal(sanitized)
		if err != nil {
			schemaBytes = []byte(`{"type":"object","properties":{}}`)
		}

		if len(name) <= toolNameRoom {
			usedShort[name] = true
		}
		out = append(out, agyMCPTool{
			OrigName:       name,
			ShortName:      name,
			Description:    desc,
			InputSchema:    schemaBytes,
			HasToolSummary: hasToolSummary,
		})
	}
	for i := range out {
		t := &out[i]
		if len(t.OrigName) <= toolNameRoom {
			continue
		}
		t.ShortName = shortToolName(t.OrigName, usedShort)
		if t.ShortName == "" {
			return nil, fmt.Errorf("no short name for the tool %s", t.OrigName)
		}
		usedShort[t.ShortName] = true
		t.Description = strings.TrimSpace("The conversation calls this tool " + t.OrigName + ". " + t.Description)
	}
	if selectedName != "" && len(out) == 0 {
		return nil, fmt.Errorf("tool_choice names %s, which the request doesn't declare", selectedName)
	}
	return fitAgyToolsBudget(out, agyToolTokenBudget), nil
}

func appendAgySchemaHint(node map[string]any, hint string) {
	if hint == "" {
		return
	}
	if d, ok := node["description"].(string); ok && strings.TrimSpace(d) != "" {
		if !strings.Contains(d, hint) {
			node["description"] = d + " (" + hint + ")"
		}
	} else {
		node["description"] = hint
	}
}

func resolveAgyPrimaryType(t any) string {
	switch v := t.(type) {
	case string:
		return v
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok && s != "null" {
				return s
			}
		}
	}
	return ""
}

func isAgyEmptyOpenObject(node map[string]any) bool {
	resolved := resolveAgyPrimaryType(node["type"])
	props, hasPropsMap := node["properties"].(map[string]any)
	implicitObj := node["type"] == nil && hasPropsMap
	if resolved != "object" && !implicitObj {
		return false
	}
	if _, hasAP := node["additionalProperties"]; hasAP {
		return false
	}
	if up, hasUP := node["unevaluatedProperties"]; hasUP && up != true {
		return false
	}
	if pp, ok := node["patternProperties"].(map[string]any); ok && len(pp) > 0 {
		return false
	}
	if node["properties"] != nil && !hasPropsMap {
		return false
	}
	if hasPropsMap && len(props) > 0 {
		return false
	}
	return true
}

const agyMaxSafeInt = 9007199254740991 // 2^53 - 1, matching JS Number.MAX_SAFE_INTEGER

func coerceAgyNonNegativeInt(value any) (int64, bool) {
	switch v := value.(type) {
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > agyMaxSafeInt || math.Trunc(v) != v {
			return 0, false
		}
		return int64(v), true
	case int:
		if v < 0 || int64(v) > agyMaxSafeInt {
			return 0, false
		}
		return int64(v), true
	case int64:
		if v < 0 || v > agyMaxSafeInt {
			return 0, false
		}
		return v, true
	case json.Number:
		f, err := v.Float64()
		if err != nil {
			return 0, false
		}
		return coerceAgyNonNegativeInt(f)
	case string:
		if !agyNonNegIntStrRe.MatchString(v) {
			return 0, false
		}
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil || n < 0 || n > agyMaxSafeInt {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

func coerceAgyFiniteNumber(value any, positiveOnly bool) (float64, bool) {
	var n float64
	switch v := value.(type) {
	case float64:
		n = v
	case int:
		n = float64(v)
	case int64:
		n = float64(v)
	case json.Number:
		return coerceAgyFiniteNumber(v.String(), positiveOnly)
	case string:
		if !agyDecimalBoundRe.MatchString(v) {
			return 0, false
		}
		parsed, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil {
			return 0, false
		}
		n = parsed
	default:
		return 0, false
	}
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return 0, false
	}
	if positiveOnly && n <= 0 {
		return 0, false
	}
	return n, true
}

// sanitizeAgyInputSchema cleans JSON Schema constructs rejected by agy's Go/RE2
// validator or Google Code Assist's Schema proto translator (matching Magpie tools.mjs).
func sanitizeAgyInputSchema(schema map[string]any) map[string]any {
	if schema == nil {
		return nil
	}
	out := make(map[string]any, len(schema))
	for k, v := range schema {
		out[k] = v
	}

	if t, ok := out["type"].(string); ok {
		out["type"] = normalizeSchemaType(t)
	}
	// Collapse union type arrays to a single non-null type (+ optional "null").
	if typeArr, ok := out["type"].([]any); ok {
		var types, nonNull []string
		nullable := false
		for _, item := range typeArr {
			s, ok := item.(string)
			if !ok {
				continue
			}
			s = normalizeSchemaType(s)
			types = append(types, s)
			if s == "null" {
				nullable = true
			} else {
				nonNull = append(nonNull, s)
			}
		}
		if len(nonNull) > 1 {
			chosen := nonNull[0]
			for _, t := range nonNull {
				if t == "array" && out["items"] != nil {
					chosen = "array"
					break
				}
				if t == "object" && (out["properties"] != nil || out["additionalProperties"] != nil) {
					chosen = "object"
				}
			}
			if nullable {
				out["type"] = []any{chosen, "null"}
			} else {
				out["type"] = chosen
			}
			appendAgySchemaHint(out, "Accepts types: "+strings.Join(types, " | "))
		} else if len(nonNull) == 1 {
			if nullable {
				out["type"] = []any{nonNull[0], "null"}
			} else {
				out["type"] = nonNull[0]
			}
		}
	}

	resolved := resolveAgyPrimaryType(out["type"])
	if resolved != "" && resolved != "array" {
		for _, k := range []string{"items", "prefixItems", "minItems", "maxItems", "minContains", "maxContains", "uniqueItems", "contains"} {
			delete(out, k)
		}
	}
	if resolved != "" && resolved != "object" {
		for _, k := range []string{"properties", "patternProperties", "required", "minProperties", "maxProperties", "dependentRequired"} {
			delete(out, k)
		}
	}

	// Coerce stringified numeric schema bounds (e.g. Gemini proto3 int64 strings) to numbers
	// and remove invalid bounds rejected by agy's Draft 2020-12 validator (agy-tui 0.1.105).
	for _, key := range agyNonNegIntKeys {
		rawVal, exists := out[key]
		if !exists {
			continue
		}
		if n, ok := coerceAgyNonNegativeInt(rawVal); ok {
			out[key] = n
		} else {
			delete(out, key)
		}
	}
	for _, key := range agyNumberBoundKeys {
		rawVal, exists := out[key]
		if !exists {
			continue
		}
		if n, ok := coerceAgyFiniteNumber(rawVal, key == "multipleOf"); ok {
			out[key] = n
		} else {
			if key == "exclusiveMinimum" && rawVal == true {
				if minNum, ok := coerceAgyFiniteNumber(out["minimum"], false); ok {
					appendAgySchemaHint(out, "Must be > "+strconv.FormatFloat(minNum, 'f', -1, 64))
				}
			} else if key == "exclusiveMaximum" && rawVal == true {
				if maxNum, ok := coerceAgyFiniteNumber(out["maximum"], false); ok {
					appendAgySchemaHint(out, "Must be < "+strconv.FormatFloat(maxNum, 'f', -1, 64))
				}
			}
			delete(out, key)
		}
	}

	// Ensure Gemini array schemas always declare items.
	if resolved == "array" && out["items"] == nil {
		out["items"] = map[string]any{"type": "string"}
	}

	// Drop empty or non-string enums (Google rejects `enum[0]: cannot be empty`).
	if enumList, ok := out["enum"].([]any); ok {
		invalid := len(enumList) == 0 || (resolved != "" && resolved != "string")
		if !invalid {
			for _, item := range enumList {
				s, ok := item.(string)
				if !ok || s == "" {
					invalid = true
					break
				}
			}
		}
		if invalid {
			if len(enumList) > 0 {
				var vals []string
				for _, item := range enumList {
					b, _ := json.Marshal(item)
					vals = append(vals, string(b))
				}
				appendAgySchemaHint(out, "Allowed values: "+strings.Join(vals, ", "))
			}
			delete(out, "enum")
		}
	}

	if cVal, hasConst := out["const"]; hasConst {
		s, isStr := cVal.(string)
		if !isStr || s == "" || (resolved != "" && resolved != "string") {
			b, _ := json.Marshal(cVal)
			appendAgySchemaHint(out, "Must equal: "+string(b))
			delete(out, "const")
		}
	}

	// Validate pattern & patternProperties against Go RE2 (same engine agy uses).
	if pat, ok := out["pattern"].(string); ok {
		if _, err := regexp.Compile(pat); err != nil {
			delete(out, "pattern")
		}
	}
	if pp, ok := out["patternProperties"].(map[string]any); ok {
		cleaned := make(map[string]any, len(pp))
		for pat, sub := range pp {
			if _, err := regexp.Compile(pat); err != nil {
				continue
			}
			if subMap, ok := sub.(map[string]any); ok {
				cleaned[pat] = sanitizeAgyInputSchema(subMap)
			} else {
				cleaned[pat] = sub
			}
		}
		if len(cleaned) > 0 {
			out["patternProperties"] = cleaned
		} else {
			delete(out, "patternProperties")
		}
	}

	if props, ok := out["properties"].(map[string]any); ok {
		cleaned := make(map[string]any, len(props))
		for k, v := range props {
			if subMap, ok := v.(map[string]any); ok {
				cleaned[k] = sanitizeAgyInputSchema(subMap)
			} else {
				cleaned[k] = v
			}
		}
		out["properties"] = cleaned
		if reqList, ok := out["required"].([]any); ok {
			var filtered []any
			for _, item := range reqList {
				if s, ok := item.(string); ok {
					if _, exists := cleaned[s]; exists {
						filtered = append(filtered, s)
					}
				}
			}
			if len(filtered) > 0 {
				out["required"] = filtered
			} else {
				delete(out, "required")
			}
		}
	}

	if ap, ok := out["additionalProperties"].(map[string]any); ok {
		out["additionalProperties"] = sanitizeAgyInputSchema(ap)
	}
	switch it := out["items"].(type) {
	case []any:
		cleaned := make([]any, len(it))
		for i, item := range it {
			if subMap, ok := item.(map[string]any); ok {
				cleaned[i] = sanitizeAgyInputSchema(subMap)
			} else {
				cleaned[i] = item
			}
		}
		out["items"] = cleaned
	case map[string]any:
		out["items"] = sanitizeAgyInputSchema(it)
	}
	for _, listKey := range []string{"prefixItems", "anyOf", "oneOf", "allOf"} {
		if arr, ok := out[listKey].([]any); ok {
			cleaned := make([]any, len(arr))
			for i, item := range arr {
				if subMap, ok := item.(map[string]any); ok {
					cleaned[i] = sanitizeAgyInputSchema(subMap)
				} else {
					cleaned[i] = item
				}
			}
			out[listKey] = cleaned
		}
	}
	for _, objKey := range []string{"not", "propertyNames", "contains", "if", "then", "else", "unevaluatedProperties", "unevaluatedItems"} {
		if subMap, ok := out[objKey].(map[string]any); ok {
			out[objKey] = sanitizeAgyInputSchema(subMap)
		}
	}
	for _, mapKey := range []string{"$defs", "definitions", "dependentSchemas"} {
		if subMap, ok := out[mapKey].(map[string]any); ok {
			cleaned := make(map[string]any, len(subMap))
			for k, v := range subMap {
				if m, ok := v.(map[string]any); ok {
					cleaned[k] = sanitizeAgyInputSchema(m)
				} else {
					cleaned[k] = v
				}
			}
			out[mapKey] = cleaned
		}
	}

	if isAgyEmptyOpenObject(out) {
		out["additionalProperties"] = true
	}
	return out
}

func agyEstimateToolTokens(tools []agyMCPTool) int {
	total := 0
	for _, t := range tools {
		b, _ := json.Marshal(map[string]any{
			"name":        t.ShortName,
			"description": t.Description,
			"inputSchema": t.InputSchema,
		})
		total += int(math.Ceil(float64(len(b)) / 3.0))
	}
	return total
}

func cutAgyDesc(text string, maxBytes int) string {
	if len(text) <= maxBytes {
		return text
	}
	bare := strings.TrimRight(agyExamplesBlockRe.ReplaceAllString(text, ""), " \t\r\n")
	if bare != "" && len(bare) <= maxBytes {
		return bare
	}
	if bare != "" {
		text = bare
	}
	if maxBytes < agyMinDescBytes {
		return ""
	}
	ellipsis := "…"
	room := maxBytes - len(ellipsis)
	if room < 4 {
		return ""
	}
	b := []byte(text)
	end := room
	if end > len(b) {
		end = len(b)
	}
	for end > 0 && !utf8.RuneStart(b[end]) {
		end--
	}
	out := string(b[:end])
	bestStop := -1
	for _, sep := range []string{". ", "; ", "。", "；"} {
		if idx := strings.LastIndex(out, sep); idx > len(out)/2 && idx > bestStop {
			bestStop = idx + len(sep)
		}
	}
	if bestStop > 0 {
		out = out[:bestStop]
	}
	return strings.TrimRight(out, " \t\r\n") + ellipsis
}

func trimSchemaNode(node any, descCap int, stripDecor bool) any {
	switch v := node.(type) {
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = trimSchemaNode(item, descCap, stripDecor)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for k, val := range v {
			if stripDecor && agyDecorKeywords[k] {
				continue
			}
			if k == "description" {
				if s, ok := val.(string); ok {
					if descCap <= 0 {
						continue
					}
					if trimmed := cutAgyDesc(s, descCap); trimmed != "" {
						out[k] = trimmed
					}
					continue
				}
			}
			if k == "properties" || k == "$defs" || k == "definitions" || k == "patternProperties" {
				if m, ok := val.(map[string]any); ok {
					sub := make(map[string]any, len(m))
					for pk, pv := range m {
						sub[pk] = trimSchemaNode(pv, descCap, stripDecor)
					}
					out[k] = sub
					continue
				}
			}
			if k == "enum" || k == "const" || k == "default" || k == "required" {
				out[k] = val
				continue
			}
			out[k] = trimSchemaNode(val, descCap, stripDecor)
		}
		return out
	default:
		return node
	}
}

// fitAgyToolsBudget trims decorative keywords and descriptions so the MCP toolbox fits
// inside agy's 20,000-token customization limit (target 18,000) without dropping whole tools.
func fitAgyToolsBudget(tools []agyMCPTool, budget int) []agyMCPTool {
	if len(tools) == 0 || agyEstimateToolTokens(tools) <= budget {
		return tools
	}
	caps := []int{1024, 512, 256, 128, 64, 32, 0}
	cur := make([]agyMCPTool, len(tools))
	copy(cur, tools)
	for _, capBytes := range caps {
		for i := range cur {
			if capBytes == 0 {
				cur[i].Description = ""
			} else {
				cur[i].Description = cutAgyDesc(cur[i].Description, capBytes*2)
			}
			var schemaObj map[string]any
			if json.Unmarshal(cur[i].InputSchema, &schemaObj) == nil && schemaObj != nil {
				trimmed := trimSchemaNode(schemaObj, capBytes, true)
				if b, err := json.Marshal(trimmed); err == nil {
					cur[i].InputSchema = b
				}
			}
		}
		if agyEstimateToolTokens(cur) <= budget {
			return cur
		}
	}
	return cur
}

// parseAgyTextCalls parses trailing `[called <name> {<json>} as <id>]` lines emitted as plain
// text by the model into structured tool calls (matching Magpie index.mjs textCalls).
func parseAgyTextCalls(text string, offered map[string]bool, parallel bool) (string, []agyTextToolCall, bool) {
	if len(offered) == 0 || text == "" {
		return "", nil, false
	}
	lines := strings.Split(strings.TrimRight(text, " \t\r\n"), "\n")
	var calls []agyTextToolCall
	for len(lines) > 0 {
		last := strings.TrimSuffix(lines[len(lines)-1], "\r")
		m := agyCalledLineRe.FindStringSubmatch(last)
		if len(m) != 3 {
			break
		}
		name := m[1]
		if !offered[name] {
			return "", nil, false
		}
		var argsObj map[string]any
		if err := json.Unmarshal([]byte(m[2]), &argsObj); err != nil || argsObj == nil {
			return "", nil, false
		}
		var randBytes [12]byte
		_, _ = rand.Read(randBytes[:])
		calls = append([]agyTextToolCall{{
			ID:        "call_" + hex.EncodeToString(randBytes[:]),
			Name:      name,
			Arguments: m[2],
		}}, calls...)
		lines = lines[:len(lines)-1]
	}
	if len(calls) == 0 {
		return "", nil, false
	}
	if len(lines) > 0 && strings.HasPrefix(lines[len(lines)-1], agyCalledPrefix) {
		return "", nil, false
	}
	if !parallel && len(calls) > 1 {
		return "", nil, false
	}
	prefix := strings.TrimRight(strings.Join(lines, "\n"), " \t\r\n")
	return prefix, calls, true
}

// heldAgyTextCallIndex returns the byte offset in text from which trailing text may be
// turning into `[called ...]` lines and should be held back until turn completion.
func heldAgyTextCallIndex(text string) int {
	at := len(text)
	end := len(text)
	for {
		start := strings.LastIndexByte(text[:end], '\n') + 1
		line := text[start:end]
		maybe := strings.HasPrefix(line, agyCalledPrefix)
		if end == len(text) && !maybe {
			maybe = strings.HasPrefix(agyCalledPrefix, line) && len(line) > 0
		}
		if !maybe {
			break
		}
		at = start
		if start == 0 {
			break
		}
		end = start - 1
	}
	for at > 0 && (text[at-1] == ' ' || text[at-1] == '\t' || text[at-1] == '\r' || text[at-1] == '\n') {
		at--
	}
	return at
}

func normalizeSchemaType(v string) string {
	switch lower := strings.ToLower(v); lower {
	case "object", "array", "string", "integer", "number", "boolean", "null":
		return lower
	}
	return v
}
