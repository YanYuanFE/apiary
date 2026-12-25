package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

// ---- Google Gemini API (/v1beta/models/*) ----------------------------------
//
// Aligned with Magpie (yetone/magpie internal/gateway/gemini.go):
//   GET  /v1beta/models
//   GET  /v1beta/models/{model}
//   POST /v1beta/models/{model}:generateContent
//   POST /v1beta/models/{model}:streamGenerateContent(?alt=sse)
//   POST /v1beta/models/{model}:countTokens
//
// Incoming Gemini requests are translated into OpenAI /v1/chat/completions and
// dispatched through gw.handleTurn so guard, scheduling, failover, cooldowns,
// alerts, and usage logs are shared identically with all other endpoints.

type geminiPart struct {
	Text       string `json:"text,omitempty"`
	Thought    bool   `json:"thought,omitempty"`
	Signature  string `json:"thoughtSignature,omitempty"`
	InlineData *struct {
		MimeType string `json:"mimeType"`
		Data     string `json:"data"`
	} `json:"inlineData,omitempty"`
	FileData *struct {
		MimeType string `json:"mimeType"`
		FileURI  string `json:"fileUri"`
	} `json:"fileData,omitempty"`
	ExecutableCode *struct {
		Language string `json:"language,omitempty"`
		Code     string `json:"code"`
	} `json:"executableCode,omitempty"`
	CodeExecutionResult *struct {
		Outcome string `json:"outcome,omitempty"`
		Output  string `json:"output,omitempty"`
	} `json:"codeExecutionResult,omitempty"`
	FunctionCall *struct {
		ID   string          `json:"id,omitempty"`
		Name string          `json:"name"`
		Args json.RawMessage `json:"args,omitempty"`
	} `json:"functionCall,omitempty"`
	FunctionResponse *struct {
		ID       string          `json:"id,omitempty"`
		Name     string          `json:"name"`
		Response json.RawMessage `json:"response,omitempty"`
		Parts    []geminiPart    `json:"parts,omitempty"`
	} `json:"functionResponse,omitempty"`
}

type geminiContent struct {
	Role  string       `json:"role,omitempty"`
	Parts []geminiPart `json:"parts"`
}

type geminiThinkingConfig struct {
	ThinkingBudget  *int   `json:"thinkingBudget,omitempty"`
	ThinkingLevel   string `json:"thinkingLevel,omitempty"`
	IncludeThoughts bool   `json:"includeThoughts,omitempty"`
}

type geminiRequest struct {
	Model             string          `json:"model,omitempty"`
	Stream            bool            `json:"stream,omitempty"`
	Contents          []geminiContent `json:"contents"`
	SystemInstruction json.RawMessage `json:"systemInstruction,omitempty"`
	Tools             []struct {
		FunctionDeclarations []struct {
			Name                 string          `json:"name"`
			Description          string          `json:"description,omitempty"`
			Parameters           json.RawMessage `json:"parameters,omitempty"`
			ParametersJSONSchema json.RawMessage `json:"parametersJsonSchema,omitempty"`
		} `json:"functionDeclarations,omitempty"`
	} `json:"tools,omitempty"`
	ToolConfig *struct {
		FunctionCallingConfig *struct {
			Mode                 string   `json:"mode"`
			AllowedFunctionNames []string `json:"allowedFunctionNames,omitempty"`
		} `json:"functionCallingConfig,omitempty"`
	} `json:"toolConfig,omitempty"`
	GenerationConfig *struct {
		MaxOutputTokens    int                   `json:"maxOutputTokens,omitempty"`
		Temperature        *float64              `json:"temperature,omitempty"`
		TopP               *float64              `json:"topP,omitempty"`
		StopSequences      []string              `json:"stopSequences,omitempty"`
		ResponseMimeType   string                `json:"responseMimeType,omitempty"`
		ResponseSchema     json.RawMessage       `json:"responseSchema,omitempty"`
		ResponseJSONSchema json.RawMessage       `json:"responseJsonSchema,omitempty"`
		ThinkingConfig     *geminiThinkingConfig `json:"thinkingConfig,omitempty"`
	} `json:"generationConfig,omitempty"`
}

func (tc *geminiThinkingConfig) effort() string {
	if tc == nil {
		return ""
	}
	if lvl := strings.ToLower(strings.TrimSpace(tc.ThinkingLevel)); lvl != "" {
		switch lvl {
		case "none", "off":
			return ""
		case "minimal":
			return "minimal"
		case "low":
			return "low"
		case "medium", "med":
			return "medium"
		case "high":
			return "high"
		case "max", "xhigh", "ultra":
			return "max"
		default:
			return lvl
		}
	}
	if tc.ThinkingBudget != nil {
		b := *tc.ThinkingBudget
		switch {
		case b < 0:
			return "medium"
		case b == 0:
			return ""
		case b <= 1024:
			return "low"
		case b <= 8192:
			return "medium"
		default:
			return "high"
		}
	}
	return ""
}

func geminiStatus(code int) string {
	switch code {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
		return "INVALID_ARGUMENT"
	case http.StatusUnauthorized:
		return "UNAUTHENTICATED"
	case http.StatusForbidden:
		return "PERMISSION_DENIED"
	case http.StatusNotFound:
		return "NOT_FOUND"
	case http.StatusTooManyRequests:
		return "RESOURCE_EXHAUSTED"
	case http.StatusGatewayTimeout:
		return "DEADLINE_EXCEEDED"
	case http.StatusServiceUnavailable, http.StatusBadGateway, 529:
		return "UNAVAILABLE"
	default:
		return "INTERNAL"
	}
}

func writeGeminiErr(w http.ResponseWriter, status int, errCode, msg string) {
	if status < 400 || status >= 600 {
		status = http.StatusBadGateway
	}
	if strings.TrimSpace(msg) == "" {
		msg = http.StatusText(status)
	}
	errObj := map[string]any{
		"code":    status,
		"message": msg,
		"status":  geminiStatus(status),
	}
	if strings.TrimSpace(errCode) != "" {
		errObj["details"] = []any{
			map[string]any{
				"@type":  "type.googleapis.com/google.rpc.ErrorInfo",
				"reason": strings.TrimSpace(errCode),
			},
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": errObj})
}

func geminiModelObject(m provider.ModelOption) map[string]any {
	display := strings.TrimSpace(m.Name)
	if display == "" {
		display = m.ID
	}
	desc := strings.TrimSpace(m.Family)
	if desc == "" && m.Provider != "" {
		desc = string(m.Provider)
	}
	out := map[string]any{
		"name":                       "models/" + m.ID,
		"displayName":                display,
		"description":                desc,
		"supportedGenerationMethods": []string{"generateContent", "streamGenerateContent", "countTokens"},
	}
	if m.Provider == provider.ProviderAgy {
		out["inputTokenLimit"] = provider.AgyContextLength(m.ID)
	}
	return out
}

func (gw *Gateway) listAuthorizedModels(r *http.Request) ([]provider.ModelOption, int, string, string) {
	keyRec, err := gw.Store.LookupGatewayKey(r.Context(), extractAPIKey(r))
	if err != nil {
		return nil, http.StatusUnauthorized, "invalid_api_key", "invalid or missing apiary gateway key"
	}
	var models []provider.ModelOption
	if gw.ModelsForGroupFunc != nil {
		ms, merr := gw.ModelsForGroupFunc(r.Context(), keyRec.BoundGroupID)
		if merr != nil {
			return nil, http.StatusInternalServerError, "models_error", merr.Error()
		}
		models = ms
	} else if keyRec.BoundGroupID != "" {
		models = []provider.ModelOption{}
	} else if gw.ModelsFunc != nil {
		ms, merr := gw.ModelsFunc(r.Context())
		if merr != nil {
			return nil, http.StatusInternalServerError, "models_error", merr.Error()
		}
		models = ms
	} else {
		models = provider.BuiltinModels(provider.ProviderClaudeCode)
	}
	out := make([]provider.ModelOption, 0, len(models))
	seen := make(map[string]bool, len(models))
	for _, m := range models {
		if m.ID == "" || seen[m.ID] {
			continue
		}
		prov := m.Provider
		if prov == "" {
			prov = inferProvider(m.ID)
		}
		if len(keyRec.AllowedProviders) > 0 && !slices.Contains(keyRec.AllowedProviders, string(prov)) {
			continue
		}
		seen[m.ID] = true
		out = append(out, m)
	}
	return out, 0, "", ""
}

func (gw *Gateway) handleGeminiModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeGeminiErr(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}
	models, errStatus, errCode, errMsg := gw.listAuthorizedModels(r)
	if errStatus != 0 {
		writeGeminiErr(w, errStatus, errCode, errMsg)
		return
	}
	out := make([]map[string]any, 0, len(models))
	for _, m := range models {
		out = append(out, geminiModelObject(m))
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"models": out})
}

func (gw *Gateway) handleGeminiModelCall(w http.ResponseWriter, r *http.Request) {
	rawPath := strings.TrimSpace(strings.TrimPrefix(r.URL.Path, "/v1beta/models/"))
	if rawPath == "" {
		if r.Method == http.MethodGet {
			gw.handleGeminiModels(w, r)
			return
		}
		writeGeminiErr(w, http.StatusNotFound, "not_found", "expected /v1beta/models/{model}:generateContent")
		return
	}

	// GET /v1beta/models/{model}
	if r.Method == http.MethodGet {
		models, errStatus, errCode, errMsg := gw.listAuthorizedModels(r)
		if errStatus != 0 {
			writeGeminiErr(w, errStatus, errCode, errMsg)
			return
		}
		target := strings.TrimPrefix(rawPath, "models/")
		for _, m := range models {
			if strings.EqualFold(m.ID, target) {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(geminiModelObject(m))
				return
			}
		}
		writeGeminiErr(w, http.StatusNotFound, "model_not_found", "model not found: "+target)
		return
	}

	if r.Method != http.MethodPost {
		writeGeminiErr(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
		return
	}

	// POST /v1beta/models/{model}:{method}
	colon := strings.LastIndex(rawPath, ":")
	if colon <= 0 || colon >= len(rawPath)-1 {
		writeGeminiErr(w, http.StatusNotFound, "not_found", "expected /v1beta/models/{model}:generateContent")
		return
	}
	model := strings.TrimSpace(strings.TrimPrefix(rawPath[:colon], "models/"))
	method := strings.TrimSpace(rawPath[colon+1:])
	if model == "" {
		writeGeminiErr(w, http.StatusBadRequest, "invalid_model", "model name is required")
		return
	}

	// Authenticate before reading body for countTokens; generateContent also checks in handleTurn.
	keyRec, err := gw.Store.LookupGatewayKey(r.Context(), extractAPIKey(r))
	if err != nil {
		writeGeminiErr(w, http.StatusUnauthorized, "invalid_api_key", "invalid or missing apiary gateway key")
		return
	}

	hold := bodyReservation{gw: gw}
	defer hold.release()
	inspectable, failure := hold.readHTTP(w, r)
	if failure != nil {
		writeGeminiErr(w, failure.status, failure.code, failure.msg)
		return
	}
	camelBody := geminiCamel(inspectable)

	switch method {
	case "countTokens":
		prov, _, explicitProv := provider.InferProviderExplicit(model)
		if explicitProv && len(keyRec.AllowedProviders) > 0 && !slices.Contains(keyRec.AllowedProviders, string(prov)) {
			writeGeminiErr(w, http.StatusForbidden, "provider_not_allowed", "Gateway key is not authorized for provider "+string(prov)+".")
			return
		}
		gw.handleGeminiCountTokens(w, camelBody)
		return
	case "generateContent", "streamGenerateContent":
	default:
		writeGeminiErr(w, http.StatusNotFound, "unknown_method", "unknown method "+method)
		return
	}

	stream := method == "streamGenerateContent"
	altSSE := !stream || strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("alt")), "sse")
	openAIBody, hideThoughts, err := geminiToOpenAIChat(camelBody, model, stream)
	if err != nil {
		writeGeminiErr(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	// Clone request targeting /v1/chat/completions so gw.handleTurn runs the full
	// guard, scheduler, failover, cooldown, alert, and usage pipeline.
	proxyReq := r.Clone(r.Context())
	proxyReq.URL.Path = "/v1/chat/completions"
	proxyReq.URL.RawPath = ""
	proxyReq.Header = r.Header.Clone()
	proxyReq.Header.Del("Content-Encoding")
	proxyReq.Header.Set("Content-Type", "application/json")
	proxyReq.ContentLength = int64(len(openAIBody))
	proxyReq.Body = newBytesReadCloser(openAIBody, &hold)

	adapter := newGeminiResponseAdapter(r.Context(), w, model, stream, altSSE, hideThoughts)
	if stream {
		timer := time.AfterFunc(10*time.Second, adapter.keepAlive)
		defer timer.Stop()
	}
	gw.handleTurn(adapter, proxyReq)
	adapter.Finish()
}

func (gw *Gateway) handleGeminiCountTokens(w http.ResponseWriter, camelBody []byte) {
	var wrap struct {
		Inner json.RawMessage `json:"generateContentRequest"`
	}
	if json.Unmarshal(camelBody, &wrap) == nil && len(wrap.Inner) > 0 && string(wrap.Inner) != "null" {
		camelBody = geminiCamel(wrap.Inner)
	}
	var g geminiRequest
	if err := json.Unmarshal(camelBody, &g); err != nil {
		writeGeminiErr(w, http.StatusBadRequest, "invalid_request", "invalid request: "+err.Error())
		return
	}
	total := estimateGeminiTokens(&g)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"totalTokens": total})
}

func estimateGeminiTokens(g *geminiRequest) int {
	if g == nil {
		return 0
	}
	chars := len(geminiExtractText(g.SystemInstruction))
	for _, c := range g.Contents {
		for _, p := range c.Parts {
			if !p.Thought {
				chars += len(p.Text)
			}
			if p.FunctionCall != nil {
				chars += len(p.FunctionCall.Name) + len(p.FunctionCall.Args)
			}
			if p.FunctionResponse != nil {
				chars += len(p.FunctionResponse.Name) + len(p.FunctionResponse.Response)
				for _, sp := range p.FunctionResponse.Parts {
					if !sp.Thought {
						chars += len(sp.Text)
					}
					if sp.InlineData != nil || sp.FileData != nil {
						chars += 1024 // ~256 tokens per attachment
					}
				}
			}
			if p.InlineData != nil || p.FileData != nil {
				chars += 1024
			}
			if p.ExecutableCode != nil {
				chars += len(p.ExecutableCode.Code)
			}
			if p.CodeExecutionResult != nil {
				chars += len(p.CodeExecutionResult.Output)
			}
		}
	}
	for _, t := range g.Tools {
		for _, f := range t.FunctionDeclarations {
			chars += len(f.Name) + len(f.Description) + len(f.Parameters) + len(f.ParametersJSONSchema)
		}
	}
	if chars <= 0 {
		return 0
	}
	return max(1, (chars+3)/4)
}

// ---- snake_case -> camelCase normalization (Magpie geminiCamel) -------------

var geminiOwnKeys = map[string]bool{
	"args":                 true,
	"response":             true,
	"parameters":           true,
	"parametersJsonSchema": true,
	"responseSchema":       true,
	"responseJsonSchema":   true,
	"labels":               true,
}

func geminiCamel(body []byte) []byte {
	if !bytes.ContainsRune(body, '_') {
		return body
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var v any
	if dec.Decode(&v) != nil {
		return body
	}
	changed := false
	v = geminiCamelWalk(v, &changed)
	if !changed {
		return body
	}
	out, err := json.Marshal(v)
	if err != nil {
		return body
	}
	return out
}

func geminiCamelWalk(v any, changed *bool) any {
	switch t := v.(type) {
	case []any:
		for i := range t {
			t[i] = geminiCamelWalk(t[i], changed)
		}
	case map[string]any:
		// Snapshot keys so mutating map while iterating is safe.
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		for _, k := range keys {
			val := t[k]
			nk := k
			if strings.Contains(k, "_") {
				nk = geminiSnakeToCamel(k)
			}
			if !geminiOwnKeys[nk] {
				val = geminiCamelWalk(val, changed)
			}
			if nk == k {
				t[k] = val
				continue
			}
			*changed = true
			delete(t, k)
			if _, both := t[nk]; !both {
				t[nk] = val
			}
		}
	}
	return v
}

func geminiSnakeToCamel(s string) string {
	parts := strings.Split(s, "_")
	for i := 1; i < len(parts); i++ {
		if p := parts[i]; p != "" {
			parts[i] = strings.ToUpper(p[:1]) + p[1:]
		}
	}
	return strings.Join(parts, "")
}

// ---- OpenAPI -> JSON Schema conversion (Magpie jsonSchema) ------------------

func geminiJSONSchema(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return raw
	}
	var walk func(any) any
	walk = func(v any) any {
		switch x := v.(type) {
		case map[string]any:
			out := make(map[string]any, len(x))
			for k, val := range x {
				switch k {
				case "type":
					switch t := val.(type) {
					case string:
						out[k] = strings.ToLower(t)
					case []any:
						ts := make([]any, len(t))
						for i, e := range t {
							if s, ok := e.(string); ok {
								ts[i] = strings.ToLower(s)
							} else {
								ts[i] = e
							}
						}
						out[k] = ts
					default:
						out[k] = val
					}
				case "nullable", "propertyOrdering", "example":
					// Drop Gemini/OpenAPI-only keywords.
				case "minLength", "maxLength", "minItems", "maxItems", "minProperties", "maxProperties", "minContains", "maxContains":
					if str, ok := val.(string); ok {
						if n, ok := provider.ParseSchemaNonNegIntString(str); ok {
							out[k] = n
							break
						}
					}
					out[k] = val
				case "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf":
					if str, ok := val.(string); ok {
						if num, ok := provider.ParseSchemaNumberString(str); ok {
							out[k] = num
							break
						}
					}
					out[k] = val
				case "default", "const", "enum", "examples":
					out[k] = val
				case "properties", "patternProperties", "$defs", "definitions":
					named, ok := val.(map[string]any)
					if !ok {
						out[k] = val
						break
					}
					schemas := make(map[string]any, len(named))
					for name, s := range named {
						schemas[name] = walk(s)
					}
					out[k] = schemas
				default:
					out[k] = walk(val)
				}
			}
			if x["nullable"] == true {
				if t, ok := out["type"].(string); ok && t != "null" {
					out["type"] = []any{t, "null"}
				} else if alts, ok := out["anyOf"].([]any); ok && out["type"] == nil {
					out["anyOf"] = append(alts, map[string]any{"type": "null"})
				}
			}
			return out
		case []any:
			out := make([]any, len(x))
			for i, e := range x {
				out[i] = walk(e)
			}
			return out
		}
		return v
	}
	b, err := json.Marshal(walk(v))
	if err != nil {
		return raw
	}
	return b
}

func geminiExtractText(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var c geminiContent
	if json.Unmarshal(raw, &c) != nil {
		var parts []geminiPart
		if json.Unmarshal(raw, &parts) != nil {
			return ""
		}
		c.Parts = parts
	}
	var b strings.Builder
	for _, p := range c.Parts {
		if !p.Thought && p.Text != "" {
			if b.Len() > 0 {
				b.WriteString("\n\n")
			}
			b.WriteString(p.Text)
		}
	}
	return b.String()
}

func geminiFunctionResponseText(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) == nil {
		if e, ok := m["error"]; ok && len(m) == 1 {
			var s string
			if json.Unmarshal(e, &s) == nil {
				return s
			}
			return string(e)
		}
		if o, ok := m["output"]; ok && len(m) == 1 {
			var s string
			if json.Unmarshal(o, &s) == nil {
				return s
			}
			return string(o)
		}
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	return string(raw)
}

func newGeminiID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + hex.EncodeToString(b[:])
}

// ---- Request conversion: Gemini -> OpenAI /v1/chat/completions --------------

func geminiToOpenAIChat(camelBody []byte, model string, stream bool) ([]byte, bool, error) {
	var g geminiRequest
	if err := json.Unmarshal(camelBody, &g); err != nil {
		return nil, true, fmt.Errorf("invalid request: %w", err)
	}

	hideThoughts := true
	systemText := geminiExtractText(g.SystemInstruction)
	out := map[string]any{
		"model":  model,
		"stream": stream,
	}
	if stream {
		out["stream_options"] = map[string]any{"include_usage": true}
	}

	if gc := g.GenerationConfig; gc != nil {
		if gc.MaxOutputTokens > 0 {
			out["max_tokens"] = gc.MaxOutputTokens
		}
		if gc.Temperature != nil {
			out["temperature"] = *gc.Temperature
		}
		if gc.TopP != nil {
			out["top_p"] = *gc.TopP
		}
		if len(gc.StopSequences) > 0 {
			out["stop"] = gc.StopSequences
		}
		if tc := gc.ThinkingConfig; tc != nil {
			hideThoughts = !tc.IncludeThoughts
			if eff := tc.effort(); eff != "" {
				out["reasoning_effort"] = eff
			}
		}
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(gc.ResponseMimeType)), "application/json") {
			ask := "Respond with a single JSON value and nothing else"
			var schemaRaw json.RawMessage
			if len(gc.ResponseJSONSchema) > 0 && string(gc.ResponseJSONSchema) != "null" {
				schemaRaw = geminiJSONSchema(gc.ResponseJSONSchema)
			} else if len(gc.ResponseSchema) > 0 && string(gc.ResponseSchema) != "null" {
				schemaRaw = geminiJSONSchema(gc.ResponseSchema)
			}
			if len(schemaRaw) > 0 {
				ask += ", matching this JSON schema:\n" + string(schemaRaw)
				out["response_format"] = map[string]any{
					"type": "json_schema",
					"json_schema": map[string]any{
						"name":   "response",
						"schema": schemaRaw,
					},
				}
			} else {
				out["response_format"] = map[string]any{"type": "json_object"}
			}
			if systemText != "" {
				systemText += "\n\n"
			}
			systemText += ask + "."
		}
	}

	messages := []map[string]any{}
	if systemText != "" {
		messages = append(messages, map[string]any{
			"role":    "system",
			"content": systemText,
		})
	}

	// Track functionCall IDs by name so functionResponse without id matches the
	// first unanswered call of that name (matching Magpie parseGemini).
	latestByName := map[string]string{}
	openByName := map[string][]string{}

	for _, c := range g.Contents {
		role := "user"
		if strings.EqualFold(c.Role, "model") || strings.EqualFold(c.Role, "assistant") {
			role = "assistant"
		}

		var contentParts []map[string]any
		var textOnly []string
		hasNonText := false
		var toolCalls []map[string]any
		var trailingUserParts []map[string]any

		flushRegular := func(r string) {
			if len(contentParts) == 0 && len(toolCalls) == 0 {
				return
			}
			if len(toolCalls) > 0 {
				// Tool calls must always belong to an assistant message in OpenAI schema.
				r = "assistant"
			}
			msg := map[string]any{"role": r}
			if len(contentParts) > 0 {
				if !hasNonText {
					msg["content"] = strings.Join(textOnly, "\n")
				} else {
					msg["content"] = contentParts
				}
			} else if len(toolCalls) > 0 {
				msg["content"] = nil
			}
			if len(toolCalls) > 0 {
				msg["tool_calls"] = toolCalls
			}
			messages = append(messages, msg)
			contentParts = nil
			textOnly = nil
			hasNonText = false
			toolCalls = nil
		}

		responseTurn := false
		for _, p := range c.Parts {
			switch {
			case p.FunctionResponse != nil:
				if !responseTurn {
					flushRegular(role)
					responseTurn = true
				}
				fr := p.FunctionResponse
				id := strings.TrimSpace(fr.ID)
				if id == "" {
					if q := openByName[fr.Name]; len(q) > 0 {
						id = q[0]
					} else {
						id = latestByName[fr.Name]
					}
				}
				if id == "" {
					id = newGeminiID("call_")
				}
				openByName[fr.Name] = slices.DeleteFunc(openByName[fr.Name], func(x string) bool { return x == id })

				text := geminiFunctionResponseText(fr.Response)
				var images []any
				for _, sp := range fr.Parts {
					switch {
					case sp.Text != "" && !sp.Thought:
						if strings.TrimSpace(text) != "" {
							text += "\n\n"
						}
						text += sp.Text
					case sp.InlineData != nil && sp.InlineData.Data != "":
						part := geminiInlineDataPart(sp.InlineData.MimeType, sp.InlineData.Data)
						if part["type"] == "image_url" {
							images = append(images, part)
						} else {
							trailingUserParts = append(trailingUserParts, part)
						}
					case sp.FileData != nil && sp.FileData.FileURI != "":
						part := geminiFileDataPart(sp.FileData.MimeType, sp.FileData.FileURI)
						if part["type"] == "image_url" {
							images = append(images, part)
						} else {
							trailingUserParts = append(trailingUserParts, part)
						}
					}
				}
				var content any = text
				// Bare models are resolved later. Preserve image ownership in
				// Chat so both Agy and cross-protocol IR see the original call.
				if len(images) > 0 {
					var parts []any
					if text != "" {
						parts = append(parts, map[string]any{"type": "text", "text": text})
					}
					content = append(parts, images...)
				}
				messages = append(messages, map[string]any{"role": "tool", "tool_call_id": id, "name": fr.Name, "content": content})

			case p.FunctionCall != nil:
				if responseTurn {
					if len(trailingUserParts) > 0 {
						messages = append(messages, map[string]any{"role": "user", "content": trailingUserParts})
						trailingUserParts = nil
					}
					responseTurn = false
				}
				fc := p.FunctionCall
				id := strings.TrimSpace(fc.ID)
				if id == "" {
					id = newGeminiID("call_")
				}
				latestByName[fc.Name] = id
				openByName[fc.Name] = append(openByName[fc.Name], id)
				argsStr := "{}"
				if len(fc.Args) > 0 && string(fc.Args) != "null" {
					argsStr = string(fc.Args)
				}
				toolCalls = append(toolCalls, map[string]any{
					"id":   id,
					"type": "function",
					"function": map[string]any{
						"name":      fc.Name,
						"arguments": argsStr,
					},
				})

			case p.InlineData != nil && p.InlineData.Data != "":
				part := geminiInlineDataPart(p.InlineData.MimeType, p.InlineData.Data)
				if responseTurn {
					trailingUserParts = append(trailingUserParts, part)
				} else {
					hasNonText = true
					contentParts = append(contentParts, part)
				}

			case p.FileData != nil && p.FileData.FileURI != "":
				part := geminiFileDataPart(p.FileData.MimeType, p.FileData.FileURI)
				if responseTurn {
					trailingUserParts = append(trailingUserParts, part)
				} else {
					hasNonText = true
					contentParts = append(contentParts, part)
				}

			case p.ExecutableCode != nil:
				if strings.TrimSpace(p.ExecutableCode.Code) == "" {
					continue
				}
				snippet := fmt.Sprintf("```%s\n%s\n```", p.ExecutableCode.Language, p.ExecutableCode.Code)
				if responseTurn {
					trailingUserParts = append(trailingUserParts, map[string]any{"type": "text", "text": snippet})
				} else {
					textOnly = append(textOnly, snippet)
					contentParts = append(contentParts, map[string]any{"type": "text", "text": snippet})
				}

			case p.CodeExecutionResult != nil:
				snippet := p.CodeExecutionResult.Output
				if p.CodeExecutionResult.Outcome != "" {
					snippet = fmt.Sprintf("[%s]\n%s", p.CodeExecutionResult.Outcome, snippet)
				}
				if responseTurn {
					trailingUserParts = append(trailingUserParts, map[string]any{"type": "text", "text": snippet})
				} else {
					textOnly = append(textOnly, snippet)
					contentParts = append(contentParts, map[string]any{"type": "text", "text": snippet})
				}

			case p.Thought:
				// Omit prior model thoughts from OpenAI chat history.

			case p.Text != "":
				if responseTurn {
					// Magpie #8872: trailing text after functionResponse stays on the user side.
					trailingUserParts = append(trailingUserParts, map[string]any{"type": "text", "text": p.Text})
				} else {
					textOnly = append(textOnly, p.Text)
					contentParts = append(contentParts, map[string]any{"type": "text", "text": p.Text})
				}
			}
		}

		if responseTurn {
			if len(trailingUserParts) > 0 {
				messages = append(messages, map[string]any{"role": "user", "content": trailingUserParts})
			}
		} else {
			flushRegular(role)
		}
	}

	out["messages"] = messages

	// Tools & toolConfig (Magpie ANY / VALIDATED / NONE / AUTO semantics).
	var allowedNames map[string]bool
	if g.ToolConfig != nil && g.ToolConfig.FunctionCallingConfig != nil {
		fc := g.ToolConfig.FunctionCallingConfig
		if (strings.EqualFold(fc.Mode, "ANY") || strings.EqualFold(fc.Mode, "VALIDATED")) && len(fc.AllowedFunctionNames) > 0 {
			allowedNames = make(map[string]bool, len(fc.AllowedFunctionNames))
			for _, name := range fc.AllowedFunctionNames {
				allowedNames[name] = true
			}
		}
	}

	var openAITools []map[string]any
	for _, t := range g.Tools {
		for _, f := range t.FunctionDeclarations {
			if f.Name == "" || (allowedNames != nil && !allowedNames[f.Name]) {
				continue
			}
			schema := f.ParametersJSONSchema
			if len(schema) == 0 || string(schema) == "null" {
				schema = geminiJSONSchema(f.Parameters)
			}
			fn := map[string]any{"name": f.Name}
			if f.Description != "" {
				fn["description"] = f.Description
			}
			if len(schema) > 0 && string(schema) != "null" {
				fn["parameters"] = schema
			} else {
				fn["parameters"] = json.RawMessage(`{"type":"object","properties":{}}`)
			}
			openAITools = append(openAITools, map[string]any{
				"type":     "function",
				"function": fn,
			})
		}
	}
	if len(openAITools) > 0 {
		out["tools"] = openAITools
	}

	if len(openAITools) == 0 && g.ToolConfig != nil && g.ToolConfig.FunctionCallingConfig != nil && strings.EqualFold(strings.TrimSpace(g.ToolConfig.FunctionCallingConfig.Mode), "ANY") {
		return nil, hideThoughts, fmt.Errorf("functionCallingConfig ANY requires a callable function")
	}
	if len(openAITools) > 0 && g.ToolConfig != nil && g.ToolConfig.FunctionCallingConfig != nil {
		fc := g.ToolConfig.FunctionCallingConfig
		switch strings.ToUpper(strings.TrimSpace(fc.Mode)) {
		case "NONE":
			out["tool_choice"] = "none"
		case "ANY":
			if len(fc.AllowedFunctionNames) == 1 && len(openAITools) == 1 {
				out["tool_choice"] = map[string]any{
					"type":     "function",
					"function": map[string]any{"name": fc.AllowedFunctionNames[0]},
				}
			} else {
				out["tool_choice"] = "required"
			}
		default:
			out["tool_choice"] = "auto"
		}
	}

	encoded, err := json.Marshal(out)
	if err != nil {
		return nil, hideThoughts, err
	}
	return encoded, hideThoughts, nil
}

// ---- Response translation: OpenAI /v1/chat/completions -> Gemini ------------

func stopReasonToGemini(reason string) string {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "length", "max_tokens":
		return "MAX_TOKENS"
	case "content_filter", "filter":
		return "SAFETY"
	default:
		return "STOP"
	}
}

type openAIUsage struct {
	PromptTokens        int `json:"prompt_tokens"`
	CompletionTokens    int `json:"completion_tokens"`
	TotalTokens         int `json:"total_tokens"`
	PromptTokensDetails *struct {
		CachedTokens int `json:"cached_tokens"`
	} `json:"prompt_tokens_details,omitempty"`
	CompletionTokensDetails *struct {
		ReasoningTokens int `json:"reasoning_tokens"`
	} `json:"completion_tokens_details,omitempty"`
}

func (u *openAIUsage) toGemini() map[string]any {
	if u == nil {
		return nil
	}
	var cached, reasoning int
	if u.PromptTokensDetails != nil {
		cached = u.PromptTokensDetails.CachedTokens
	}
	if u.CompletionTokensDetails != nil {
		reasoning = u.CompletionTokensDetails.ReasoningTokens
	}
	candTokens := max(u.CompletionTokens-reasoning, 0)
	total := u.TotalTokens
	if total <= 0 {
		total = u.PromptTokens + u.CompletionTokens
	}
	out := map[string]any{
		"promptTokenCount":     u.PromptTokens,
		"candidatesTokenCount": candTokens,
		"totalTokenCount":      total,
	}
	if cached > 0 {
		out["cachedContentTokenCount"] = cached
	}
	if reasoning > 0 {
		out["thoughtsTokenCount"] = reasoning
	}
	return out
}

func parseArgsObject(raw string) map[string]any {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return map[string]any{}
	}
	var obj map[string]any
	if decodeWire([]byte(trimmed), &obj) == nil && obj != nil {
		return obj
	}
	return map[string]any{"raw": trimmed}
}

type pendingStreamTool struct {
	id   string
	name string
	args strings.Builder
}

func geminiInlineDataPart(mimeType, data string) map[string]any {
	mt := strings.ToLower(strings.TrimSpace(mimeType))
	if mt == "" {
		mt = "application/octet-stream"
	}
	dataURI := "data:" + mt + ";base64," + data
	// Image and video inlineData use image_url data URIs (Agy's multimodal attachment extractor
	// also reads video/* data URIs); other binary files (PDF, audio, etc.) use OpenAI file part.
	if strings.HasPrefix(mt, "image/") || strings.HasPrefix(mt, "video/") {
		return map[string]any{
			"type":      "image_url",
			"image_url": map[string]any{"url": dataURI},
		}
	}
	return map[string]any{
		"type": "file",
		"file": map[string]any{
			"file_data": dataURI,
		},
	}
}

func geminiFileDataPart(mimeType, fileURI string) map[string]any {
	mt := strings.ToLower(strings.TrimSpace(mimeType))
	if strings.HasPrefix(mt, "image/") {
		return map[string]any{
			"type":      "image_url",
			"image_url": map[string]any{"url": fileURI},
		}
	}
	return map[string]any{
		"type": "text",
		"text": fmt.Sprintf("[file (%s): %s]", mt, fileURI),
	}
}

type geminiResponseAdapter struct {
	mu           sync.Mutex // serialize the one delayed header flush with writes
	ctx          context.Context
	dst          http.ResponseWriter
	flusher      http.Flusher
	hdr          http.Header
	model        string
	stream       bool
	altSSE       bool
	hideThoughts bool

	status           int
	wroteHeader      bool
	finished         bool
	jsonFallback     bool
	streamErrEmitted bool

	// Non-streaming, JSON-fallback, or error buffer.
	buf bytes.Buffer

	// Streaming SSE parser state.
	sseBuf       bytes.Buffer
	streamBegun  bool
	arrayCount   int
	responseID   string
	finishReason string
	sawDone      bool
	usage        *openAIUsage
	tools        map[int]*pendingStreamTool
	toolOrder    []int
}

func newGeminiResponseAdapter(ctx context.Context, dst http.ResponseWriter, model string, stream, altSSE, hideThoughts bool) *geminiResponseAdapter {
	fl, _ := dst.(http.Flusher)
	return &geminiResponseAdapter{
		ctx:          ctx,
		dst:          dst,
		flusher:      fl,
		hdr:          make(http.Header),
		model:        model,
		stream:       stream,
		altSSE:       altSSE,
		hideThoughts: hideThoughts,
		status:       http.StatusOK,
		tools:        make(map[int]*pendingStreamTool),
	}
}

func (a *geminiResponseAdapter) Header() http.Header { return a.hdr }

func (a *geminiResponseAdapter) keepAlive() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.finished || a.streamBegun || a.streamErrEmitted || a.status >= 400 || a.jsonFallback || a.ctx.Err() != nil {
		return
	}
	a.beginStream()
	if a.flusher != nil {
		a.flusher.Flush()
	}
}

func (a *geminiResponseAdapter) WriteHeader(code int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.writeHeader(code)
}
func (a *geminiResponseAdapter) writeHeader(code int) {
	if a.wroteHeader {
		return
	}
	a.status = code
	a.wroteHeader = true
	if a.stream && code < 400 {
		ct := strings.ToLower(a.hdr.Get("Content-Type"))
		if strings.Contains(ct, "application/json") && !strings.Contains(ct, "text/event-stream") {
			a.jsonFallback = true
		}
	}
}

func (a *geminiResponseAdapter) Flush() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.flusher != nil && a.streamBegun {
		a.flusher.Flush()
	}
}

func (a *geminiResponseAdapter) Write(p []byte) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.streamErrEmitted {
		return len(p), nil
	}
	if !a.wroteHeader {
		a.writeHeader(http.StatusOK)
	}
	if !a.stream || a.status >= 400 || a.jsonFallback {
		return a.buf.Write(p)
	}
	// If Content-Type was omitted and the very first bytes look like a JSON object instead of SSE,
	// buffer as a non-streaming fallback response so Finish() emits it as a single Gemini chunk.
	if !a.streamBegun && a.sseBuf.Len() == 0 && a.buf.Len() == 0 {
		trimmed := bytes.TrimSpace(p)
		if len(trimmed) > 0 && trimmed[0] == '{' {
			a.jsonFallback = true
			return a.buf.Write(p)
		}
	}
	a.sseBuf.Write(p)
	a.drainSSELines()
	return len(p), nil
}

func (a *geminiResponseAdapter) beginStream() {
	if a.streamBegun {
		return
	}
	a.streamBegun = true
	if a.responseID == "" {
		a.responseID = newGeminiID("resp_")
	}
	if a.altSSE {
		a.dst.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		a.dst.Header().Set("Cache-Control", "no-cache")
		a.dst.Header().Set("Connection", "keep-alive")
		a.dst.WriteHeader(http.StatusOK)
	} else {
		a.dst.Header().Set("Content-Type", "application/json; charset=utf-8")
		a.dst.WriteHeader(http.StatusOK)
		_, _ = a.dst.Write([]byte("["))
	}
}

func (a *geminiResponseAdapter) emitStreamObj(obj map[string]any) {
	a.beginStream()
	b, err := json.Marshal(obj)
	if err != nil {
		return
	}
	if a.altSSE {
		_, _ = a.dst.Write([]byte("data: "))
		_, _ = a.dst.Write(b)
		_, _ = a.dst.Write([]byte("\n\n"))
	} else {
		if a.arrayCount > 0 {
			_, _ = a.dst.Write([]byte(",\n"))
		}
		a.arrayCount++
		_, _ = a.dst.Write(b)
	}
	if a.flusher != nil {
		a.flusher.Flush()
	}
}

func (a *geminiResponseAdapter) emitChunk(parts []map[string]any, finish string, usage map[string]any) {
	if len(parts) == 0 && finish == "" && usage == nil {
		return
	}
	if parts == nil {
		parts = []map[string]any{}
	}
	cand := map[string]any{
		"content": map[string]any{
			"role":  "model",
			"parts": parts,
		},
		"index": 0,
	}
	if finish != "" {
		cand["finishReason"] = finish
	}
	msg := map[string]any{
		"candidates":   []map[string]any{cand},
		"modelVersion": a.model,
		"responseId":   a.responseID,
	}
	if usage != nil {
		msg["usageMetadata"] = usage
	}
	a.emitStreamObj(msg)
}

func (a *geminiResponseAdapter) flushPendingTools() {
	if len(a.toolOrder) == 0 {
		return
	}
	parts := make([]map[string]any, 0, len(a.toolOrder))
	for _, idx := range a.toolOrder {
		t := a.tools[idx]
		if t == nil || t.name == "" {
			continue
		}
		id := t.id
		if id == "" {
			id = newGeminiID("call_")
		}
		parts = append(parts, map[string]any{
			"functionCall": map[string]any{
				"id":   id,
				"name": t.name,
				"args": parseArgsObject(t.args.String()),
			},
		})
	}
	a.tools = make(map[int]*pendingStreamTool)
	a.toolOrder = nil
	if len(parts) > 0 {
		a.emitChunk(parts, "", nil)
	}
}

func (a *geminiResponseAdapter) drainSSELines() {
	for {
		raw := a.sseBuf.Bytes()
		idx := bytes.IndexByte(raw, '\n')
		if idx < 0 {
			return
		}
		line := strings.TrimSpace(string(raw[:idx]))
		a.sseBuf.Next(idx + 1)
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		data, ok := strings.CutPrefix(line, "data:")
		if !ok {
			continue
		}
		data = strings.TrimSpace(data)
		if data == "[DONE]" {
			a.sawDone = true
			continue
		}
		if data == "" {
			continue
		}
		a.handleStreamJSON(data)
	}
}

// Before the first part, the error owns the HTTP response. Once the
// stream has begun the same information belongs in a Google RPC event.
func (a *geminiResponseAdapter) fail(e provider.StreamError, reason string) {
	if a.streamErrEmitted {
		return
	}
	a.streamErrEmitted = true
	h := provider.WithWaitHeaders(a.hdr, e.RetryAfter, e.RetryAfterMs)
	wait := provider.ParseRetryAfter(provider.ResponseErrorHeaders(h), time.Now())
	secs := int(math.Ceil(wait.Seconds()))
	if secs <= 0 {
		secs = e.ResetsInSeconds
	}
	if !a.streamBegun {
		if secs > 0 {
			a.dst.Header().Set("Retry-After", strconv.Itoa(secs))
		}
		writeGeminiErr(a.dst, e.Status, reason, e.Message)
		return
	}
	errorObj := map[string]any{"code": e.Status, "message": e.Message, "status": geminiStatus(e.Status)}
	var details []any
	if reason != "" {
		details = append(details, map[string]any{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": reason})
	}
	if secs > 0 {
		details = append(details, map[string]any{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": strconv.Itoa(secs) + "s"})
	}
	if len(details) > 0 {
		errorObj["details"] = details
	}
	a.emitStreamObj(map[string]any{"error": errorObj})
}

func (a *geminiResponseAdapter) handleStreamJSON(payload string) {
	if a.streamErrEmitted {
		return
	}
	var chunk struct {
		ID    string       `json:"id"`
		Model string       `json:"model"`
		Usage *openAIUsage `json:"usage,omitempty"`
		Error *struct {
			Code    any    `json:"code"`
			Message string `json:"message"`
		} `json:"error,omitempty"`
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Delta        struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
				Reasoning        string `json:"reasoning"`
				ToolCalls        []struct {
					Index    int    `json:"index"`
					ID       string `json:"id"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if json.Unmarshal([]byte(payload), &chunk) != nil {
		return
	}
	if chunk.ID != "" && a.responseID == "" {
		a.responseID = chunk.ID
	}
	if chunk.Model != "" {
		a.model = chunk.Model
	}
	if chunk.Error != nil {
		e := provider.DecodeStreamError([]byte(payload))
		if v, ok := chunk.Error.Code.(float64); ok && v >= 400 && v < 600 {
			e.Status = int(v)
		}
		reason, _ := chunk.Error.Code.(string)
		a.fail(e, reason)
		return
	}
	if chunk.Usage != nil {
		a.usage = chunk.Usage
	}
	if len(chunk.Choices) == 0 {
		return
	}
	c0 := chunk.Choices[0]
	thoughtDelta := c0.Delta.ReasoningContent
	if thoughtDelta == "" {
		thoughtDelta = c0.Delta.Reasoning
	}
	if thoughtDelta != "" && !a.hideThoughts {
		a.flushPendingTools()
		a.emitChunk([]map[string]any{{"text": thoughtDelta, "thought": true}}, "", nil)
	}
	if c0.Delta.Content != "" {
		a.flushPendingTools()
		a.emitChunk([]map[string]any{{"text": c0.Delta.Content}}, "", nil)
	}
	for _, tc := range c0.Delta.ToolCalls {
		entry := a.tools[tc.Index]
		if entry == nil {
			entry = &pendingStreamTool{}
			a.tools[tc.Index] = entry
			a.toolOrder = append(a.toolOrder, tc.Index)
		}
		if tc.ID != "" {
			entry.id = tc.ID
		}
		if tc.Function.Name != "" {
			entry.name = tc.Function.Name
		}
		if tc.Function.Arguments != "" {
			entry.args.WriteString(tc.Function.Arguments)
		}
	}
	if c0.FinishReason != "" {
		a.finishReason = c0.FinishReason
	}
}

func (a *geminiResponseAdapter) Finish() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.finished {
		return
	}
	a.finished = true

	// Copy Retry-After header on 429/503 if present.
	if ra := a.hdr.Get("Retry-After"); !a.streamBegun && !a.streamErrEmitted && ra != "" {
		a.dst.Header().Set("Retry-After", ra)
	}

	// Guard against handleTurn returning early without writing (e.g. client cancel during queue).
	if !a.wroteHeader {
		if a.ctx != nil && a.ctx.Err() != nil {
			return
		}
		writeGeminiErr(a.dst, http.StatusBadGateway, "empty_upstream_response", "upstream returned no response")
		return
	}

	if a.status >= 400 {
		code, msg := parseUpstreamErrorBody(a.buf.Bytes())
		e := provider.DecodeStreamError(a.buf.Bytes())
		e.Status, e.Message = a.status, msg
		a.fail(e, code)
		if !a.altSSE && a.streamBegun {
			_, _ = a.dst.Write([]byte("]"))
		}
		return
	}

	if a.stream && !a.jsonFallback {
		if a.sseBuf.Len() > 0 {
			a.sseBuf.WriteByte('\n')
			a.drainSSELines()
		}
		if !a.streamErrEmitted && !a.sawDone && a.finishReason == "" && (a.ctx == nil || a.ctx.Err() == nil) {
			a.handleStreamJSON(`{"error":{"code":"upstream_stream_incomplete","message":"Upstream chat ended before its terminal event"}}`)
		}
		if !a.streamErrEmitted && (a.ctx == nil || a.ctx.Err() == nil) {
			a.beginStream()
			a.flushPendingTools()
			a.emitChunk(nil, stopReasonToGemini(a.finishReason), a.usage.toGemini())
		}
		if !a.altSSE && a.streamBegun {
			_, _ = a.dst.Write([]byte("]"))
			if a.flusher != nil {
				a.flusher.Flush()
			}
		}
		return
	}

	// Non-streaming (or JSON-fallback on :streamGenerateContent) OpenAI chat.completion -> Gemini response.
	var resp struct {
		ID      string       `json:"id"`
		Model   string       `json:"model"`
		Usage   *openAIUsage `json:"usage,omitempty"`
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
				Reasoning        string `json:"reasoning"`
				ToolCalls        []struct {
					ID       string `json:"id"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(a.buf.Bytes(), &resp); err != nil {
		writeGeminiErr(a.dst, http.StatusBadGateway, "upstream_decode_error", "failed to decode upstream response")
		return
	}
	model := resp.Model
	if model == "" {
		model = a.model
	}
	id := resp.ID
	if id == "" {
		id = newGeminiID("resp_")
	}
	parts := []map[string]any{}
	finishReason := "STOP"
	if len(resp.Choices) > 0 {
		c0 := resp.Choices[0]
		finishReason = stopReasonToGemini(c0.FinishReason)
		thoughtText := c0.Message.ReasoningContent
		if thoughtText == "" {
			thoughtText = c0.Message.Reasoning
		}
		if thoughtText != "" && !a.hideThoughts {
			parts = append(parts, map[string]any{"text": thoughtText, "thought": true})
		}
		if c0.Message.Content != "" {
			parts = append(parts, map[string]any{"text": c0.Message.Content})
		}
		for _, tc := range c0.Message.ToolCalls {
			tcID := tc.ID
			if tcID == "" {
				tcID = newGeminiID("call_")
			}
			parts = append(parts, map[string]any{
				"functionCall": map[string]any{
					"id":   tcID,
					"name": tc.Function.Name,
					"args": parseArgsObject(tc.Function.Arguments),
				},
			})
		}
	}
	out := map[string]any{
		"candidates": []map[string]any{
			{
				"content": map[string]any{
					"role":  "model",
					"parts": parts,
				},
				"finishReason": finishReason,
				"index":        0,
			},
		},
		"modelVersion": model,
		"responseId":   id,
	}
	if u := resp.Usage.toGemini(); u != nil {
		out["usageMetadata"] = u
	}
	if a.stream {
		a.responseID = id
		a.model = model
		a.emitStreamObj(out)
		if !a.altSSE {
			_, _ = a.dst.Write([]byte("]"))
			if a.flusher != nil {
				a.flusher.Flush()
			}
		}
		return
	}
	a.dst.Header().Set("Content-Type", "application/json")
	a.dst.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(a.dst).Encode(out)
}
