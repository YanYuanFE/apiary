package codexbridge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/google/uuid"
)

const (
	codexTurnStateTTL        = 2 * time.Hour
	codexTurnStateMaxEntries = 512
)

type codexTurnStateEntry struct {
	state string
	at    time.Time
}

// WorkerHandler serves canonical /v1/responses, /_internal/usage, /_internal/models, and /healthz
// inside a Codex Hive Pod over the pod-isolated network.
type WorkerHandler struct {
	cfg Config
	tm  *TokenManager

	modelsMu      sync.Mutex
	modelsFetched time.Time
	cachedModels  []provider.ModelOption
	basePrompts   map[string]string

	turnStateMu     sync.Mutex
	turnStates      map[string]codexTurnStateEntry // turnKey -> state
	knownTurnStates map[string]time.Time           // state -> last seen (account-ownership validation)
}

func NewWorkerHandler(cfg Config) *WorkerHandler {
	cfg.normalize()
	return &WorkerHandler{
		cfg:             cfg,
		tm:              NewTokenManager(cfg),
		basePrompts:     make(map[string]string),
		turnStates:      make(map[string]codexTurnStateEntry),
		knownTurnStates: make(map[string]time.Time),
	}
}

// extractCodexTurnKey builds a Magpie-aligned turn-scoped cache key (thread + "\x00" + turn_id)
// from X-Codex-Turn-Metadata (or body client_metadata.turn_id), falling back to cacheKey when
// no turn_id is present so a new turn never inherits a stale turn's x-codex-turn-state.
func extractCodexTurnKey(hdr http.Header, cacheKey, bodyTurnID string) string {
	turnID := strings.TrimSpace(bodyTurnID)
	if turnID == "" && hdr != nil {
		if raw := strings.TrimSpace(hdr.Get("X-Codex-Turn-Metadata")); raw != "" {
			var meta struct {
				TurnID string `json:"turn_id"`
			}
			if json.Unmarshal([]byte(raw), &meta) == nil {
				turnID = strings.TrimSpace(meta.TurnID)
			}
		}
	}
	if turnID != "" {
		return cacheKey + "\x00" + turnID
	}
	return cacheKey
}

// loadTurnState returns the cached per-account x-codex-turn-state matching Magpie codex_turnstate.go:
// if incomingState was previously issued by this account's upstream, prefer it; else return the
// cached state for turnKey if still within TTL.
func (h *WorkerHandler) loadTurnState(turnKey, incomingState string) string {
	now := time.Now()
	h.turnStateMu.Lock()
	defer h.turnStateMu.Unlock()
	if s := strings.TrimSpace(incomingState); s != "" {
		if seenAt, ok := h.knownTurnStates[s]; ok && now.Sub(seenAt) <= codexTurnStateTTL {
			h.knownTurnStates[s] = now
			return s
		}
	}
	if turnKey == "" {
		return ""
	}
	ent, ok := h.turnStates[turnKey]
	if !ok {
		return ""
	}
	if now.Sub(ent.at) > codexTurnStateTTL {
		delete(h.turnStates, turnKey)
		return ""
	}
	ent.at = now
	h.turnStates[turnKey] = ent
	return ent.state
}

// saveTurnState stores the latest per-account x-codex-turn-state returned by the ChatGPT backend.
func (h *WorkerHandler) saveTurnState(turnKey, state string) {
	state = strings.TrimSpace(state)
	if state == "" {
		return
	}
	now := time.Now()
	h.turnStateMu.Lock()
	defer h.turnStateMu.Unlock()
	if h.turnStates == nil {
		h.turnStates = make(map[string]codexTurnStateEntry)
	}
	if h.knownTurnStates == nil {
		h.knownTurnStates = make(map[string]time.Time)
	}
	if len(h.turnStates) >= codexTurnStateMaxEntries {
		for k, v := range h.turnStates {
			if now.Sub(v.at) > codexTurnStateTTL {
				delete(h.turnStates, k)
			}
		}
		for k, at := range h.knownTurnStates {
			if now.Sub(at) > codexTurnStateTTL {
				delete(h.knownTurnStates, k)
			}
		}
		if len(h.turnStates) >= codexTurnStateMaxEntries {
			var oldestKey string
			var oldestAt time.Time
			for k, v := range h.turnStates {
				if oldestKey == "" || v.at.Before(oldestAt) {
					oldestKey, oldestAt = k, v.at
				}
			}
			if oldestKey != "" {
				delete(h.turnStates, oldestKey)
			}
		}
	}
	h.knownTurnStates[state] = now
	if turnKey != "" {
		h.turnStates[turnKey] = codexTurnStateEntry{state: state, at: now}
	}
}

func (h *WorkerHandler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", h.handleHealth)
	mux.HandleFunc("/v1/responses", h.handleResponses)
	mux.HandleFunc("/v1/responses/compact", h.handleResponsesCompact)
	mux.HandleFunc("/_internal/usage", h.handleUsage)
	mux.HandleFunc("/_internal/models", h.handleModels)
}

func (h *WorkerHandler) Close() {}

func (h *WorkerHandler) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":       true,
		"provider": provider.ProviderCodex,
	})
}

func (h *WorkerHandler) handleUsage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	rep, code, err := FetchUsage(r.Context(), h.cfg, h.tm)
	if err != nil {
		writeErr(w, code, "api_error", "codex_usage_error", err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rep)
}

func (h *WorkerHandler) handleModels(w http.ResponseWriter, r *http.Request) {
	forceRefresh := r.URL.Query().Get("refresh") == "1" || r.URL.Query().Get("refresh") == "true"
	models, statusCode, err := h.fetchModels(r.Context(), forceRefresh)
	w.Header().Set("Content-Type", "application/json")
	if err != nil || len(models) == 0 {
		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		} else {
			errMsg = "codex backend returned no models"
		}
		// Match Magpie's codex_models.go: never substitute a hardcoded static fallback list
		// when live Codex model discovery fails (different ChatGPT plans expose different models,
		// and a 401 token_expired must surface clearly instead of pretending to be healthy).
		if statusCode == http.StatusUnauthorized {
			w.WriteHeader(http.StatusUnauthorized)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"models": []provider.ModelOption{},
			"source": "error",
			"error":  errMsg,
		})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"models": models,
		"source": "live",
	})
}

func (h *WorkerHandler) fetchModels(ctx context.Context, forceRefresh bool) ([]provider.ModelOption, int, error) {
	h.modelsMu.Lock()
	if !forceRefresh && time.Since(h.modelsFetched) < 10*time.Minute && len(h.cachedModels) > 0 {
		out := append([]provider.ModelOption(nil), h.cachedModels...)
		h.modelsMu.Unlock()
		return out, http.StatusOK, nil
	}
	h.modelsMu.Unlock()

	doFetch := func(forceTokenRefresh bool) ([]byte, int, error) {
		tok, accountID, err := h.tm.Token(ctx, forceTokenRefresh)
		if err != nil {
			if errors.Is(err, ErrAuthExpired) {
				return nil, http.StatusUnauthorized, err
			}
			return nil, http.StatusBadGateway, err
		}
		ver := h.cfg.effectiveCodexVersion()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.cfg.CodexBaseURL+"/models?client_version="+ver, nil)
		if err != nil {
			return nil, 0, err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		if accountID != "" {
			req.Header.Set("chatgpt-account-id", accountID)
		}
		req.Header.Set("Accept", "application/json")
		ApplyClientHeaders(req.Header, ver, h.cfg.ClientKind)

		resp, err := h.cfg.HTTPClient.Do(req)
		if err != nil {
			return nil, 0, err
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		return body, resp.StatusCode, nil
	}

	body, statusCode, err := doFetch(false)
	if err != nil {
		return nil, statusCode, err
	}
	// If the cached access_token just expired (401), force one OAuth refresh before failing.
	if statusCode == http.StatusUnauthorized {
		body, statusCode, err = doFetch(true)
		if err != nil {
			return nil, statusCode, err
		}
	}
	if statusCode != http.StatusOK {
		return nil, statusCode, fmt.Errorf("codex models HTTP %d", statusCode)
	}

	var parsed struct {
		Models []struct {
			Slug             string `json:"slug"`
			DisplayName      string `json:"display_name"`
			BaseInstructions string `json:"base_instructions"`
			ModelMessages    struct {
				Template string `json:"instructions_template"`
			} `json:"model_messages"`
		} `json:"models"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, http.StatusBadGateway, err
	}

	var models []provider.ModelOption
	prompts := make(map[string]string, len(parsed.Models))
	for _, m := range parsed.Models {
		if strings.TrimSpace(m.Slug) == "" {
			continue
		}
		name := strings.TrimSpace(m.DisplayName)
		if name == "" {
			name = m.Slug
		}
		models = append(models, provider.ModelOption{
			ID:     m.Slug,
			Name:   name,
			Family: provider.ModelPool(provider.ProviderCodex, m.Slug),
		})
		if m.ModelMessages.Template != "" {
			prompts[m.Slug] = m.ModelMessages.Template
		} else if m.BaseInstructions != "" {
			prompts[m.Slug] = m.BaseInstructions
		}
	}

	h.modelsMu.Lock()
	h.cachedModels = models
	h.modelsFetched = time.Now()
	for k, v := range prompts {
		h.basePrompts[k] = v
	}
	h.modelsMu.Unlock()
	return models, http.StatusOK, nil
}

func (h *WorkerHandler) defaultInstructions(ctx context.Context, model string) string {
	h.modelsMu.Lock()
	s := h.basePrompts[model]
	empty := h.modelsFetched.IsZero()
	h.modelsMu.Unlock()
	if s != "" {
		return s
	}
	if empty {
		mctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, _, _ = h.fetchModels(mctx, false)
		cancel()
		h.modelsMu.Lock()
		s = h.basePrompts[model]
		h.modelsMu.Unlock()
		if s != "" {
			return s
		}
	}
	return "You are a helpful coding assistant."
}

func (h *WorkerHandler) handleResponses(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "read_body_error", err.Error())
		return
	}

	scopeKey := strings.TrimSpace(r.Header.Get("X-Apiary-Gateway-Key-Id"))
	prepared, err := h.prepareResponsesRequest(r.Context(), scopeKey, rawBody)
	if err != nil {
		code := "invalid_json"
		if errors.Is(err, errPreviousResponseNotFound) {
			code = "previous_response_not_found"
		} else if errors.Is(err, errConversationUnsupported) {
			code = "unsupported_parameter"
		}
		writeErr(w, http.StatusBadRequest, "invalid_request_error", code, err.Error())
		return
	}

	cacheKey := prepared.cacheKey
	if cacheKey == "" {
		cacheKey = strings.TrimSpace(r.Header.Get("Session-Id"))
	}
	turnKey := extractCodexTurnKey(r.Header, cacheKey, prepared.turnID)
	incomingTurnState := strings.TrimSpace(r.Header.Get("X-Codex-Turn-State"))
	resp, err := h.doUpstream(r.Context(), prepared.body, cacheKey, turnKey, incomingTurnState, r.Header.Get("version"), false)
	if err != nil {
		if errors.Is(err, ErrAuthExpired) {
			writeErr(w, http.StatusUnauthorized, "authentication_error", "codex_auth_expired", err.Error())
			return
		}
		writeErr(w, http.StatusBadGateway, "api_error", "codex_upstream_error", err.Error())
		return
	}
	if resp.StatusCode == http.StatusUnauthorized {
		resp.Body.Close()
		retryResp, rerr := h.doUpstream(r.Context(), prepared.body, cacheKey, turnKey, incomingTurnState, r.Header.Get("version"), true)
		if rerr != nil {
			if errors.Is(rerr, ErrAuthExpired) {
				writeErr(w, http.StatusUnauthorized, "authentication_error", "codex_auth_expired", rerr.Error())
				return
			}
			writeErr(w, http.StatusBadGateway, "api_error", "codex_upstream_error", rerr.Error())
			return
		}
		resp = retryResp
	}
	defer resp.Body.Close()

	if quota := ParseCodexLimitHeaders(resp.Header, time.Now().UTC()); quota != nil {
		if qb, err := json.Marshal(quota); err == nil {
			w.Header().Set("X-Apiary-Quota", string(qb))
		}
	}

	if resp.StatusCode >= 400 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
		if resp.StatusCode == http.StatusBadRequest && strings.Contains(strings.ToLower(string(errBody)), "invalid_encrypted_content") {
			if strippedBody, stripped := stripAllEncryptedContentFromBody(prepared.body); stripped {
				retryResp, rerr := h.doUpstream(r.Context(), strippedBody, cacheKey, turnKey, incomingTurnState, r.Header.Get("version"), false)
				if rerr == nil {
					defer retryResp.Body.Close()
					if quota := ParseCodexLimitHeaders(retryResp.Header, time.Now().UTC()); quota != nil {
						if qb, err := json.Marshal(quota); err == nil {
							w.Header().Set("X-Apiary-Quota", string(qb))
						}
					}
					if retryResp.StatusCode >= 400 {
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(retryResp.StatusCode)
						_, _ = io.Copy(w, io.LimitReader(retryResp.Body, 2<<20))
						return
					}
					saveTurn := func(completedPayload []byte) {
						if respID, outItems := extractCompletedResponse(completedPayload); respID != "" {
							sharedPrevResponses.Save(scopeKey, respID, prepared.instructions, prepared.inputItems, outItems, time.Now())
						}
					}
					if prepared.clientStream {
						h.relaySSE(r.Context(), w, retryResp, saveTurn)
						return
					}
					h.aggregateSSEToJSON(w, retryResp, saveTurn)
					return
				}
			}
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(errBody)
		return
	}

	saveTurn := func(completedPayload []byte) {
		if respID, outItems := extractCompletedResponse(completedPayload); respID != "" {
			sharedPrevResponses.Save(scopeKey, respID, prepared.instructions, prepared.inputItems, outItems, time.Now())
		}
	}

	if prepared.clientStream {
		h.relaySSE(r.Context(), w, resp, saveTurn)
		return
	}
	h.aggregateSSEToJSON(w, resp, saveTurn)
}

// Fields rejected by ChatGPT Codex backend (/backend-api/codex/responses).
var codexDroppedFields = []string{
	"background", "conversation", "enable_thinking", "max_output_tokens", "max_tool_calls",
	"metadata", "moderation", "multi_agent", "prompt", "prompt_cache_options",
	"prompt_cache_retention", "safety_identifier", "temperature", "thinking",
	"top_logprobs", "top_p", "truncation", "user", "previous_response_id",
}

// OpenAI hosted tools refused for ChatGPT subscription tokens.
var codexHostedTools = []string{
	"image_generation", "file_search", "code_interpreter", "computer_use",
	"computer_use_preview", "computer", "mcp", "tool_search",
}

func filterCodexTools(tools []any) []any {
	return slices.DeleteFunc(tools, func(t any) bool {
		tm, _ := t.(map[string]any)
		typ, _ := tm["type"].(string)
		return slices.Contains(codexHostedTools, typ)
	})
}

var (
	errPreviousResponseNotFound = errors.New("previous_response_id not found or expired; resend full conversation input")
	errConversationUnsupported  = errors.New("Codex subscription upstream does not support stateful 'conversation'; send full input history or use previous_response_id")
)

type preparedResponses struct {
	body         []byte
	clientStream bool
	cacheKey     string
	turnID       string
	instructions string
	inputItems   []any
}

func (h *WorkerHandler) prepareResponsesBody(ctx context.Context, raw []byte) (out []byte, clientStream bool, cacheKey string, err error) {
	p, err := h.prepareResponsesRequest(ctx, "", raw)
	if err != nil {
		return nil, false, "", err
	}
	return p.body, p.clientStream, p.cacheKey, nil
}

func (h *WorkerHandler) prepareResponsesRequest(ctx context.Context, scopeKey string, raw []byte) (*preparedResponses, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil || m == nil {
		return nil, fmt.Errorf("invalid responses JSON body")
	}
	var clientStream bool
	if s, ok := m["stream"].(bool); ok {
		clientStream = s
	}
	var cacheKey string
	if k, ok := m["prompt_cache_key"].(string); ok {
		cacheKey = strings.TrimSpace(k)
	}
	var turnID string
	if cm, ok := m["client_metadata"].(map[string]any); ok {
		if tid, ok := cm["turn_id"].(string); ok {
			turnID = strings.TrimSpace(tid)
		}
	}
	if conv, hasConv := m["conversation"]; hasConv && conv != nil {
		if s, ok := conv.(string); !ok || strings.TrimSpace(s) != "" {
			return nil, errConversationUnsupported
		}
	}
	prevID, _ := m["previous_response_id"].(string)
	prevID = strings.TrimSpace(prevID)
	var restoredItems []any
	var restoredInst string
	if prevID != "" {
		items, inst, ok := sharedPrevResponses.Get(scopeKey, prevID, time.Now())
		if !ok {
			return nil, errPreviousResponseNotFound
		}
		restoredItems = items
		restoredInst = inst
	}

	for _, k := range codexDroppedFields {
		delete(m, k)
	}
	var inputSlice []any
	switch in := m["input"].(type) {
	case string:
		inputSlice = []any{
			map[string]any{
				"type": "message",
				"role": "user",
				"content": []any{
					map[string]any{"type": "input_text", "text": in},
				},
			},
		}
	case []any:
		for _, it := range in {
			item, ok := it.(map[string]any)
			if !ok {
				continue
			}
			if item["role"] == "system" {
				item["role"] = "developer"
			}
			if tools, ok := item["tools"].([]any); ok && item["type"] == "additional_tools" {
				item["tools"] = filterCodexTools(tools)
			}
		}
		inputSlice = in
	case map[string]any:
		if in["role"] == "system" {
			in["role"] = "developer"
		}
		inputSlice = []any{in}
	case nil:
		inputSlice = []any{}
	}
	if len(restoredItems) > 0 {
		combined := make([]any, 0, len(restoredItems)+len(inputSlice))
		combined = append(combined, restoredItems...)
		combined = append(combined, inputSlice...)
		inputSlice = combined
	}
	inputSlice = sanitizeCodexInputCalls(inputSlice)
	savedInputItems := inputSlice
	m["input"] = inputSlice
	sanitizeCodexEncryptedContent(m, false)
	if tools, ok := m["tools"].([]any); ok {
		if filtered := sanitizeCodexTools(tools); len(filtered) == 0 {
			delete(m, "tools")
			delete(m, "tool_choice")
		} else {
			m["tools"] = filtered
		}
	}
	model, _ := m["model"].(string)
	if _, stripped := provider.InferProvider(model); stripped != "" {
		model = stripped
		m["model"] = stripped
	}
	own, _ := m["instructions"].(string)
	if strings.TrimSpace(own) == "" && strings.TrimSpace(restoredInst) != "" {
		own = restoredInst
	}
	savedInstructions := own

	// Derive a stable prompt_cache_key (and session-id/thread-id headers) when the client
	// did not supply one, matching Magpie codex_request.go conversationKey.
	if cacheKey == "" {
		if k := codexConversationKey(own, inputSlice); k != "" {
			cacheKey = k
			m["prompt_cache_key"] = k
		}
	}

	// Align with Magpie codex_request.go:
	// Client instructions go first as a developer message, and Codex's base
	// instructions stay in their place — unless the client already sent Codex's
	// own instructions (matched by first line). A Responses Lite turn carries its
	// system prompt as developer items in input and no top-level instructions;
	// adding Codex's prompt to it would double-send ~4K tokens.
	lite := strings.TrimSpace(own) == "" && isCodexLite(m, inputSlice)
	codex := ""
	if !lite {
		codex = h.defaultInstructions(ctx, model)
	}
	if strings.TrimSpace(own) != "" {
		if firstLine(own) == firstLine(codex) {
			codex = own
		} else {
			inputSlice = append([]any{codexDeveloperMessage(own)}, inputSlice...)
		}
	}
	if codex != "" && instructionsAfterInput(model) {
		// GPT-6.2+ reads top-level instructions after input, leaving them uncached
		// on every turn. Put them first in input as a developer message instead.
		inputSlice = append([]any{codexDeveloperMessage(codex)}, inputSlice...)
		codex = ""
		delete(m, "instructions")
	}
	if inputSlice == nil {
		inputSlice = []any{}
	}
	m["input"] = inputSlice
	if codex != "" {
		m["instructions"] = codex
	} else {
		delete(m, "instructions")
	}
	// ChatGPT Codex backend requires store=false and stream=true.
	m["store"] = false
	m["stream"] = true
	b, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	return &preparedResponses{
		body:         b,
		clientStream: clientStream,
		cacheKey:     cacheKey,
		turnID:       turnID,
		instructions: savedInstructions,
		inputItems:   savedInputItems,
	}, nil
}

var gptVersionRE = regexp.MustCompile(`^gpt-(\d+)(?:\.(\d+))?(?:$|-)`)

// instructionsAfterInput reports whether model appends top-level instructions
// after input (GPT-6.2+), so instructions should be placed first in input as a
// developer message for prompt caching.
func instructionsAfterInput(model string) bool {
	if i := strings.LastIndexByte(model, '/'); i >= 0 {
		model = model[i+1:]
	}
	g := gptVersionRE.FindStringSubmatch(strings.ToLower(model))
	if g == nil {
		return false
	}
	major, _ := strconv.Atoi(g[1])
	minor, _ := strconv.Atoi(g[2])
	return major > 6 || (major == 6 && minor >= 2)
}

// isCodexLite reports whether m is a Responses Lite turn (tools in an
// additional_tools input item or reasoning.context == "all_turns").
func isCodexLite(m map[string]any, input []any) bool {
	if r, _ := m["reasoning"].(map[string]any); r["context"] == "all_turns" {
		return true
	}
	for _, raw := range input {
		if it, _ := raw.(map[string]any); it["type"] == "additional_tools" {
			return true
		}
	}
	return false
}

func codexDeveloperMessage(text string) map[string]any {
	return map[string]any{
		"type": "message",
		"role": "developer",
		"content": []any{
			map[string]any{"type": "input_text", "text": text},
		},
	}
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	return s
}

// codexConversationKey derives a deterministic UUID from the client's instructions and
// input items up through the first user message (matching Magpie codex_request.go).
func codexConversationKey(instructions string, input []any) string {
	h := sha256.New()
	h.Write([]byte(instructions))
	user := false
	for _, item := range input {
		b, _ := json.Marshal(item)
		h.Write(b)
		if it, _ := item.(map[string]any); it["role"] == "user" {
			user = true
			break
		}
	}
	if !user {
		return ""
	}
	s := hex.EncodeToString(h.Sum(nil))
	return s[:8] + "-" + s[8:12] + "-" + s[12:16] + "-" + s[16:20] + "-" + s[20:32]
}

func (h *WorkerHandler) doUpstream(ctx context.Context, body []byte, cacheKey, turnKey, incomingTurnState, clientVer string, forceRefresh bool) (*http.Response, error) {
	tok, accountID, err := h.tm.Token(ctx, forceRefresh)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.cfg.CodexBaseURL+"/responses", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if accountID != "" {
		req.Header.Set("chatgpt-account-id", accountID)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("OpenAI-Beta", "responses=experimental")
	ver := h.cfg.effectiveCodexVersion()
	if strings.TrimSpace(clientVer) != "" {
		ver = strings.TrimSpace(clientVer)
	}
	req.Header.Set("version", ver)
	req.Header.Set("x-client-request-id", uuid.NewString())
	ApplyClientHeaders(req.Header, ver, h.cfg.ClientKind)
	if cacheKey != "" {
		// ChatGPT backend locates prompt cache by session-id / thread-id headers (not underscored).
		req.Header.Set("session-id", cacheKey)
		req.Header.Set("thread-id", cacheKey)
	}
	if ts := h.loadTurnState(turnKey, incomingTurnState); ts != "" {
		req.Header.Set("x-codex-turn-state", ts)
	}
	applyCodexZstdBody(req, body)
	resp, err := h.cfg.HTTPClient.Do(req)
	if err == nil && resp != nil {
		if ts := strings.TrimSpace(resp.Header.Get("x-codex-turn-state")); ts != "" {
			h.saveTurnState(turnKey, ts)
		}
	}
	return resp, err
}

func (h *WorkerHandler) relaySSE(ctx context.Context, w http.ResponseWriter, resp *http.Response, onCompleted func([]byte)) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(resp.StatusCode)
	flusher, _ := w.(http.Flusher)

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 4<<20)

	var curEvent string
	var curData strings.Builder
	flushEvent := func() {
		data := strings.TrimSpace(curData.String())
		ev := curEvent
		curEvent = ""
		curData.Reset()
		if data == "" {
			return
		}
		if ev == "codex.rate_limits" || strings.Contains(data, `"codex.rate_limits"`) {
			if q := ParseCodexRateLimitEvent([]byte(data), time.Now().UTC()); q != nil {
				if qb, err := json.Marshal(q); err == nil {
					_, _ = fmt.Fprintf(w, ": apiary-quota %s\n\n", string(qb))
				}
			}
		}
		if ev == "response.completed" || strings.Contains(data, `"response.completed"`) {
			if onCompleted != nil {
				onCompleted([]byte(data))
			}
			if inTok, outTok, crTok := extractCompletedUsage([]byte(data)); inTok > 0 || outTok > 0 {
				_, _ = fmt.Fprintf(w, ": apiary-usage in=%d out=%d cc=0 cr=%d\n\n", inTok, outTok, crTok)
			}
		}
		if ev != "" {
			_, _ = fmt.Fprintf(w, "event: %s\n", ev)
		}
		_, _ = fmt.Fprintf(w, "data: %s\n\n", data)
		if flusher != nil {
			flusher.Flush()
		}
	}

	for scanner.Scan() {
		if ctx.Err() != nil {
			return
		}
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			flushEvent()
			continue
		}
		if after, ok := strings.CutPrefix(line, "event:"); ok {
			curEvent = strings.TrimSpace(after)
		} else if after, ok := strings.CutPrefix(line, "data:"); ok {
			if curData.Len() > 0 {
				curData.WriteByte('\n')
			}
			curData.WriteString(strings.TrimSpace(after))
		}
	}
	flushEvent()
}

func (h *WorkerHandler) aggregateSSEToJSON(w http.ResponseWriter, resp *http.Response, onCompleted func([]byte)) {
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 4<<20)

	var completedResp json.RawMessage
	var curData strings.Builder
	var curEvent string

	process := func() {
		data := strings.TrimSpace(curData.String())
		ev := curEvent
		curData.Reset()
		curEvent = ""
		if data == "" {
			return
		}
		if ev == "codex.rate_limits" || strings.Contains(data, `"codex.rate_limits"`) {
			if q := ParseCodexRateLimitEvent([]byte(data), time.Now().UTC()); q != nil {
				if qb, err := json.Marshal(q); err == nil {
					w.Header().Set("X-Apiary-Quota", string(qb))
				}
			}
		}
		var env struct {
			Type     string          `json:"type"`
			Response json.RawMessage `json:"response"`
		}
		if json.Unmarshal([]byte(data), &env) == nil && env.Type == "response.completed" && len(env.Response) > 0 {
			completedResp = env.Response
			if onCompleted != nil {
				onCompleted([]byte(data))
			}
			if inTok, outTok, crTok := extractCompletedUsage([]byte(data)); inTok > 0 || outTok > 0 {
				w.Header().Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=0,cr=%d", inTok, outTok, crTok))
			}
		}
	}

	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			process()
			continue
		}
		if after, ok := strings.CutPrefix(line, "event:"); ok {
			curEvent = strings.TrimSpace(after)
		} else if after, ok := strings.CutPrefix(line, "data:"); ok {
			if curData.Len() > 0 {
				curData.WriteByte('\n')
			}
			curData.WriteString(strings.TrimSpace(after))
		}
	}
	process()

	if len(completedResp) == 0 {
		writeErr(w, http.StatusBadGateway, "api_error", "codex_incomplete_stream", "upstream stream ended without response.completed")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(completedResp)
}

func extractCompletedUsage(data []byte) (inTok, outTok, crTok int64) {
	var env struct {
		Response struct {
			Usage struct {
				InputTokens        int64 `json:"input_tokens"`
				OutputTokens       int64 `json:"output_tokens"`
				InputTokensDetails struct {
					CachedTokens int64 `json:"cached_tokens"`
				} `json:"input_tokens_details"`
			} `json:"usage"`
		} `json:"response"`
	}
	if json.Unmarshal(data, &env) != nil {
		return 0, 0, 0
	}
	return env.Response.Usage.InputTokens, env.Response.Usage.OutputTokens, env.Response.Usage.InputTokensDetails.CachedTokens
}

func writeErr(w http.ResponseWriter, status int, typ, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{
			"type":    typ,
			"code":    code,
			"message": msg,
		},
	})
}
