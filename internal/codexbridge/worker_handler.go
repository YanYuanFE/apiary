package codexbridge

import (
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

// WorkerHandler serves canonical /v1/responses, /_internal/usage, /_internal/models, and /healthz
// inside a Codex Hive Pod over the pod-isolated network.
type WorkerHandler struct {
	sockets socketPool
	cfg     Config
	tm      *TokenManager

	modelsMu      sync.Mutex
	modelsFetched time.Time
	cachedModels  []provider.ModelOption
	basePrompts   map[string]string

	turnStateMu     sync.Mutex
	turnStates      codexTurnCache // (gateway key, thread + turn) -> state
	knownTurnStates codexTurnCache // (gateway key, state) -> last seen

	refusedSeals    refusedSealCache     // per-(account, conversation) refused encrypted_content hashes
	routingAffinity codexRoutingAffinity // per-worker ChatGPT routing pin cookies (__oailb, __cflb)
}

func NewWorkerHandler(cfg Config) *WorkerHandler {
	cfg.normalize()
	return &WorkerHandler{
		cfg:             cfg,
		tm:              NewTokenManager(cfg),
		basePrompts:     make(map[string]string),
		turnStates:      make(codexTurnCache),
		knownTurnStates: make(codexTurnCache),
	}
}

func (h *WorkerHandler) Register(mux *http.ServeMux) {
	mux.HandleFunc("/healthz", h.handleHealth)
	mux.HandleFunc("/v1/responses", h.handleResponses)
	mux.HandleFunc("/v1/responses/compact", h.handleResponsesCompact)
	mux.HandleFunc("/_internal/usage", h.handleUsage)
	mux.HandleFunc("/_internal/models", h.handleModels)
}

func (h *WorkerHandler) Close() { h.sockets.close() }

func (h *WorkerHandler) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":       true,
		"provider": provider.ProviderCodex,
	})
}

func (h *WorkerHandler) wrapAccountHTTP(base func(*http.Client, *http.Request) (*http.Response, error)) func(*http.Client, *http.Request) (*http.Response, error) {
	return func(client *http.Client, req *http.Request) (*http.Response, error) {
		h.routingAffinity.mergeHeader(req.URL, req.Header, time.Now())
		res, err := base(client, req)
		if err == nil && res != nil && res.StatusCode >= 200 && res.StatusCode < 300 {
			h.routingAffinity.capture(req.URL, res.Header, time.Now())
		}
		return res, err
	}
}

func (h *WorkerHandler) handleUsage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	rep, code, err := fetchUsageWithDo(r.Context(), h.cfg, h.tm, h.wrapAccountHTTP(getUsage))
	if err != nil {
		setSignInHeader(w, err)
		writeErr(w, code, "api_error", "codex_usage_error", err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rep)
}

func (h *WorkerHandler) handleModels(w http.ResponseWriter, r *http.Request) {
	forceRefresh := r.URL.Query().Get("refresh") == "1" || r.URL.Query().Get("refresh") == "true"
	models, statusCode, err := h.fetchModels(r.Context(), forceRefresh, true)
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
			setSignInHeader(w, err)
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

func (h *WorkerHandler) isSIWC() bool {
	c, err := LoadCredentials(h.cfg.VolumeDir)
	return err == nil && c.IsSIWC()
}

func (h *WorkerHandler) fetchModels(ctx context.Context, forceRefresh, renew bool) ([]provider.ModelOption, int, error) {
	h.modelsMu.Lock()
	if !forceRefresh && time.Since(h.modelsFetched) < 10*time.Minute && len(h.cachedModels) > 0 {
		out := append([]provider.ModelOption(nil), h.cachedModels...)
		h.modelsMu.Unlock()
		return out, http.StatusOK, nil
	}
	h.modelsMu.Unlock()

	siwc := h.isSIWC()
	targetURL := h.cfg.CodexBaseURL + "/models?client_version=" + h.cfg.effectiveCodexVersion()
	if siwc {
		targetURL = h.cfg.SIWCAPIBaseURL + "/models"
	}
	body, statusCode, err := h.tm.fetchAccountJSON(ctx, h.cfg, targetURL, 4<<20, h.wrapAccountHTTP((*http.Client).Do), renew, true)
	if err != nil {
		return nil, statusCode, err
	}

	if siwc {
		models, hidden, perr := parseSIWCModels(body)
		if perr != nil {
			return nil, http.StatusBadGateway, perr
		}
		models = mergeSIWCWithCodexModels(models, hidden)
		h.modelsMu.Lock()
		h.cachedModels = models
		h.modelsFetched = time.Now()
		h.modelsMu.Unlock()
		return models, http.StatusOK, nil
	}

	var parsed struct {
		Models []struct {
			Slug   string `json:"slug"`
			Levels []struct {
				Effort string `json:"effort"`
			} `json:"supported_reasoning_levels"`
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
		var efforts []string
		for _, level := range m.Levels {
			if level.Effort != "" && !slices.Contains(efforts, level.Effort) {
				efforts = append(efforts, level.Effort)
			}
		}
		models = append(models, provider.ModelOption{
			Efforts: efforts,
			ID:      m.Slug,
			Name:    name,
			Family:  provider.ModelPool(provider.ProviderCodex, m.Slug),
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
	recordSharedCodexModelsFor(strings.TrimSpace(h.cfg.VolumeDir), models)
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
		// A speculative metadata lookup must not spend the generation’s refresh.
		_, _, _ = h.fetchModels(mctx, false, false)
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
	// Managed workers receive complete input. Only standalone workers need a local store.
	if r.Header.Get("X-Apiary-History") == "gateway" {
		scopeKey = ""
	}
	liteFromHeader := strings.EqualFold(strings.TrimSpace(r.Header.Get(liteHeader)), "true")
	rawProbe := r.Header.Get("X-Apiary-Raw-Probe") == "1"
	prepared, err := h.prepareResponsesRequestWithOptions(r.Context(), scopeKey, rawBody, liteFromHeader, rawProbe)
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

	resp := h.sendPreparedResponses(w, r, prepared, prepared.body)
	if resp == nil {
		return
	}
	defer resp.Body.Close()

	saveTurn := func(completedPayload []byte) {
		if scopeKey == "" {
			return
		}
		if respID, outItems := extractCompletedResponse(completedPayload); respID != "" {
			sharedPrevResponses.Save(scopeKey, respID, prepared.instructions, prepared.inputItems, outItems, time.Now())
		}
	}

	if prepared.clientStream {
		h.relaySSE(r.Context(), w, resp, saveTurn, prepared)
		return
	}
	h.aggregateSSEToJSON(w, resp, saveTurn, prepared)
}

// sendPreparedResponses applies the same retry policy to a generation and a
// compaction trigger. On success the caller owns the open response body.
// On failure the upstream error has already been sent to the caller.
func (h *WorkerHandler) sendPreparedResponses(w http.ResponseWriter, r *http.Request, prepared *preparedResponses, body []byte) *http.Response {
	cacheKey := prepared.cacheKey
	if cacheKey == "" {
		cacheKey = strings.TrimSpace(r.Header.Get("Session-Id"))
	}
	turnKey := extractCodexTurnKey(r.Header, prepared.turn.Thread, prepared.turn.Turn)
	threadID := extractCodexThreadID(r.Header, prepared.turn.Thread)
	incomingTurnState := prepared.turnState
	if incomingTurnState == "" {
		incomingTurnState = strings.TrimSpace(r.Header.Get("X-Codex-Turn-State"))
	}
	client := r.Header
	if prepared.liteMetadata {
		client = client.Clone()
		client.Set(liteHeader, "true")
	}
	protectedCheckpoint := r.Header.Get("X-Apiary-Checkpoint") == "1"
	gwKeyID := strings.TrimSpace(r.Header.Get("X-Apiary-Gateway-Key-Id"))
	var agentMsgRetried bool
	var schemaFormatRetried bool
	var preStrippedSeals bool
	// At most one retry without stale reasoning, then one without a
	// foreign compaction if that too was explicitly refused.
	contentRetries := 0
	for {
		c, err := h.tm.credentials(r.Context(), false, nil)
		sealScope := ""
		if err == nil {
			accountID := ""
			if c != nil {
				accountID = strings.TrimSpace(c.AccountID)
			}
			sealScope = sealScopeKey(accountID, gwKeyID, cacheKey, threadID)
			if !preStrippedSeals && sealScope != "" && hasEncryptedBytes(body) {
				preStrippedSeals = true
				if remembered := h.refusedSeals.lookup(sealScope, time.Now()); len(remembered) > 0 {
					if stripped, changed := withoutRememberedCodexSeals(body, remembered); changed {
						body = stripped
					}
				}
			}
		}
		var resp *http.Response
		if err == nil {
			resp, err = h.doUpstream(r.Context(), gwKeyID, body, cacheKey, turnKey, incomingTurnState, client, c)
		}
		if err != nil {
			if errors.Is(err, ErrAuthExpired) {
				setSignInHeader(w, err)
				writeErr(w, http.StatusUnauthorized, "authentication_error", "codex_auth_expired", err.Error())
			} else {
				writeErr(w, http.StatusBadGateway, "api_error", "codex_upstream_error", err.Error())
			}
			return nil
		}
		if quota := ParseCodexLimitHeaders(resp.Header, time.Now().UTC()); quota != nil {
			if qb, err := json.Marshal(quota); err == nil {
				w.Header().Set("X-Apiary-Quota", string(qb))
			}
		}
		noRetry := retryVetoed(resp.Header)
		if noRetry {
			w.Header().Set("X-Apiary-No-Retry", "1")
		}
		if resp.StatusCode < 400 {
			if !noRetry && contentRetries < 2 && hasEncryptedBytes(body) && rejectedHistoryPrelude(r.Context(), resp) {
				if stripped, changed := withoutRejectedCodexContent(body, protectedCheckpoint); changed {
					if sealScope != "" {
						if removed := diffRemovedSealHashes(body, stripped); len(removed) > 0 {
							h.refusedSeals.remember(sealScope, removed, time.Now())
						}
					}
					resp.Body.Close()
					body, contentRetries = stripped, contentRetries+1
					continue
				}
			}
			return resp
		}
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, provider.WorkerErrorLimit))
		resp.Body.Close()
		failure := provider.DecodeStreamError(errBody)
		var progress responseProgress
		if json.Valid(errBody) {
			progress.observeEnvelope(errBody)
			progress.writeHeaders(w)
		}
		if failure.NoRetry {
			w.Header().Set("X-Apiary-No-Retry", "1")
			noRetry = true
		}
		if provider.IsPolicyRefusal(failure.Code, failure.Type, failure.Message) {
			failure.MarkRefusal(w.Header())
			resp.StatusCode = http.StatusBadRequest
		} else if rejectedToken(resp.StatusCode, errBody) && !progress.started {
			// Renew for subsequent turns. Leave this 401 to the gateway so it
			// can select another account without submitting the generation twice.
			_, renewErr := h.tm.credentials(r.Context(), true, c)
			setSignInHeader(w, renewErr)
		} else if resp.StatusCode == http.StatusBadRequest && !noRetry && !agentMsgRetried && !progress.started && isUnsupportedAgentMessageError(failure.Message, errBody) {
			if rewritten, changed := withoutCodexAgentMessages(body); changed {
				body, agentMsgRetried = rewritten, true
				continue
			}
		} else if resp.StatusCode == http.StatusBadRequest && !noRetry && !schemaFormatRetried && !progress.started && isInvalidJSONSchemaFormatError(failure.Code, failure.Message, errBody) {
			if rewritten, changed := withoutCodexJSONSchemaFormat(body); changed {
				body, schemaFormatRetried = rewritten, true
				continue
			}
		} else if !noRetry && contentRetries < 2 && !progress.started && provider.RejectedHistory(failure) {
			if stripped, changed := withoutRejectedCodexContentForError(body, failure.Message, protectedCheckpoint); changed {
				if sealScope != "" {
					if removed := diffRemovedSealHashes(body, stripped); len(removed) > 0 {
						h.refusedSeals.remember(sealScope, removed, time.Now())
					}
				}
				body, contentRetries = stripped, contentRetries+1
				continue
			}
		}
		for k, v := range provider.ResponseErrorHeaders(provider.WithCarriedWait(resp.Header, errBody)) {
			w.Header().Set(k, v)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(errBody)
		return nil
	}
}

// Fields rejected by ChatGPT Codex backend (/backend-api/codex/responses).
var codexDroppedFields = []string{
	"background", "conversation", "enable_thinking", "max_output_tokens", "max_completion_tokens", "max_tool_calls",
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
	return filterToolsForMode(tools, false)
}

// filterToolsForMode drops OpenAI hosted tools refused for ChatGPT subscription tokens.
// On SIWC (api.openai.com/v1), OpenAI additionally rejects client-executed tool_search
// and top-level programmatic_tool_calling per the official preview-limitations spec.
func filterToolsForMode(tools []any, siwc bool) []any {
	return slices.DeleteFunc(tools, func(t any) bool {
		tm, _ := t.(map[string]any)
		typ, _ := tm["type"].(string)
		if siwc {
			return slices.Contains(codexHostedTools, typ) || typ == "programmatic_tool_calling"
		}
		return slices.Contains(codexHostedTools, typ) && !(typ == "tool_search" && tm["execution"] == "client")
	})
}

func codexToolsContainType(tools []any, typ string) bool {
	for _, t := range tools {
		if tm, ok := t.(map[string]any); ok {
			if got, _ := tm["type"].(string); got == typ {
				return true
			}
		}
	}
	return false
}

var (
	errPreviousResponseNotFound = errors.New("previous_response_id not found or expired; resend full conversation input")
	errConversationUnsupported  = errors.New("Codex subscription upstream does not support stateful 'conversation'; send full input history or use previous_response_id")
)

type preparedResponses struct {
	names        map[string]string
	model        string
	body         []byte
	clientStream bool
	cacheKey     string
	turn         codexTurnMetadata
	turnState    string
	liteMetadata bool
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
	return h.prepareResponsesRequestWithLite(ctx, scopeKey, raw, false)
}

func (h *WorkerHandler) prepareResponsesRequestWithLite(ctx context.Context, scopeKey string, raw []byte, liteFromHeader bool) (*preparedResponses, error) {
	return h.prepareResponsesRequestWithOptions(ctx, scopeKey, raw, liteFromHeader, false)
}

func (h *WorkerHandler) prepareResponsesRequestWithOptions(ctx context.Context, scopeKey string, raw []byte, liteFromHeader, rawProbe bool) (*preparedResponses, error) {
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
	cm, _ := m["client_metadata"].(map[string]any)
	turn := codexMetadata(cm)
	liteFlag, _ := cm[liteMetadata].(string)
	// Socket clients carry the state in the body. Let the worker validate
	// its owner before restoring it to a socket frame or HTTP header.
	turnState, _ := cm["x-codex-turn-state"].(string)
	delete(cm, "x-codex-turn-state")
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
	siwc := h.isSIWC()
	inputSlice = sanitizeCodexInputCalls(inputSlice)
	var extraTools bool
	for _, it := range inputSlice {
		item, _ := it.(map[string]any)
		if tools, ok := item["tools"].([]any); ok && (item["type"] == "additional_tools" || item["type"] == "tool_search_output") {
			filtered := sanitizeToolsForMode(tools, siwc)
			item["tools"] = filtered
			extraTools = extraTools || len(filtered) > 0
		}
	}
	savedInputItems := inputSlice
	m["input"] = inputSlice
	sanitizeCodexEncryptedContent(m, false)
	if tools, ok := m["tools"].([]any); ok {
		if filtered := sanitizeToolsForMode(tools, siwc); len(filtered) == 0 {
			delete(m, "tools")
			// A removed hosted tool cannot satisfy a required choice.
			// Lite requests may still declare tools in the input.
			if len(tools) > 0 && !extraTools && m["tool_choice"] != "none" {
				delete(m, "tool_choice")
			}
		} else {
			if len(filtered) < len(tools) {
				if tc, ok := m["tool_choice"].(map[string]any); ok {
					typ, _ := tc["type"].(string)
					dropped := slices.Contains(codexHostedTools, typ) || (siwc && typ == "programmatic_tool_calling")
					if dropped && !codexToolsContainType(filtered, typ) {
						delete(m, "tool_choice")
					}
				}
			}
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

	lite := strings.TrimSpace(own) == "" && isCodexLite(m, inputSlice)
	if rawProbe {
		// Internal quality probes send minimal instructions verbatim (matching
		// codex-probe) without injecting ~4K Codex CLI system instructions or
		// applying verbose defaults.
		if strings.TrimSpace(own) != "" {
			m["instructions"] = own
		} else {
			delete(m, "instructions")
		}
		if inputSlice == nil {
			inputSlice = []any{}
		}
		m["input"] = inputSlice
	} else if siwc {
		// SIWC hits api.openai.com/v1/responses directly with the caller's own instructions
		// (matching Magpie's siwcBody): never inject Codex's base prompt.
		if strings.TrimSpace(own) != "" {
			if instructionsAfterInput(model) {
				inputSlice = append([]any{codexDeveloperMessage(own)}, inputSlice...)
				delete(m, "instructions")
			} else {
				m["instructions"] = own
			}
		} else {
			delete(m, "instructions")
		}
		if inputSlice == nil {
			inputSlice = []any{}
		}
		m["input"] = inputSlice
	} else {
		// Align with Magpie codex_request.go:
		// Client instructions go first as a developer message, and Codex's base
		// instructions stay in their place — unless the client already sent Codex's
		// own instructions (matched by first line). A Responses Lite turn carries its
		// system prompt as developer items in input and no top-level instructions;
		// adding Codex's prompt to it would double-send ~4K tokens.
		codex := ""
		if !lite {
			codex = h.defaultInstructions(ctx, model)
		}
		if codex != "" && inputHasBaseInstructions(inputSlice, codex) {
			codex = ""
		}
		if strings.TrimSpace(own) != "" {
			if codex != "" && firstLine(own) == firstLine(codex) {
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
	}
	// ChatGPT Codex & SIWC backends require store=false and stream=true.
	m["store"] = false
	m["stream"] = true
	sanitizeCodexCommonParams(m, siwc)
	sanitizeCodexTextFormat(m)
	liteMeta := cm[liteMetadata] == true || strings.EqualFold(strings.TrimSpace(liteFlag), "true")
	hasLiteHeader := liteFromHeader || liteMeta
	if !siwc && !rawProbe {
		applyCodexDefaults(m, lite, hasLiteHeader)
	}
	names := codexToolNames(m)
	b, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	return &preparedResponses{
		names:        names,
		model:        model,
		body:         b,
		clientStream: clientStream,
		cacheKey:     cacheKey,
		turn:         turn,
		turnState:    strings.TrimSpace(turnState),
		liteMetadata: liteMeta,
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

// inputHasBaseInstructions reports whether the leading developer message(s) in
// input already carry Codex's base system instructions (as official codex-rs
// v0.180.0 places base_instructions in input[0] rather than top-level instructions).
func inputHasBaseInstructions(input []any, codex string) bool {
	want := firstLine(codex)
	if want == "" {
		return false
	}
	for _, raw := range input {
		item, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if typ, _ := item["type"].(string); typ == "additional_tools" {
			continue
		}
		role, _ := item["role"].(string)
		if role != "developer" && role != "system" {
			break
		}
		if firstLine(codexInputItemText(item["content"])) == want {
			return true
		}
	}
	return false
}

func codexInputItemText(content any) string {
	switch c := content.(type) {
	case string:
		return c
	case []any:
		var buf strings.Builder
		for _, raw := range c {
			part, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			if txt, ok := part["text"].(string); ok && strings.TrimSpace(txt) != "" {
				if buf.Len() > 0 {
					buf.WriteByte('\n')
				}
				buf.WriteString(txt)
			}
		}
		return buf.String()
	}
	return ""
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

var codexClientVersionRE = regexp.MustCompile(`\d+\.\d+\.\d+`)

func codexRoutingHint(body []byte) string {
	var meta struct {
		Model       string `json:"model"`
		ServiceTier string `json:"service_tier"`
	}
	if json.Unmarshal(body, &meta) != nil {
		return ""
	}
	model := strings.TrimSpace(meta.Model)
	if model == "" {
		return ""
	}
	if tier := strings.TrimSpace(meta.ServiceTier); tier != "" {
		return "model=" + model + ";tier=" + tier
	}
	return "model=" + model
}

func (h *WorkerHandler) doUpstream(ctx context.Context, scope string, body []byte, cacheKey, turnKey, incomingTurnState string, client http.Header, c *Credentials) (*http.Response, error) {
	if c == nil {
		var err error
		c, err = h.tm.credentials(ctx, false, nil)
		if err != nil {
			return nil, err
		}
	}
	if c.IsSIWC() {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.cfg.SIWCAPIBaseURL+"/responses", bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+c.AccessToken)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("x-client-request-id", uuid.NewString())
		if cacheKey != "" {
			req.Header.Set("session-id", cacheKey)
			req.Header.Set("thread-id", cacheKey)
		}
		return h.cfg.HTTPClient.Do(req)
	}
	tok, accountID := c.AccessToken, c.AccountID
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
	ver := h.cfg.effectiveCodexVersion()
	if requested := codexClientVersionRE.FindString(client.Get("version")); requested != "" && compareSemver(requested, ver) > 0 {
		ver = requested
	}
	req.Header.Set("x-codex-exclude", "tools,usage.attribution")
	req.Header.Set("x-codex-exclude-stream-fields", "delta.sequence_number,reasoning.added.encrypted_content")
	CopyTurnHeaders(req.Header, client)
	if cacheKey != "" {
		req.Header.Set("x-client-request-id", cacheKey)
	} else {
		req.Header.Set("x-client-request-id", uuid.NewString())
	}
	ApplyClientHeadersForAccount(req.Header, ver, h.cfg.ClientKind, h.cfg.identitySeed())
	if hint := codexRoutingHint(body); hint != "" {
		req.Header.Set("x-codex-routing-hint", hint)
	}
	if cacheKey != "" {
		// ChatGPT backend locates prompt cache by session-id / thread-id headers (not underscored).
		req.Header.Set("session-id", cacheKey)
		req.Header.Set("thread-id", cacheKey)
	}
	synthesizeMeta := client.Get("X-Apiary-Raw-Probe") != "1"
	body, _ = h.applyCodexAccountIdentityWithOptions(req, body, cacheKey, synthesizeMeta)
	if ts := h.loadTurnState(scope, turnKey, incomingTurnState); ts != "" {
		req.Header.Set("x-codex-turn-state", ts)
	}
	resp, err := h.socketResponseWithTurn(req, body, scope, turnKey)
	if resp == nil && err == nil {
		h.routingAffinity.mergeHeader(req.URL, req.Header, time.Now())
		prepareCodexHTTPBody(req, body, h.cfg.HTTPClient)
		resp, err = h.cfg.HTTPClient.Do(req)
		if err == nil && resp != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			h.routingAffinity.capture(req.URL, resp.Header, time.Now())
		}
	}
	if err == nil && resp != nil {
		if ts := strings.TrimSpace(resp.Header.Get("x-codex-turn-state")); ts != "" {
			h.saveTurnState(scope, turnKey, ts)
		}
	}
	return resp, err
}

func (h *WorkerHandler) relaySSE(ctx context.Context, w http.ResponseWriter, resp *http.Response, onCompleted func([]byte), prepared ...*preparedResponses) {
	for _, key := range []string{"Retry-After", "Retry-After-Ms"} {
		if v := resp.Header.Get(key); v != "" {
			w.Header().Set(key, v)
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(resp.StatusCode)
	flusher, _ := w.(http.Flusher)

	var ended, writeFailed bool
	var progress responseProgress
	var tail provider.ResponseTail
	if len(prepared) > 0 {
		tail.Model = prepared[0].model
	}
	readResponseEvents(ctx, resp.Body, &tail, func(e responseEvent) bool {
		e.restoreToolNames(prepared)
		ended = e.failed || provider.ResponseTerminal(e.Type)
		if e.Type == "codex.rate_limits" {
			if q := ParseCodexRateLimitEvent([]byte(e.data), time.Now().UTC()); q != nil {
				if qb, err := json.Marshal(q); err == nil {
					_, _ = fmt.Fprintf(w, ": apiary-quota %s\n\n", qb)
				}
			}
		}
		if e.Type == "response.completed" && !e.failed && !e.incomplete && len(e.Response) > 0 {
			if onCompleted != nil {
				onCompleted([]byte(e.data))
			}
		}
		progress.observe(e)
		if e.Type == "response.cancelled" && !e.failed && ctx.Err() == nil {
			// The upstream stopped of its own accord. A client interrupt has
			// its own terminal on the downstream socket and never retries.
			var meta provider.ResponseIdentity
			_ = json.Unmarshal(e.Response, &meta)
			tail.Observe(nil, meta)
			if e.Sequence != nil {
				tail.Next = max(tail.Next, *e.Sequence)
			}
			e.name = "response.failed"
			e.data = string(tail.FailureEvent(cancelledReply(progress.started)))
		}
		if ended {
			progress.writeUsageComment(w)
		}
		if e.name != "" {
			_, _ = fmt.Fprintf(w, "event: %s\n", e.name)
		}
		_, err := fmt.Fprintf(w, "data: %s\n\n", strings.ReplaceAll(e.data, "\n", "\ndata: "))
		if flusher != nil {
			flusher.Flush()
		}
		writeFailed = err != nil
		return !writeFailed
	})
	// HTTP status is already committed. Report the lost turn on the wire
	// without retrying it or replacing a terminal supplied by the upstream.
	if !ended && !writeFailed && ctx.Err() == nil {
		progress.writeUsageComment(w)
		_, _ = fmt.Fprintf(w, "event: response.failed\ndata: %s\n\n", tail.Cut())
		if flusher != nil {
			flusher.Flush()
		}
	}
}

func cancelledReply(started bool) provider.StreamError {
	return provider.StreamError{Code: "upstream_cancelled", Type: "api_error", Status: 502, Message: "ChatGPT cancelled the response before completion", NoRetry: started}
}

func (h *WorkerHandler) aggregateSSEToJSON(w http.ResponseWriter, resp *http.Response, onCompleted func([]byte), prepared ...*preparedResponses) {
	ctx := context.Background()
	if resp.Request != nil {
		ctx = resp.Request.Context()
	}
	terminal := collectTerminal(ctx, resp.Body, w, prepared...)
	if terminal.Type == "response.cancelled" && !terminal.failed && ctx.Err() == nil {
		cancelledReply(w.Header().Get("X-Apiary-No-Retry") == "1").WriteHTTP(w)
		return
	}
	if terminal.failed {
		e := provider.DecodeStreamError([]byte(terminal.data))
		if e.NoRetry {
			w.Header().Set("X-Apiary-No-Retry", "1")
		}
		headers := provider.WithWaitHeaders(resp.Header, e.RetryAfter, e.RetryAfterMs)
		e.RetryAfter, e.RetryAfterMs = headers.Get("Retry-After"), headers.Get("Retry-After-Ms")
		e.WriteHTTP(w)
		return
	}
	if len(terminal.Response) == 0 {
		writeErr(w, http.StatusBadGateway, "api_error", "codex_incomplete_stream", "upstream stream ended without response.completed")
		return
	}
	if onCompleted != nil && terminal.Type == "response.completed" && !terminal.incomplete {
		onCompleted([]byte(terminal.data))
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(terminal.Response)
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
