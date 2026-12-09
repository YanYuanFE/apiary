package codexbridge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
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

	turnStateMu sync.Mutex
	turnStates  map[string]codexTurnStateEntry
}

func NewWorkerHandler(cfg Config) *WorkerHandler {
	cfg.normalize()
	return &WorkerHandler{
		cfg:         cfg,
		tm:          NewTokenManager(cfg),
		basePrompts: make(map[string]string),
		turnStates:  make(map[string]codexTurnStateEntry),
	}
}

// loadTurnState returns the cached per-account x-codex-turn-state for cacheKey if fresh (Magpie codex_turnstate.go).
func (h *WorkerHandler) loadTurnState(cacheKey string) string {
	if cacheKey == "" {
		return ""
	}
	now := time.Now()
	h.turnStateMu.Lock()
	defer h.turnStateMu.Unlock()
	ent, ok := h.turnStates[cacheKey]
	if !ok {
		return ""
	}
	if now.Sub(ent.at) > codexTurnStateTTL {
		delete(h.turnStates, cacheKey)
		return ""
	}
	ent.at = now
	h.turnStates[cacheKey] = ent
	return ent.state
}

// saveTurnState stores the latest per-account x-codex-turn-state returned by the ChatGPT backend.
func (h *WorkerHandler) saveTurnState(cacheKey, state string) {
	if cacheKey == "" || state == "" {
		return
	}
	now := time.Now()
	h.turnStateMu.Lock()
	defer h.turnStateMu.Unlock()
	if h.turnStates == nil {
		h.turnStates = make(map[string]codexTurnStateEntry)
	}
	if len(h.turnStates) >= codexTurnStateMaxEntries {
		for k, v := range h.turnStates {
			if now.Sub(v.at) > codexTurnStateTTL {
				delete(h.turnStates, k)
			}
		}
		if len(h.turnStates) >= codexTurnStateMaxEntries {
			// Evict oldest entry.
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
	h.turnStates[cacheKey] = codexTurnStateEntry{state: state, at: now}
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
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.cfg.CodexBaseURL+"/models?client_version="+h.cfg.CodexVersion, nil)
		if err != nil {
			return nil, 0, err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		if accountID != "" {
			req.Header.Set("chatgpt-account-id", accountID)
		}
		req.Header.Set("Accept", "application/json")
		ApplyClientHeaders(req.Header, h.cfg.CodexVersion, h.cfg.ClientKind)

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
	resp, err := h.doUpstream(r.Context(), prepared.body, cacheKey, r.Header.Get("version"), false)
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
		retryResp, rerr := h.doUpstream(r.Context(), prepared.body, cacheKey, r.Header.Get("version"), true)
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
				retryResp, rerr := h.doUpstream(r.Context(), strippedBody, cacheKey, r.Header.Get("version"), false)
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
	"background", "conversation", "max_output_tokens", "max_tool_calls", "metadata",
	"moderation", "multi_agent", "prompt", "prompt_cache_retention", "safety_identifier",
	"temperature", "top_logprobs", "top_p", "truncation", "user", "previous_response_id",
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
	inst, _ := m["instructions"].(string)
	if strings.TrimSpace(inst) == "" {
		if strings.TrimSpace(restoredInst) != "" {
			inst = restoredInst
		} else {
			inst = h.defaultInstructions(ctx, model)
		}
		m["instructions"] = inst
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
		instructions: inst,
		inputItems:   inputSlice,
	}, nil
}

func (h *WorkerHandler) doUpstream(ctx context.Context, body []byte, cacheKey, clientVer string, forceRefresh bool) (*http.Response, error) {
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
	ver := h.cfg.CodexVersion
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
		if ts := h.loadTurnState(cacheKey); ts != "" {
			req.Header.Set("x-codex-turn-state", ts)
		}
	}
	applyCodexZstdBody(req, body)
	resp, err := h.cfg.HTTPClient.Do(req)
	if err == nil && resp != nil && cacheKey != "" {
		if ts := strings.TrimSpace(resp.Header.Get("x-codex-turn-state")); ts != "" {
			h.saveTurnState(cacheKey, ts)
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
