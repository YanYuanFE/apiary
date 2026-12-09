package codexbridge

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// handleResponsesCompact implements OpenAI's unary POST /v1/responses/compact against ChatGPT's
// Codex subscription backend (which returns 404 on /responses/compact) by appending
// {"type":"compaction_trigger"} to /responses and returning a standard response.compaction object,
// matching Magpie's responses_compact.go.
func (h *WorkerHandler) handleResponsesCompact(w http.ResponseWriter, r *http.Request) {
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

	keptUserMsgs := extractCompactKeptUserMessages(prepared.inputItems)

	var m map[string]any
	if err := json.Unmarshal(prepared.body, &m); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", err.Error())
		return
	}
	withTrigger := make([]any, 0, len(prepared.inputItems)+1)
	withTrigger = append(withTrigger, prepared.inputItems...)
	withTrigger = append(withTrigger, map[string]any{"type": "compaction_trigger"})
	m["input"] = withTrigger
	m["stream"] = true
	m["store"] = false
	triggerBody, err := json.Marshal(m)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "api_error", "encode_error", err.Error())
		return
	}

	cacheKey := prepared.cacheKey
	if cacheKey == "" {
		cacheKey = strings.TrimSpace(r.Header.Get("Session-Id"))
	}
	turnKey := extractCodexTurnKey(r.Header, cacheKey, prepared.turnID)
	incomingTurnState := strings.TrimSpace(r.Header.Get("X-Codex-Turn-State"))
	resp, err := h.doUpstream(r.Context(), triggerBody, cacheKey, turnKey, incomingTurnState, r.Header.Get("version"), false)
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
		retryResp, rerr := h.doUpstream(r.Context(), triggerBody, cacheKey, turnKey, incomingTurnState, r.Header.Get("version"), true)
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
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, io.LimitReader(resp.Body, 2<<20))
		return
	}

	completed, inTok, outTok, crTok := collectCompletedFromSSE(resp.Body, w)
	if len(completed) == 0 {
		writeErr(w, http.StatusBadGateway, "api_error", "codex_incomplete_stream", "upstream compaction stream ended without response.completed")
		return
	}
	if inTok > 0 || outTok > 0 {
		w.Header().Set("X-Apiary-Usage", fmt.Sprintf("in=%d,out=%d,cc=0,cr=%d", inTok, outTok, crTok))
	}

	reply, ok := buildCompactionReply(completed, keptUserMsgs)
	if !ok {
		writeErr(w, http.StatusBadGateway, "api_error", "codex_compaction_missing", "upstream response did not include a compaction item")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(reply)
}

func collectCompletedFromSSE(body io.Reader, w http.ResponseWriter) (completed json.RawMessage, inTok, outTok, crTok int64) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 64<<10), 4<<20)
	var curEvent string
	var curData strings.Builder
	flush := func() {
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
			completed = env.Response
			inTok, outTok, crTok = extractCompletedUsage([]byte(data))
		}
	}
	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" {
			flush()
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
	flush()
	return completed, inTok, outTok, crTok
}

func extractCompactKeptUserMessages(items []any) []json.RawMessage {
	var out []json.RawMessage
	for _, it := range items {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		role, _ := m["role"].(string)
		typ, _ := m["type"].(string)
		if role == "user" && (typ == "" || typ == "message") {
			if b, err := json.Marshal(m); err == nil {
				out = append(out, b)
			}
		}
	}
	return out
}

func buildCompactionReply(completedResp json.RawMessage, kept []json.RawMessage) ([]byte, bool) {
	var parsed struct {
		ID        string            `json:"id"`
		CreatedAt json.RawMessage   `json:"created_at"`
		Output    []json.RawMessage `json:"output"`
		Usage     json.RawMessage   `json:"usage"`
	}
	if err := json.Unmarshal(completedResp, &parsed); err != nil {
		return nil, false
	}
	out := make([]json.RawMessage, 0, len(kept)+len(parsed.Output))
	out = append(out, kept...)
	added := 0
	for _, raw := range parsed.Output {
		var item struct {
			Type             string `json:"type"`
			EncryptedContent string `json:"encrypted_content"`
		}
		if json.Unmarshal(raw, &item) == nil && (item.Type == "compaction" || item.Type == "compaction_summary") && item.EncryptedContent != "" {
			out = append(out, raw)
			added++
		}
	}
	if added == 0 {
		return nil, false
	}
	id := parsed.ID
	if id == "" {
		id = fmt.Sprintf("cmp_%d", time.Now().UnixNano())
	}
	reply := map[string]any{
		"id":     id,
		"object": "response.compaction",
		"output": out,
	}
	if len(parsed.CreatedAt) > 0 && string(parsed.CreatedAt) != "null" {
		reply["created_at"] = parsed.CreatedAt
	} else {
		reply["created_at"] = time.Now().Unix()
	}
	if len(parsed.Usage) > 0 && string(parsed.Usage) != "null" {
		reply["usage"] = parsed.Usage
	}
	b, err := json.Marshal(reply)
	return b, err == nil
}
