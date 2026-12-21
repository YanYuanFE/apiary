package codexbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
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
	if h.isSIWC() {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "unsupported_endpoint", "ChatGPT SIWC subscription does not support /v1/responses/compact")
		return
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "read_body_error", err.Error())
		return
	}

	scopeKey := strings.TrimSpace(r.Header.Get("X-Apiary-Gateway-Key-Id"))
	liteFromHeader := strings.EqualFold(strings.TrimSpace(r.Header.Get(liteHeader)), "true")
	prepared, err := h.prepareResponsesRequestWithLite(r.Context(), scopeKey, rawBody, liteFromHeader)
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
	dec := json.NewDecoder(bytes.NewReader(prepared.body))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "invalid_json", err.Error())
		return
	}
	// Keep developer instructions and Lite tools inserted by request preparation.
	input, _ := m["input"].([]any)
	m["input"] = append(input, map[string]any{"type": "compaction_trigger"})
	m["stream"] = true
	m["store"] = false
	triggerBody, err := json.Marshal(m)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "api_error", "encode_error", err.Error())
		return
	}

	resp := h.sendPreparedResponses(w, r, prepared, triggerBody)
	if resp == nil {
		return
	}
	defer resp.Body.Close()

	completed, failure := collectCompaction(r.Context(), resp.Body, w)
	if failure != nil {
		failure.WriteHTTP(w)
		return
	}
	if len(completed) == 0 {
		writeErr(w, http.StatusBadGateway, "api_error", "codex_incomplete_stream", "upstream compaction stream ended without response.completed")
		return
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

func collectCompaction(ctx context.Context, body io.Reader, w http.ResponseWriter) (json.RawMessage, *provider.StreamError) {
	terminal := collectTerminal(ctx, body, w)
	if terminal.failed {
		failure := provider.DecodeStreamError([]byte(terminal.data))
		return nil, &failure
	}
	if terminal.Type != "response.completed" && terminal.Type != "response.done" {
		return nil, nil
	}
	return terminal.Response, nil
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
