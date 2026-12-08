package gateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

const maxSSEPeekBytes = 512 << 10

// classifyStreamFailureStatus maps an upstream SSE response.failed / error payload
// to a canonical HTTP status code, matching Magpie's streamStatus (fallback.go):
//   - client/request validation errors (e.g. json_object, context_length_exceeded) -> 400
//   - upstream server overload (server_is_overloaded) -> 529
//   - billing / credit exhaustion -> 402
//   - rate limit / quota exhaustion -> 429
//   - all other upstream stream failures -> 502
func classifyStreamFailureStatus(errCode, errMsg string) int {
	l := strings.ToLower(strings.TrimSpace(errCode + " " + errMsg))
	switch {
	case strings.Contains(l, "context_length"),
		strings.Contains(l, "too long"),
		strings.Contains(l, "invalid_request"),
		strings.Contains(l, "invalid_value"),
		strings.Contains(l, "missing_required"),
		strings.Contains(l, "must contain the word"),
		strings.Contains(l, "json_object"),
		strings.Contains(l, "unsupported_value"),
		strings.Contains(l, "bad_request"):
		return http.StatusBadRequest
	case strings.Contains(l, "overloaded"),
		strings.Contains(l, "server_is_overloaded"):
		return 529
	case (strings.Contains(l, "insufficient_quota") || strings.Contains(l, "insufficient_balance") || strings.Contains(l, "billing") || strings.Contains(l, "credit")) &&
		!strings.Contains(l, "rate"):
		return http.StatusPaymentRequired
	case strings.Contains(l, "rate_limit"),
		strings.Contains(l, "rate limit"),
		strings.Contains(l, "too many requests"),
		strings.Contains(l, "usage_limit"),
		strings.Contains(l, "quota_exceeded"):
		return http.StatusTooManyRequests
	case strings.Contains(l, "invalid"):
		return http.StatusBadRequest
	default:
		return http.StatusBadGateway
	}
}

type ssePeekResult struct {
	buffered []byte
	failed   bool
	status   int
	errCode  string
	errMsg   string
}

// peekSSEBeforeCommit reads leading SSE frames from r before HTTP 200 headers are
// committed to the caller. If the upstream emits response.failed / error before any
// substantive assistant content or tool call, it returns failed=true with a classified
// HTTP status so the gateway can transparently failover/retry (529/429/503) or return
// an accurate 400 JSON error without poisoning availability metrics.
func peekSSEBeforeCommit(r io.Reader) ssePeekResult {
	br := bufio.NewReaderSize(r, 16<<10)
	var rawBuf bytes.Buffer
	var eventName string
	var dataBuf bytes.Buffer

	flushEvent := func() (done bool, failed bool, code, msg string) {
		ev := strings.TrimSpace(eventName)
		payload := bytes.TrimSpace(dataBuf.Bytes())
		eventName = ""
		dataBuf.Reset()

		if len(payload) == 0 {
			if ev == "response.failed" || ev == "error" {
				return true, true, ev, "upstream stream failed"
			}
			return false, false, "", ""
		}
		if bytes.Equal(payload, []byte("[DONE]")) {
			return true, false, "", ""
		}

		// Inspect JSON event envelope.
		var env struct {
			Type     string `json:"type"`
			Delta    any    `json:"delta"`
			Error    *struct {
				Code    string `json:"code"`
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
			Response *struct {
				Status string `json:"status"`
				Error  *struct {
					Code    string `json:"code"`
					Type    string `json:"type"`
					Message string `json:"message"`
				} `json:"error"`
			} `json:"response"`
			Item *struct {
				Type string `json:"type"`
			} `json:"item"`
			ContentBlock *struct {
				Type string `json:"type"`
			} `json:"content_block"`
		}
		if json.Unmarshal(payload, &env) != nil {
			// Unparseable frame -> commit immediately to avoid stalling unknown streams.
			return true, false, "", ""
		}

		typ := env.Type
		if typ == "" {
			typ = ev
		}

		// 1. Explicit failure before any substantive output.
		if typ == "response.failed" || typ == "error" || (env.Response != nil && env.Response.Status == "failed") {
			if env.Response != nil && env.Response.Error != nil {
				c := firstNonEmpty(env.Response.Error.Code, env.Response.Error.Type, "response_failed")
				m := firstNonEmpty(env.Response.Error.Message, c)
				return true, true, c, m
			}
			if env.Error != nil {
				c := firstNonEmpty(env.Error.Code, env.Error.Type, "upstream_error")
				m := firstNonEmpty(env.Error.Message, c)
				return true, true, c, m
			}
			return true, true, "upstream_stream_failed", "upstream stream failed"
		}

		// 2. Pure framing / reasoning / lead events with no substantive answer or tool call yet -> keep peeking.
		// Matches Magpie's eventThinking + eventLead (fallback.go): reasoning deltas and
		// reasoning output_items before any assistant text/tool output are held in the pre-commit
		// buffer so a server_is_overloaded arriving after reasoning can still failover cleanly.
		switch typ {
		case "response.created", "response.in_progress", "response.queued",
			"message_start", "ping",
			"response.content_part.added", "response.content_part.done",
			"response.reasoning_summary_part.added", "response.reasoning_summary_part.done",
			"response.reasoning_summary_text.delta", "response.reasoning_summary_text.done",
			"response.reasoning_text.delta", "response.reasoning_text.done":
			return false, false, "", ""
		case "response.output_item.added", "response.output_item.done":
			// Tool call items are substantive; reasoning wrappers and empty message items are lead framing.
			if env.Item != nil && (env.Item.Type == "function_call" || env.Item.Type == "custom_tool_call") {
				return true, false, "", ""
			}
			if typ == "response.output_item.done" && env.Item != nil && env.Item.Type == "message" {
				return true, false, "", ""
			}
			return false, false, "", ""
		case "response.output_text.delta":
			if s, ok := env.Delta.(string); ok && s == "" {
				return false, false, "", ""
			}
			return true, false, "", ""
		case "content_block_start":
			if env.ContentBlock != nil && (env.ContentBlock.Type == "thinking" || env.ContentBlock.Type == "redacted_thinking") {
				return false, false, "", ""
			}
			return true, false, "", ""
		case "content_block_delta":
			if dm, ok := env.Delta.(map[string]any); ok {
				if dt, _ := dm["type"].(string); dt == "thinking_delta" || dt == "signature_delta" {
					return false, false, "", ""
				}
			}
			return true, false, "", ""
		default:
			// Any other event (text delta, tool call, response.completed, chat completion chunk, etc.)
			// is substantive -> stop peeking and commit the stream.
			return true, false, "", ""
		}
	}

	for rawBuf.Len() < maxSSEPeekBytes {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			rawBuf.Write(line)
			trimmed := bytes.TrimRight(line, "\r\n")
			if len(trimmed) == 0 {
				done, failed, code, msg := flushEvent()
				if done {
					if failed {
						return ssePeekResult{
							buffered: rawBuf.Bytes(),
							failed:   true,
							status:   classifyStreamFailureStatus(code, msg),
							errCode:  code,
							errMsg:   msg,
						}
					}
					break
				}
			} else if bytes.HasPrefix(trimmed, []byte("event:")) {
				eventName = string(bytes.TrimSpace(trimmed[len("event:"):]))
			} else if bytes.HasPrefix(trimmed, []byte("data:")) {
				d := bytes.TrimPrefix(trimmed[len("data:"):], []byte{' '})
				if dataBuf.Len() > 0 {
					dataBuf.WriteByte('\n')
				}
				dataBuf.Write(d)
			}
		}
		if err != nil {
			// EOF or read error: flush any trailing unterminated event.
			if dataBuf.Len() > 0 || eventName != "" {
				done, failed, code, msg := flushEvent()
				if done && failed {
					return ssePeekResult{
						buffered: rawBuf.Bytes(),
						failed:   true,
						status:   classifyStreamFailureStatus(code, msg),
						errCode:  code,
						errMsg:   msg,
					}
				}
			}
			break
		}
	}

	// Preserve any extra bytes already read into bufio.Reader's internal buffer.
	if br.Buffered() > 0 {
		rest := make([]byte, br.Buffered())
		if n, _ := io.ReadFull(br, rest); n > 0 {
			rawBuf.Write(rest[:n])
		}
	}
	return ssePeekResult{buffered: rawBuf.Bytes()}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
