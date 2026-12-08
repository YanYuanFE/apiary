package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	maxSSEPeekBytes   = 512 << 10
	defaultSSEPeekTTL = 15 * time.Second
)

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
	rest     io.ReadCloser // non-nil when stream should be replayed from buffered + rest
	failed   bool
	status   int
	errCode  string
	errMsg   string
}

type peekChunk struct {
	data []byte
	err  error
}

type chanReadCloser struct {
	ch     <-chan peekChunk
	closer io.Closer
	cur    []byte
	eof    bool
	err    error
}

func (c *chanReadCloser) Read(p []byte) (int, error) {
	for len(c.cur) == 0 {
		if c.eof {
			if c.err != nil {
				return 0, c.err
			}
			return 0, io.EOF
		}
		ck, ok := <-c.ch
		if !ok {
			c.eof = true
			return 0, io.EOF
		}
		if len(ck.data) > 0 {
			c.cur = ck.data
		}
		if ck.err != nil {
			c.err = ck.err
			c.eof = true
			if len(c.cur) == 0 {
				return 0, c.err
			}
		}
	}
	n := copy(p, c.cur)
	c.cur = c.cur[n:]
	return n, nil
}

func (c *chanReadCloser) Close() error {
	if c.closer != nil {
		return c.closer.Close()
	}
	return nil
}

// peekSSEBeforeCommit reads leading SSE frames from r before HTTP 200 headers are
// committed to the caller. If the upstream emits response.failed / error before any
// substantive assistant content or tool call, it returns failed=true with a classified
// HTTP status so the gateway can transparently failover/retry (529/429/503/502) or return
// an accurate 400 JSON error without poisoning availability metrics.
func peekSSEBeforeCommit(r io.Reader) ssePeekResult {
	rc, ok := r.(io.ReadCloser)
	if !ok {
		rc = io.NopCloser(r)
	}
	return peekSSEBeforeCommitWithTimeout(context.Background(), rc, defaultSSEPeekTTL)
}

func peekSSEBeforeCommitWithTimeout(ctx context.Context, rc io.ReadCloser, maxWait time.Duration) ssePeekResult {
	if maxWait <= 0 {
		maxWait = defaultSSEPeekTTL
	}
	ch := make(chan peekChunk, 16)
	go func() {
		defer close(ch)
		buf := make([]byte, 16<<10)
		for {
			n, err := rc.Read(buf)
			if n > 0 {
				cp := make([]byte, n)
				copy(cp, buf[:n])
				ch <- peekChunk{data: cp}
			}
			if err != nil {
				ch <- peekChunk{err: err}
				return
			}
		}
	}()

	var rawBuf bytes.Buffer
	var lineCarry []byte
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
			Type  string `json:"type"`
			Delta any    `json:"delta"`
			Error *struct {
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

		// 2. Pure framing / metadata / reasoning / lead events with no substantive answer or tool call yet -> keep peeking.
		// Matches Magpie's eventThinking + eventLead (fallback.go:4435-4542), including codex.*
		// (codex.rate_limits, codex.response.metadata) and response.metadata.
		if strings.HasPrefix(typ, "codex.") || typ == "response.metadata" {
			return false, false, "", ""
		}
		switch typ {
		case "response.created", "response.in_progress", "response.queued",
			"message_start", "ping",
			"response.content_part.added", "response.content_part.done",
			"response.reasoning_summary_part.added", "response.reasoning_summary_part.done",
			"response.reasoning_summary_text.delta", "response.reasoning_summary_text.done",
			"response.reasoning_text.delta", "response.reasoning_text.done":
			return false, false, "", ""
		case "response.output_item.added", "response.output_item.done":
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
			return true, false, "", ""
		}
	}

	processLine := func(line []byte) (done, failed bool, code, msg string) {
		trimmed := bytes.TrimRight(line, "\r\n")
		if len(trimmed) == 0 {
			return flushEvent()
		}
		if bytes.HasPrefix(trimmed, []byte("event:")) {
			eventName = string(bytes.TrimSpace(trimmed[len("event:"):]))
		} else if bytes.HasPrefix(trimmed, []byte("data:")) {
			d := bytes.TrimPrefix(trimmed[len("data:"):], []byte{' '})
			if dataBuf.Len() > 0 {
				dataBuf.WriteByte('\n')
			}
			dataBuf.Write(d)
		}
		return false, false, "", ""
	}

	timer := time.NewTimer(maxWait)
	defer timer.Stop()

	commitStream := func(eof bool, readErr error) ssePeekResult {
		return ssePeekResult{
			buffered: rawBuf.Bytes(),
			rest:     &chanReadCloser{ch: ch, closer: rc, eof: eof, err: readErr},
		}
	}

	for rawBuf.Len() < maxSSEPeekBytes {
		select {
		case <-ctx.Done():
			return commitStream(false, ctx.Err())
		case <-timer.C:
			// Bounded peek timeout (e.g. long high/xhigh reasoning): commit buffered bytes
			// now so downstream proxies/clients receive HTTP 200 and keepalives without 499.
			return commitStream(false, nil)
		case ck, ok := <-ch:
			if !ok {
				if len(lineCarry) > 0 {
					if done, failed, code, msg := processLine(lineCarry); done && failed {
						return ssePeekResult{
							buffered: rawBuf.Bytes(),
							failed:   true,
							status:   classifyStreamFailureStatus(code, msg),
							errCode:  code,
							errMsg:   msg,
						}
					}
				}
				if dataBuf.Len() > 0 || eventName != "" {
					if done, failed, code, msg := flushEvent(); done && failed {
						return ssePeekResult{
							buffered: rawBuf.Bytes(),
							failed:   true,
							status:   classifyStreamFailureStatus(code, msg),
							errCode:  code,
							errMsg:   msg,
						}
					}
				}
				return commitStream(true, io.EOF)
			}
			if len(ck.data) > 0 {
				rawBuf.Write(ck.data)
				lineCarry = append(lineCarry, ck.data...)
				for {
					idx := bytes.IndexByte(lineCarry, '\n')
					if idx < 0 {
						break
					}
					line := lineCarry[:idx+1]
					lineCarry = lineCarry[idx+1:]
					done, failed, code, msg := processLine(line)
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
						return commitStream(ck.err != nil, ck.err)
					}
				}
			}
			if ck.err != nil {
				if len(lineCarry) > 0 {
					if done, failed, code, msg := processLine(lineCarry); done && failed {
						return ssePeekResult{
							buffered: rawBuf.Bytes(),
							failed:   true,
							status:   classifyStreamFailureStatus(code, msg),
							errCode:  code,
							errMsg:   msg,
						}
					}
				}
				if dataBuf.Len() > 0 || eventName != "" {
					if done, failed, code, msg := flushEvent(); done && failed {
						return ssePeekResult{
							buffered: rawBuf.Bytes(),
							failed:   true,
							status:   classifyStreamFailureStatus(code, msg),
							errCode:  code,
							errMsg:   msg,
						}
					}
				}
				return commitStream(true, ck.err)
			}
		}
	}

	return commitStream(false, nil)
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
