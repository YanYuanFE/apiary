package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

const (
	maxSSEPeekBytes   = 1 << 20
	holdLead          = 4 * time.Minute
	defaultSSEPeekTTL = 15 * time.Second
)

func classifyStreamFailureStatus(code, msg string) int {
	return provider.StreamFailureStatus(code, msg)
}

type ssePeekResult struct {
	failure  *provider.StreamError
	buffered []byte
	rest     io.ReadCloser // non-nil when stream should be replayed from buffered + rest
	failed   bool
	started  bool
	status   int
	errCode  string
	errMsg   string
}

type peekChunk struct {
	data []byte
	err  error
}

type chanReadCloser struct {
	ch        <-chan peekChunk
	closer    io.Closer
	stop      func()
	closeOnce sync.Once
	cur       []byte
	eof       bool
	err       error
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
	var err error
	c.closeOnce.Do(func() {
		if c.stop != nil {
			c.stop()
		}
		if c.closer != nil {
			err = c.closer.Close()
		}
	})
	return err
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
	return peekWorkerSSE(ctx, rc, maxWait, false)
}

func peekWorkerSSE(ctx context.Context, rc io.ReadCloser, maxWait time.Duration, nativeMessages bool) ssePeekResult {
	if maxWait <= 0 {
		maxWait = defaultSSEPeekTTL
	}
	ch := make(chan peekChunk, 16)
	stopCh := make(chan struct{})
	var stopOnce sync.Once
	stopReader := func() {
		stopOnce.Do(func() {
			close(stopCh)
		})
	}
	go func() {
		defer close(ch)
		buf := make([]byte, 16<<10)
		for {
			n, err := rc.Read(buf)
			if n > 0 {
				cp := make([]byte, n)
				copy(cp, buf[:n])
				select {
				case ch <- peekChunk{data: cp}:
				case <-stopCh:
					return
				}
			}
			if err != nil {
				select {
				case ch <- peekChunk{err: err}:
				case <-stopCh:
				}
				return
			}
		}
	}()

	var rawBuf bytes.Buffer
	var lineCarry []byte
	var eventName string
	var dataBuf bytes.Buffer
	var failure *provider.StreamError
	var started, sawChatText bool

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
			if sawChatText {
				return true, false, "", ""
			}
			return true, true, "empty_response", "Upstream returned an empty reply"
		}

		// Inspect JSON event envelope.
		var env struct {
			Type     string `json:"type"`
			Delta    any    `json:"delta"`
			Error    json.RawMessage
			Response json.RawMessage
			Text     string
			Part     provider.ResponsePart
			Choices  []struct {
				Finish string `json:"finish_reason"`
				Delta  struct {
					Content, Refusal string
					Tools            []json.RawMessage `json:"tool_calls"`
					Call             *json.RawMessage  `json:"function_call"`
				}
			}
			Item         *provider.ResponseOutputItem `json:"item"`
			ContentBlock *struct {
				Type, Text string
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
		var resp struct {
			Status string
			Error  json.RawMessage
		}
		if len(env.Response) > 0 {
			_ = json.Unmarshal(env.Response, &resp)
		}
		// The refusal can omit usage already reported by an earlier event.
		if !started && (len(env.Response) > 0 || bytes.Contains(payload, []byte(`"usage"`))) {
			started = provider.ResponseStarted(payload)
		}
		if provider.StreamFailed(typ, env.Error, resp.Status, resp.Error) {
			started = started || provider.ResponseStarted(payload)
			e := provider.DecodeStreamError(payload)
			failure = &e
			return true, true, e.Code, e.Message
		}

		if refusal := policyStop(typ, payload); refusal != nil {
			if nativeMessages && typ == "message_delta" && refusal.Code == "refusal" {
				noteRefusal(ctx, *refusal)
				return true, false, "", ""
			}
			failure = refusal
			return true, true, refusal.Code, refusal.Message
		}

		// Only an upstream cancellation with no billable progress may be
		// retried. Client interrupts are handled by the request context.
		if typ == "response.cancelled" || (provider.ResponseTerminal(typ) && resp.Status == "cancelled") {
			started = started || provider.ResponseStarted(payload)
			failure = &provider.StreamError{Status: 502, Code: "upstream_cancelled", Type: "api_error", Message: "Upstream cancelled the response before completion"}
			return true, true, failure.Code, failure.Message
		}

		// 2. Pure framing / metadata / reasoning / lead events with no substantive answer or tool call yet -> keep peeking.
		// Matches Magpie's eventThinking + eventLead (fallback.go:4435-4542), including codex.*
		// (codex.rate_limits, codex.response.metadata) and response.metadata.
		if strings.HasPrefix(typ, "codex.") || typ == "response.metadata" || typ == "keepalive" {
			return false, false, "", ""
		}
		switch responseEventKind(typ) {
		case "response.completed":
			if provider.EmptyCompletion(env.Response) {
				return true, true, "empty_response", "Upstream completed without output or tokens"
			}
			return true, false, "", ""
		case "response.content_part.added", "response.content_part.done":
			return env.Part.HasOutput(), false, "", ""
		case "response.output_text.done":
			return strings.TrimSpace(env.Text) != "", false, "", ""
		case "response.created", "response.in_progress", "response.queued",
			"message_start", "ping", "content_block_stop",
			"response.reasoning_summary_part.added", "response.reasoning_summary_part.done",
			"response.reasoning_summary_text.delta", "response.reasoning_summary_text.done",
			"response.reasoning_text.delta", "response.reasoning_text.done":
			return false, false, "", ""
		case "response.output_item.added", "response.output_item.done":
			return env.Item != nil && env.Item.HasOutput(), false, "", ""
		case "response.output_text.delta":
			if s, ok := env.Delta.(string); ok && strings.TrimSpace(s) == "" {
				return false, false, "", ""
			}
			return true, false, "", ""
		case "content_block_start":
			if env.ContentBlock != nil && (env.ContentBlock.Type == "thinking" || env.ContentBlock.Type == "redacted_thinking" || env.ContentBlock.Type == "text" && strings.TrimSpace(env.ContentBlock.Text) == "") {
				return false, false, "", ""
			}
			return true, false, "", ""
		case "content_block_delta":
			if dm, ok := env.Delta.(map[string]any); ok {
				text, isText := dm["text"].(string)
				if dt, _ := dm["type"].(string); dt == "thinking_delta" || dt == "signature_delta" || dt == "text_delta" && isText && strings.TrimSpace(text) == "" {
					return false, false, "", ""
				}
			}
			return true, false, "", ""
		default:
			if env.Choices != nil {
				for _, ch := range env.Choices {
					if ch.Finish == "error" {
						return true, true, "upstream_stream_failed", "Upstream chat ended with an error"
					}
					d := ch.Delta
					sawChatText = sawChatText || d.Content != ""
					if ch.Finish != "" || strings.TrimSpace(d.Content) != "" || d.Refusal != "" || len(d.Tools) > 0 || d.Call != nil {
						return true, false, "", ""
					}
				}
				return false, false, "", ""
			}
			return true, false, "", ""
		}
	}

	processLine := func(line []byte) (done, failed bool, code, msg string) {
		trimmed := bytes.TrimRight(line, "\r\n")
		if len(trimmed) == 0 {
			return flushEvent()
		}
		if usage, ok := bytes.CutPrefix(trimmed, []byte(": apiary-usage ")); ok {
			in, out, cc, cr := parseUsageFields(string(usage), "")
			started = started || in > 0 || out > 0 || cc > 0 || cr > 0
		} else if bytes.HasPrefix(trimmed, []byte("event:")) {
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

	var heartbeat <-chan time.Time
	held, _ := ctx.Value(heldStreamKey{}).(*heldStream)
	var ping *time.Timer
	if held != nil {
		maxWait = max(maxWait, holdLead)
		ping = time.NewTimer(held.nextHeartbeat())
		defer ping.Stop()
		heartbeat = ping.C
	}
	timer := time.NewTimer(maxWait)
	defer timer.Stop()

	commitStream := func(eof bool, readErr error) ssePeekResult {
		return ssePeekResult{
			buffered: rawBuf.Bytes(),
			rest:     &chanReadCloser{ch: ch, closer: rc, stop: stopReader, eof: eof, err: readErr},
		}
	}
	failStream := func(code, msg string) ssePeekResult {
		stopReader()
		status := classifyStreamFailureStatus(code, msg)
		if failure != nil {
			status = failure.Status
		}
		return ssePeekResult{
			failure:  failure,
			buffered: rawBuf.Bytes(),
			failed:   true,
			started:  started,
			status:   status,
			errCode:  code,
			errMsg:   msg,
		}
	}

	// A cut after framing alone can still be retried. Honour a terminal
	// without a blank line and preserve earlier usage on a cut.
	endStream := func(err error) ssePeekResult {
		if len(lineCarry) > 0 {
			if done, failed, code, msg := processLine(lineCarry); done {
				if failed {
					return failStream(code, msg)
				}
				return commitStream(true, err)
			}
		}
		if dataBuf.Len() > 0 || eventName != "" {
			if done, failed, code, msg := flushEvent(); done {
				if failed {
					return failStream(code, msg)
				}
				return commitStream(true, err)
			}
		}
		return failStream("upstream_stream_incomplete", "Upstream stream ended before content or a terminal event")
	}

	for rawBuf.Len() < maxSSEPeekBytes {
		select {
		case <-ctx.Done():
			stopReader()
			return commitStream(true, ctx.Err())
		case <-heartbeat:
			if err := held.keepAlive(); err != nil {
				stopReader()
				return commitStream(true, err)
			}
			ping.Reset(held.nextHeartbeat())
		case <-timer.C:
			return commitStream(false, nil)
		case ck, ok := <-ch:
			if !ok {
				return endStream(io.EOF)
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
							return failStream(code, msg)
						}
						return commitStream(ck.err != nil, ck.err)
					}
				}
			}
			if ck.err != nil {
				return endStream(ck.err)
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
