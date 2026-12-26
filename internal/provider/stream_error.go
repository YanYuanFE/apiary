package provider

import (
	"bytes"
	"encoding/json"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// StreamError keeps the provider's machine-readable error across wire formats.
type StreamError struct {
	inferredCode    bool
	ResetsInSeconds int             `json:"resets_in_seconds,omitempty"`
	RetryAfter      string          `json:"-"`
	RetryAfterMs    string          `json:"-"`
	NoRetry         bool            `json:"noRetry,omitempty"`
	Type            string          `json:"type,omitempty"`
	Code            string          `json:"code,omitempty"`
	Message         string          `json:"message"`
	Param           json.RawMessage `json:"param,omitempty"`
	Status          int             `json:"status,omitempty"`
}

func (e StreamError) WriteHTTP(w http.ResponseWriter) {
	// An internal JSON hop must not turn an inferred placeholder into an
	// explicit vendor code. The downstream protocol chooses the fallback.
	if e.inferredCode && !IsPolicyRefusal(e.Code, e.Type, e.Message) {
		e.Code = ""
	}
	if e.RetryAfter != "" {
		w.Header().Set("Retry-After", e.RetryAfter)
	} else if e.RetryAfterMs == "" && e.ResetsInSeconds > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(e.ResetsInSeconds))
	}
	if e.RetryAfterMs != "" {
		w.Header().Set("Retry-After-Ms", e.RetryAfterMs)
	}
	if e.NoRetry {
		w.Header().Set("X-Should-Retry", "false")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(e.Status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": e})
}

func extractRetryHeaders(raw json.RawMessage) (retryAfter, retryAfterMs string, noRetry bool) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return "", "", false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var hdrs map[string]any
	if dec.Decode(&hdrs) != nil || len(hdrs) == 0 {
		return "", "", false
	}
	valStr := func(v any) string {
		switch x := v.(type) {
		case string:
			return strings.TrimSpace(x)
		case json.Number:
			return strings.TrimSpace(x.String())
		case float64:
			return strconv.FormatFloat(x, 'f', -1, 64)
		}
		return ""
	}
	for k, v := range hdrs {
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "x-should-retry":
			noRetry = noRetry || strings.EqualFold(valStr(v), "false") || v == false
		case "retry-after":
			if s := valStr(v); s != "" && retryAfter == "" {
				retryAfter = s
			}
		case "retry-after-ms":
			if s := valStr(v); s != "" && retryAfterMs == "" {
				retryAfterMs = s
			}
		}
	}
	return retryAfter, retryAfterMs, noRetry
}

// WithCarriedWait copies Retry-After / Retry-After-Ms carried inside a JSON error body
// (top-level headers, error.headers, or response.error.headers, as ChatGPT's
// server_is_overloaded returns) onto a cloned http.Header when the HTTP response headers
// omit them (matching Magpie routing.go #9332).
func WithCarriedWait(header http.Header, body []byte) http.Header {
	if header != nil && (strings.TrimSpace(header.Get("Retry-After")) != "" || strings.TrimSpace(header.Get("Retry-After-Ms")) != "") {
		return header
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return header
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	var obj map[string]json.RawMessage
	if dec.Decode(&obj) != nil || obj == nil {
		return header
	}
	var ra, rams string
	capture := func(m map[string]json.RawMessage) {
		if m == nil {
			return
		}
		a, ams, _ := extractRetryHeaders(m["headers"])
		if ra == "" && a != "" {
			ra = a
		}
		if rams == "" && ams != "" {
			rams = ams
		}
	}
	for depth := 0; depth < 3 && obj != nil; depth++ {
		capture(obj)
		if v := obj["error"]; len(v) > 0 && v[0] == '{' {
			var next map[string]json.RawMessage
			if json.Unmarshal(v, &next) == nil {
				obj = next
				continue
			}
		}
		if v := obj["response"]; len(v) > 0 && v[0] == '{' {
			var next map[string]json.RawMessage
			if json.Unmarshal(v, &next) == nil {
				obj = next
				continue
			}
		}
		break
	}
	return WithWaitHeaders(header, ra, rams)
}

// WithWaitHeaders treats HTTP wait headers as one authoritative source.
// A shorter embedded millisecond delay must not override an HTTP date or seconds.
func WithWaitHeaders(header http.Header, ra, rams string) http.Header {
	if ra == "" && rams == "" || strings.TrimSpace(header.Get("Retry-After")) != "" || strings.TrimSpace(header.Get("Retry-After-Ms")) != "" {
		return header
	}
	out := make(http.Header, len(header)+2)
	for k, vals := range header {
		out[k] = append([]string(nil), vals...)
	}
	if ra != "" {
		out.Set("Retry-After", ra)
	}
	if rams != "" {
		out.Set("Retry-After-Ms", rams)
	}
	return out
}

// ParseRetryAfter parses retry-after-ms or retry-after (seconds or HTTP-date) from
// lowercased error headers and returns a positive wait duration when present and in the future.
func ParseRetryAfter(headers map[string]string, now time.Time) time.Duration {
	if len(headers) == 0 {
		return 0
	}
	if msStr := strings.TrimSpace(headers["retry-after-ms"]); msStr != "" {
		if f, err := strconv.ParseFloat(msStr, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && f > 0 {
			return time.Duration(math.Ceil(f)) * time.Millisecond
		}
	}
	if ra := strings.TrimSpace(headers["retry-after"]); ra != "" {
		if f, err := strconv.ParseFloat(ra, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && f > 0 {
			return time.Duration(math.Ceil(f * float64(time.Second)))
		}
		if t, err := http.ParseTime(ra); err == nil {
			if d := t.Sub(now); d > 0 {
				return d
			}
		}
	}
	return 0
}

// WorkerErrorLimit bounds inspection on both sides of the private socket.
const WorkerErrorLimit = 2 << 20

// RefusalHeader carries only a policy code between a Worker and the gateway.
const RefusalHeader = "X-Apiary-Policy-Refusal"

func (e StreamError) MarkRefusal(h http.Header) {
	code := e.Code
	if len(code) > 64 || !IsPolicyError(code) {
		code = "content_filter"
	}
	h.Set(RefusalHeader, code)
}

// WholeResponseError recognizes an error delivered under HTTP 200. Do not
// interpret tool arguments or incidental error fields in a normal answer.
func WholeResponseError(raw []byte) *StreamError {
	if !bytes.Contains(raw, []byte(`"error"`)) && !bytes.Contains(raw, []byte(`failed"`)) && !bytes.Contains(raw, []byte(`\u`)) {
		return nil
	}
	var v struct {
		Type                                 string
		Status, Error                        json.RawMessage
		Choices, Content, Candidates, Output []json.RawMessage
		Text                                 string `json:"output_text"`
	}
	if json.Unmarshal(raw, &v) != nil {
		return nil
	}
	var status string
	_ = json.Unmarshal(v.Status, &status)
	if status != "failed" && v.Type != "response.failed" && v.Type != "error" {
		if len(v.Choices)+len(v.Content)+len(v.Candidates)+len(v.Output) != 0 || v.Text != "" {
			return nil
		}
		var msg string
		var detail struct{ Code, Type, Message, Status json.RawMessage }
		if (json.Unmarshal(v.Error, &msg) != nil || strings.TrimSpace(msg) == "") &&
			(json.Unmarshal(v.Error, &detail) != nil || len(detail.Code)+len(detail.Type)+len(detail.Message)+len(detail.Status) == 0) {
			return nil
		}
	}
	e := DecodeStreamError(raw)
	return &e
}

// DecodeStreamError handles a flat error, an error envelope and response.failed.
// Call this only for an event already identified as a failure.
func DecodeStreamError(data []byte) StreamError {
	var obj map[string]json.RawMessage
	_ = json.Unmarshal(data, &obj)
	var e StreamError
	for depth := 0; depth < 3 && obj != nil; depth++ {
		// A veto on the envelope survives an inner false or missing field.
		ra, rams, veto := extractRetryHeaders(obj["headers"])
		e.NoRetry = e.NoRetry || veto || string(obj["noRetry"]) == "true"
		if ra != "" || rams != "" {
			if e.RetryAfter == "" && ra != "" {
				e.RetryAfter = ra
			}
			if e.RetryAfterMs == "" && rams != "" {
				e.RetryAfterMs = rams
			}
		}
		for _, k := range []string{"status", "status_code"} {
			n, _ := strconv.Atoi(strings.Trim(string(obj[k]), `"`))
			if n >= 400 && n <= 599 {
				e.Status = n
			}
		}
		if v := obj["error"]; len(v) > 0 && v[0] == '{' {
			obj = nil
			_ = json.Unmarshal(v, &obj)
			continue
		}
		if v := obj["response"]; len(v) > 0 && v[0] == '{' {
			obj = nil
			_ = json.Unmarshal(v, &obj)
			continue
		}
		_ = json.Unmarshal(obj["resets_in_seconds"], &e.ResetsInSeconds)
		_ = json.Unmarshal(obj["code"], &e.Code)
		if string(obj["code"]) == "100041" {
			e.Code = "100041"
		}
		_ = json.Unmarshal(obj["type"], &e.Type)
		_ = json.Unmarshal(obj["message"], &e.Message)
		if e.Message == "" {
			_ = json.Unmarshal(obj["detail"], &e.Message)
		}
		if e.Message == "" {
			_ = json.Unmarshal(obj["error"], &e.Message)
		}
		e.Param = obj["param"]
		break
	}
	if e.Type == "error" || e.Type == "response.failed" {
		e.Type = ""
	}
	if e.Code == "" {
		e.inferredCode = true
		e.Code = e.Type
	}
	if e.Code == "" {
		e.Code = "upstream_stream_failed"
	}
	if e.Message == "" {
		e.Message = e.Code
	}
	switch {
	case IsAnthropicSafeguards(e.Message):
		e.Status = http.StatusBadRequest
		e.Code = "safeguards"
		e.Type = "invalid_request_error"
	case IsAnthropicContentFilter(e.Message):
		e.Status = http.StatusBadRequest
		e.Code = "content_filter"
		e.Type = "invalid_request_error"
	case IsFlaggedInvalidPrompt(e.Code, e.Message):
		e.Status = http.StatusBadRequest
		e.Type = "invalid_request_error"
	case IsPolicyRefusal(e.Code, e.Type, e.Message):
		if !IsPolicyError(e.Code) && !vendorPolicyCode(e.Code, e.Message) {
			e.Code = "content_filter"
			if IsPolicyError(e.Type) {
				e.Code = e.Type
			}
		}
		e.Status = http.StatusBadRequest
	case e.Status == 0:
		e.Status = StreamFailureStatus(e.Code, e.Message)
		if e.Status == 502 && e.Type != "" {
			e.Status = StreamFailureStatus(e.Type, e.Message)
		}
	}
	if e.Type == "" {
		e.Type = "api_error"
		switch e.Status {
		case 400:
			e.Type = "invalid_request_error"
		case 429:
			e.Type = "rate_limit_error"
		case 529:
			e.Type = "overloaded_error"
		}
	}
	return e
}

// ErrorWords is only for classification. A relay may append the whole
// conversation to an error string. Preserve the original for the caller.
func ErrorWords(msg string) string {
	if !strings.ContainsAny(msg, "qQ") {
		return msg
	}
	if at := echoedRequest.FindStringSubmatchIndex(msg); at != nil {
		return msg[:at[2]]
	}
	return msg
}

var (
	echoedRequest            = regexp.MustCompile(`(?i)(?:^|[^[:alnum:]]|\\[nrt])(request[ _]?(?:payload|body)(?:\\?")?(?:\s|\\[nrt])*[:=](?:\s|\\[nrt])*[\[{])`)
	nimScreenedRE            = regexp.MustCompile(`(?i)^input rejected by content safety screening\.?$`)
	senseTimeRE              = regexp.MustCompile(`(?i)\binappropriate input/output\b`)
	policyCodeRE             = regexp.MustCompile(`^[a-z]+_policy$`)
	safeguardsFlaggedRe      = regexp.MustCompile(`(?i)\bsafeguards flagged this message\b`)
	anthropicAUPRe           = regexp.MustCompile(`(?i)anthropic\.com/legal/aup\b`)
	anthropicRefusedRe       = regexp.MustCompile(`(?i)\b(?:this )?request was refused by anthropic(?:'s)?\b`)
	anthropicContentFilterRe = regexp.MustCompile(`(?i)^(?:[^:\n]{1,60}:\s*)?output blocked by content filtering policy\.?$`)
	flaggedInvalidPromptRe   = regexp.MustCompile(`(?i)\bflagged\b|usage policy|safety policy|content policy|policy violation`)
)

// IsAnthropicSafeguards identifies Anthropic AUP/safeguards refusal messages so gateways
// never retry or sweep remaining Claude accounts on the same rejected prompt (#10216).
func IsAnthropicSafeguards(msg string) bool {
	msg = ErrorWords(msg)
	return safeguardsFlaggedRe.MatchString(msg) || anthropicAUPRe.MatchString(msg) || anthropicRefusedRe.MatchString(msg)
}

func IsAnthropicContentFilter(msg string) bool {
	return anthropicContentFilterRe.MatchString(strings.TrimSpace(ErrorWords(msg)))
}

// IsFlaggedInvalidPrompt recognizes OpenAI/Codex invalid_prompt policy rejections without
// rewriting the code away from "invalid_prompt" (#10412).
func IsFlaggedInvalidPrompt(code, msg string) bool {
	return strings.EqualFold(strings.TrimSpace(code), "invalid_prompt") && flaggedInvalidPromptRe.MatchString(ErrorWords(msg))
}

// A policy rejection is final for this request, regardless of the envelope's status.
func IsPolicyError(code string) bool {
	code = strings.ToLower(strings.TrimSpace(code))
	switch code {
	case "safeguards", "refusal", "content_filter", "content-filter", "content_check_error",
		"censorship_blocked", "sensitive", "data_inspection_failed", "datainspectionfailed",
		"safety", "prohibited_content", "blocklist", "spii", "image_safety",
		"content_policy_violation", "content_policy_rejected", "content_check_rejected",
		"safety_violations", "safety_violation":
		return true
	}
	return policyCodeRE.MatchString(code) || strings.HasSuffix(code, "sensitivecontentdetected")
}

func vendorPolicyCode(code, msg string) bool {
	msg = ErrorWords(msg)
	return code == "1301" && strings.Contains(msg, "敏感") || code == "100041" && senseTimeRE.MatchString(msg)
}

// IsPolicyRefusal checks structured codes/types plus Anthropic safeguards/content-filter and
// flagged invalid_prompt messages.
func IsPolicyRefusal(code, typ, msg string) bool {
	msg = ErrorWords(msg)
	return IsPolicyError(code) || IsPolicyError(typ) ||
		IsAnthropicSafeguards(msg) || IsAnthropicContentFilter(msg) ||
		IsFlaggedInvalidPrompt(code, msg) || vendorPolicyCode(code, msg) || nimScreenedRE.MatchString(strings.TrimSpace(msg)) || strings.TrimSpace(msg) == "The request was rejected because it was considered high risk"
}

// IsFreeUsageExhausted identifies xAI/Grok's explicit free-tier rolling-window
// exhaustion code, indicating the account has no active paid subscription.
func IsFreeUsageExhausted(code string) bool {
	return strings.EqualFold(strings.TrimSpace(code), "subscription:free-usage-exhausted")
}

// Only explicit exhaustion codes move a drain cursor on 429. Use the same
// classification for a worker's HTTP error and a failure embedded in SSE.
func QuotaFailureStatus(code string) int {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "insufficient_quota", "insufficient_balance":
		return http.StatusPaymentRequired
	case "usage_limit_reached", "quota_exceeded", "quota_exhausted", "agy_quota_reached", "agy_credits_low", "subscription:free-usage-exhausted",
		"subscription_sharing_usage_limit_exceeded", "subscription_sharing_v2_usage_limit_exceeded", "subscription_sharing_workplace_individual_usage_limit_exceeded":
		return http.StatusTooManyRequests
	default:
		return 0
	}
}

// StreamFailureStatus maps an upstream SSE response.failed / error payload
// to a canonical HTTP status code, matching Magpie's streamStatus (fallback.go):
//   - client/request validation errors (e.g. json_object, context_length_exceeded) -> 400
//   - upstream server overload (server_is_overloaded) -> 529
//   - billing / credit exhaustion -> 402
//   - rate limit / quota exhaustion -> 429
//   - all other upstream stream failures -> 502
func StreamFailureStatus(errCode, errMsg string) int {
	errMsg = ErrorWords(errMsg)
	if strings.Contains(strings.ToLower(errMsg), "signed genai history") {
		return http.StatusBadGateway
	}
	if IsPolicyRefusal(errCode, "", errMsg) {
		return http.StatusBadRequest
	}
	if status := QuotaFailureStatus(errCode); status != 0 {
		return status
	}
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

// ResponseErrorHeaders carries retry hints across the worker and WebSocket
// boundaries without forwarding account or connection state.
func ResponseErrorHeaders(h http.Header) map[string]string {
	var out map[string]string
	for name, values := range h {
		name = strings.ToLower(name)
		if len(values) > 0 && (name == "retry-after" || name == "retry-after-ms" || strings.HasPrefix(name, "x-ratelimit-") ||
			name == "x-request-id" || name == "x-error-json" || strings.HasPrefix(name, "x-codex-") && name != "x-codex-turn-state" && name != "x-codex-turn-metadata") {
			if out == nil {
				out = make(map[string]string)
			}
			out[name] = values[0]
		}
	}
	return out
}

// A provider can return a generic invalid_request_error and identify an
// unreadable item only in the message. Keep the match local to that item.
var rejectedHistoryPattern = regexp.MustCompile(`(?i)invalid[ _]encrypted[ _](content|summary|reasoning)` +
	`|reasoning[ _]items[ _]with[ _]encrypted[ _]content[ _]are[ _]not[ _]supported` +
	`|encrypted[ _]content.{0,80}could not be (verified|decrypted)` +
	`|encrypted[ _]function[ _]output.{0,40}could not be (decrypted|decoded|verified)` +
	`|could not (verify|decrypt).{0,40}encrypted[ _]content` +
	`|encrypted[ _]reasoning.{0,80}created[ _]for[ _]a[ _]different[ _](account|provider|organization)` +
	`|could not (decode|decrypt).{0,20}compaction[ _]blob` +
	`|requested[ _]item.{0,80}created[ _]under[ _]a[ _]different[ _](azure|\*\*\*)[ _]openai[ _]resource`)

// RejectedHistory reports an explicit refusal of a sealed input item.
func RejectedHistory(e StreamError) bool {
	if IsPolicyRefusal(e.Code, e.Type, e.Message) {
		return false
	}
	return rejectedHistoryPattern.MatchString(e.Code) || rejectedHistoryPattern.MatchString(e.Type) ||
		rejectedHistoryPattern.MatchString(ErrorWords(e.Message))
}

// ResponseStarted checks both HTTP error envelopes and streamed Responses
// events. Even input-only usage can be billable. If the event can't be
// inspected safely, send the original response back without a replay.
func ResponseStarted(data []byte) bool {
	type progress struct {
		Output []json.RawMessage
		Text   string `json:"output_text"`
		Usage  map[string]any
	}
	var event struct {
		progress
		Response progress
	}
	if json.Unmarshal(data, &event) != nil {
		return true
	}
	for _, p := range [...]progress{event.progress, event.Response} {
		if strings.TrimSpace(p.Text) != "" || reportedUsage(p.Usage) {
			return true
		}
		for _, item := range p.Output {
			var out ResponseOutputItem
			if json.Unmarshal(item, &out) != nil || len(out.Content) == 0 || !out.BlankMessage() {
				return true
			}
		}
	}
	return false
}

// ResponsePart classifies progress identically in the streaming gateway
// and the buffering worker. A refusal or tool action always ends replay.
type ResponsePart struct {
	Type, Text, Refusal string
}

func (p ResponsePart) HasOutput() bool {
	if p.Refusal != "" || p.Type == "refusal" {
		return true
	}
	switch p.Type {
	case "reasoning", "reasoning_text", "summary_text", "thinking", "redacted_thinking":
		return false
	}
	return strings.TrimSpace(p.Text) != "" || strings.Contains(p.Type, "call") ||
		strings.Contains(p.Type, "tool") || strings.HasPrefix(p.Type, "mcp_")
}

type ResponseOutputItem struct {
	ResponsePart
	Content []ResponsePart
}

func (item ResponseOutputItem) HasOutput() bool {
	switch item.Type {
	case "reasoning", "reasoning_text", "summary_text", "thinking", "redacted_thinking":
		return false
	}
	if item.ResponsePart.HasOutput() {
		return true
	}
	for _, part := range item.Content {
		if part.HasOutput() {
			return true
		}
	}
	return false
}

// BlankMessage is deliberately narrower than !HasOutput. Unknown items
// in a failed envelope are not proof that a replay is safe.
func (item ResponseOutputItem) BlankMessage() bool {
	if item.Type != "message" || item.Content == nil || item.HasOutput() {
		return false
	}
	for _, part := range item.Content {
		if part.Type != "output_text" && part.Type != "text" {
			return false
		}
	}
	return true
}

func reportedUsage(usage map[string]any) bool {
	for _, value := range usage {
		switch n := value.(type) {
		case nil:
		case float64:
			if n != 0 {
				return true
			}
		case map[string]any:
			if reportedUsage(n) {
				return true
			}
		default:
			// Unknown usage formats must not authorize a second charge.
			return true
		}
	}
	return false
}

// A held Responses request has already sent its HTTP status. Codex needs
// a terminal provider code to distinguish a bad prompt from a broken stream.
var contextTooLong = regexp.MustCompile(`(?i)context[_ ](length|window)[_ ](is )?(exceeded|full)|context limit exceeded|(exceed\w*|beyond|over) (the )?(model'?s? )?(maximum )?context|maximum context length|too many (input |prompt )?tokens|(input|prompt)( is)? too long|token limit exceeded|reduce the length of the messages|maximum allowed input length|上下文(长度)?(超|过长)|超[出过].{0,8}上下文|(内容|文本|消息|输入|提示词)(长度)?(太长|过长|超长)`)
var notContextLimit = regexp.MustCompile(`(?i)max_(output_|completion_)?tokens|rate.?limit|per (minute|hour|day)|please wait|try again later|throttl|速率|频繁|限流|并发`)

func responsesCodeFor(status int, msg string) string {
	switch {
	case status >= 400 && status < 500 && status != 429 && contextTooLong.MatchString(msg) && !notContextLimit.MatchString(msg):
		return "context_length_exceeded"
	case status == 529 || status >= 500 && StreamFailureStatus("", msg) == 529:
		return "server_is_overloaded"
	case status == 429:
		return "rate_limit_exceeded"
	case status == 402:
		return "insufficient_quota"
	case status == 400:
		return "invalid_prompt"
	default:
		return "server_error"
	}
}
