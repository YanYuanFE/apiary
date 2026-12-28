// Package quality provides a lightweight 2-probe manual Codex degradation check
// (text top_p + input_audio WAV), modeled after codex-probe.
package quality

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	checkTimeout    = 45 * time.Second
	topPEpsilon     = 1e-9
	maxReplyPreview = 160
	maxErrorPreview = 240
	maxSSELineBytes = 2 << 20
)

const (
	VerdictOK       = "ok"
	VerdictDegraded = "degraded"
	VerdictError    = "error"
)

// Profile selects the target Codex model and reasoning effort for a manual probe.
type Profile struct {
	Model  string `json:"model"`
	Effort string `json:"effort"`
}

var modelNameRe = regexp.MustCompile(`^(gpt-|o[0-9]|codex-)[a-z0-9.-]{0,80}$`)

func ValidModel(name string) bool { return modelNameRe.MatchString(name) }

func (p Profile) Valid() bool {
	if !ValidModel(p.Model) {
		return false
	}
	switch p.Effort {
	case "low", "medium", "high", "xhigh":
		return true
	default:
		return false
	}
}

type Check struct {
	ID           string   `json:"id"`
	Domain       string   `json:"domain"`
	Passed       bool     `json:"passed"`
	Status       string   `json:"status"`
	HTTPStatus   int      `json:"http_status,omitempty"`
	TopP         *float64 `json:"top_p,omitempty"`
	Temperature  *float64 `json:"temperature,omitempty"`
	ServiceTier  string   `json:"service_tier,omitempty"`
	Reply        string   `json:"reply,omitempty"`
	Error        string   `json:"error,omitempty"`
	ElapsedMs    int64    `json:"elapsed_ms"`
	InputTokens  int64    `json:"input_tokens"`
	OutputTokens int64    `json:"output_tokens"`
}

type Result struct {
	Model        string    `json:"model"`
	Effort       string    `json:"effort"`
	Verdict      string    `json:"verdict,omitempty"`
	Summary      string    `json:"summary,omitempty"`
	TopPStatus   string    `json:"top_p_status,omitempty"`
	AudioStatus  string    `json:"audio_status,omitempty"`
	TextTopP     *float64  `json:"text_top_p,omitempty"`
	AudioTopP    *float64  `json:"audio_top_p,omitempty"`
	Passed       int       `json:"passed"`
	Total        int       `json:"total"`
	Score        *float64  `json:"score,omitempty"`
	ElapsedMs    int64     `json:"elapsed_ms"`
	InputTokens  int64     `json:"input_tokens"`
	OutputTokens int64     `json:"output_tokens"`
	Finished     time.Time `json:"finished"`
	Error        string    `json:"error,omitempty"`
	Checks       []Check   `json:"checks,omitempty"`
}

// State is the compact JSON stored in codex_quality.state.
type State struct {
	LastRun *Result `json:"last_run,omitempty"`
}

type Summary struct {
	LastRun *Result `json:"last_run,omitempty"`
}

func TotalChecks() int { return 2 }

var (
	testWAVOnce sync.Once
	testWAVB64  string
)

// makeTestWAV generates a 0.5s 16kHz 16-bit mono PCM WAV (440Hz -> 880Hz dual tone
// with linear fade in/out), matching codex-probe's built-in audio probe payload.
func makeTestWAV() []byte {
	const (
		sampleRate = 16000
		nSamples   = sampleRate / 2 // 0.5s = 8000 samples
		half       = nSamples / 2
		dataSize   = nSamples * 2
	)
	var buf bytes.Buffer
	buf.Grow(44 + dataSize)

	// RIFF / WAVE header (44 bytes).
	buf.WriteString("RIFF")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(36+dataSize))
	buf.WriteString("WAVE")
	buf.WriteString("fmt ")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(16)) // PCM subchunk size
	_ = binary.Write(&buf, binary.LittleEndian, uint16(1))  // PCM format
	_ = binary.Write(&buf, binary.LittleEndian, uint16(1))  // mono
	_ = binary.Write(&buf, binary.LittleEndian, uint32(sampleRate))
	_ = binary.Write(&buf, binary.LittleEndian, uint32(sampleRate*2)) // byte rate
	_ = binary.Write(&buf, binary.LittleEndian, uint16(2))            // block align
	_ = binary.Write(&buf, binary.LittleEndian, uint16(16))           // bits per sample
	buf.WriteString("data")
	_ = binary.Write(&buf, binary.LittleEndian, uint32(dataSize))

	for i := range nSamples {
		freq := 440.0
		if i >= half {
			freq = 880.0
		}
		env := math.Min(1.0, math.Min(float64(i)/400.0, float64(nSamples-1-i)/400.0))
		val := int16(14000.0 * env * math.Sin(2.0*math.Pi*freq*float64(i)/float64(sampleRate)))
		_ = binary.Write(&buf, binary.LittleEndian, val)
	}
	return buf.Bytes()
}

func testWAVBase64() string {
	testWAVOnce.Do(func() {
		testWAVB64 = base64.StdEncoding.EncodeToString(makeTestWAV())
	})
	return testWAVB64
}

type Runner struct {
	Client        *http.Client
	Progress      func(done, total int)
	BeforeRequest func(context.Context) error
	OnQuota       func(context.Context, string) error
}

type responseObject struct {
	Output            []map[string]any `json:"output"`
	Status            string           `json:"status"`
	TopP              *float64         `json:"top_p"`
	Temperature       *float64         `json:"temperature"`
	ServiceTier       string           `json:"service_tier"`
	Error             json.RawMessage  `json:"error"`
	IncompleteDetails *struct {
		Reason string `json:"reason"`
	} `json:"incomplete_details"`
	Usage struct {
		Input  int64 `json:"input_tokens"`
		Output int64 `json:"output_tokens"`
	} `json:"usage"`
}

type sseEvent struct {
	Type     string          `json:"type"`
	Delta    string          `json:"delta"`
	Response *responseObject `json:"response"`
	Error    json.RawMessage `json:"error"`
}

type probeResponse struct {
	httpStatus  int
	topP        *float64
	temperature *float64
	serviceTier string
	reply       string
	inTok       int64
	outTok      int64
	errCode     string
	errDetail   string
}

func extractReplyText(items []map[string]any) string {
	var b strings.Builder
	for _, item := range items {
		if typ, _ := item["type"].(string); typ != "message" {
			continue
		}
		switch content := item["content"].(type) {
		case string:
			b.WriteString(content)
		case []any:
			for _, part := range content {
				m, _ := part.(map[string]any)
				if text, _ := m["text"].(string); text != "" {
					b.WriteString(text)
				}
			}
		}
	}
	return strings.TrimSpace(b.String())
}

func unwrapErrorValue(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return strings.TrimSpace(x)
	case map[string]any:
		if msg, _ := x["message"].(string); strings.TrimSpace(msg) != "" {
			return strings.TrimSpace(msg)
		}
		if detail, ok := x["detail"]; ok {
			if s := unwrapErrorValue(detail); s != "" {
				return s
			}
		}
		if b, err := json.Marshal(x); err == nil {
			return string(b)
		}
	default:
		if b, err := json.Marshal(x); err == nil {
			return string(b)
		}
	}
	return ""
}

func extractErrorDetail(raw []byte) string {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return ""
	}
	var env map[string]any
	if json.Unmarshal(raw, &env) == nil {
		for _, key := range []string{"error", "detail", "message"} {
			if v, ok := env[key]; ok {
				if s := unwrapErrorValue(v); s != "" {
					return truncateRunes(s, maxErrorPreview)
				}
			}
		}
	}
	return truncateRunes(trimmed, maxErrorPreview)
}

func hasJSONError(raw json.RawMessage) bool {
	s := strings.TrimSpace(string(raw))
	return s != "" && s != "null"
}

func truncateRunes(s string, maxLen int) string {
	s = strings.Join(strings.Fields(s), " ")
	r := []rune(s)
	if len(r) <= maxLen {
		return s
	}
	return string(r[:maxLen-1]) + "…"
}

func isNormalTopP(v *float64) bool {
	return v != nil && math.Abs(*v-1.0) < topPEpsilon
}

func formatTopPValue(v *float64) string {
	if v == nil {
		return "N/A"
	}
	return fmt.Sprintf("%g", *v)
}

func formatIncompleteDetail(r *responseObject) string {
	if r == nil {
		return "status=incomplete"
	}
	status := r.Status
	if status == "" {
		status = "incomplete"
	}
	if r.IncompleteDetails != nil && strings.TrimSpace(r.IncompleteDetails.Reason) != "" {
		return fmt.Sprintf("status=%s (%s)", status, strings.TrimSpace(r.IncompleteDetails.Reason))
	}
	return "status=" + status
}

func (r Runner) parseSSEResponse(ctx context.Context, body io.Reader) probeResponse {
	res := probeResponse{httpStatus: http.StatusOK}
	var (
		topPCreated   *float64
		topPCompleted *float64
		textChunks    strings.Builder
		completedOut  []map[string]any
		sawCompleted  bool
	)

	sc := bufio.NewScanner(body)
	sc.Buffer(make([]byte, 0, 64*1024), maxSSELineBytes)
	for sc.Scan() {
		line := strings.TrimRight(sc.Text(), "\r")
		if strings.HasPrefix(line, ": apiary-quota ") {
			if rawQuota := strings.TrimSpace(strings.TrimPrefix(line, ": apiary-quota ")); rawQuota != "" && r.OnQuota != nil {
				_ = r.OnQuota(ctx, rawQuota)
			}
			continue
		}
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		dataStr := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if dataStr == "" || dataStr == "[DONE]" {
			continue
		}
		var ev sseEvent
		if json.Unmarshal([]byte(dataStr), &ev) != nil {
			continue
		}
		switch ev.Type {
		case "response.output_text.delta":
			textChunks.WriteString(ev.Delta)
		case "response.created":
			if ev.Response != nil {
				if ev.Response.TopP != nil {
					topPCreated = ev.Response.TopP
				}
				if ev.Response.Temperature != nil {
					res.temperature = ev.Response.Temperature
				}
				if ev.Response.ServiceTier != "" {
					res.serviceTier = ev.Response.ServiceTier
				}
			}
		case "response.completed", "response.done":
			sawCompleted = true
			if ev.Response != nil {
				if ev.Response.TopP != nil {
					topPCompleted = ev.Response.TopP
				}
				if ev.Response.Temperature != nil {
					res.temperature = ev.Response.Temperature
				}
				if ev.Response.ServiceTier != "" {
					res.serviceTier = ev.Response.ServiceTier
				}
				res.inTok = ev.Response.Usage.Input
				res.outTok = ev.Response.Usage.Output
				completedOut = ev.Response.Output
				if hasJSONError(ev.Response.Error) {
					res.errCode = "stream_error"
					res.errDetail = extractErrorDetail(ev.Response.Error)
				} else if ev.Response.Status != "" && ev.Response.Status != "completed" {
					res.errCode = "invalid_response"
					res.errDetail = formatIncompleteDetail(ev.Response)
				}
			}
		case "response.incomplete":
			if ev.Response != nil {
				if ev.Response.TopP != nil {
					topPCompleted = ev.Response.TopP
				}
				res.inTok = ev.Response.Usage.Input
				res.outTok = ev.Response.Usage.Output
			}
			res.errCode = "invalid_response"
			res.errDetail = formatIncompleteDetail(ev.Response)
		case "error", "response.failed":
			if ev.Response != nil && ev.Response.TopP != nil {
				topPCompleted = ev.Response.TopP
			}
			res.errCode = "stream_error"
			switch {
			case hasJSONError(ev.Error):
				res.errDetail = extractErrorDetail(ev.Error)
			case ev.Response != nil && hasJSONError(ev.Response.Error):
				res.errDetail = extractErrorDetail(ev.Response.Error)
			default:
				res.errDetail = extractErrorDetail([]byte(dataStr))
			}
		}
	}

	if topPCompleted != nil {
		res.topP = topPCompleted
	} else {
		res.topP = topPCreated
	}

	if err := sc.Err(); err != nil && res.errCode == "" {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			res.errCode = "timeout"
			res.errDetail = "request timed out"
		} else if ctx.Err() != nil {
			res.errCode = ctx.Err().Error()
			res.errDetail = ctx.Err().Error()
		} else {
			res.errCode = "invalid_response"
			res.errDetail = truncateRunes(err.Error(), maxErrorPreview)
		}
		return res
	}

	if res.errCode != "" {
		return res
	}
	if !sawCompleted {
		res.errCode = "invalid_response"
		res.errDetail = "stream ended without response.completed"
		return res
	}
	reply := strings.TrimSpace(textChunks.String())
	if reply == "" {
		reply = extractReplyText(completedOut)
	}
	if reply == "" && res.outTok == 0 {
		res.errCode = "empty_response"
		return res
	}
	res.reply = truncateRunes(reply, maxReplyPreview)
	return res
}

func (r Runner) send(ctx context.Context, p Profile, instructions string, content []map[string]any) probeResponse {
	if r.BeforeRequest != nil {
		if err := r.BeforeRequest(ctx); err != nil {
			return probeResponse{errCode: err.Error(), errDetail: err.Error()}
		}
	}
	key := uuid.NewString()
	body, err := json.Marshal(map[string]any{
		"stream":       true,
		"store":        false,
		"model":        p.Model,
		"reasoning":    map[string]any{"effort": p.Effort},
		"instructions": instructions,
		"input": []map[string]any{
			{
				"type":    "message",
				"role":    "user",
				"content": content,
			},
		},
		"prompt_cache_key": key,
	})
	if err != nil {
		return probeResponse{errCode: "invalid_request"}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://worker/v1/responses", bytes.NewReader(body))
	if err != nil {
		return probeResponse{errCode: "invalid_request"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("X-Apiary-Gateway-Key-Id", "quality-"+key)
	req.Header.Set("X-Apiary-History", "gateway")
	req.Header.Set("X-Apiary-Raw-Probe", "1")

	resp, err := r.Client.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return probeResponse{errCode: "timeout", errDetail: "request timed out"}
		}
		if ctx.Err() != nil {
			return probeResponse{errCode: ctx.Err().Error(), errDetail: ctx.Err().Error()}
		}
		return probeResponse{errCode: "worker_unreachable", errDetail: truncateRunes(err.Error(), maxErrorPreview)}
	}
	defer resp.Body.Close()

	if rawQuota := resp.Header.Get("X-Apiary-Quota"); rawQuota != "" && r.OnQuota != nil {
		_ = r.OnQuota(ctx, rawQuota)
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
		return probeResponse{
			httpStatus: resp.StatusCode,
			errCode:    fmt.Sprintf("http_%d", resp.StatusCode),
			errDetail:  extractErrorDetail(raw),
		}
	}
	return r.parseSSEResponse(ctx, resp.Body)
}

func (r Runner) Execute(ctx context.Context, p Profile) Result {
	res := Result{
		Model:  p.Model,
		Effort: p.Effort,
		Total:  TotalChecks(),
		Checks: make([]Check, 0, TotalChecks()),
	}
	if !p.Valid() {
		res.Verdict = VerdictError
		res.Error = "invalid_profile"
		res.Finished = time.Now().UTC()
		return res
	}
	totalStart := time.Now()

	// Probe 1: minimal text request to inspect response.top_p.
	if r.Progress != nil {
		r.Progress(0, TotalChecks())
	}
	textStart := time.Now()
	tctx, tcancel := context.WithTimeout(ctx, checkTimeout)
	textResp := r.send(tctx, p, "Reply with OK.", []map[string]any{
		{"type": "input_text", "text": "hi"},
	})
	tcancel()

	textChk := Check{
		ID:           "text",
		Domain:       "text",
		HTTPStatus:   textResp.httpStatus,
		TopP:         textResp.topP,
		Temperature:  textResp.temperature,
		ServiceTier:  textResp.serviceTier,
		Reply:        textResp.reply,
		Error:        textResp.errDetail,
		ElapsedMs:    time.Since(textStart).Milliseconds(),
		InputTokens:  textResp.inTok,
		OutputTokens: textResp.outTok,
	}
	res.InputTokens += textResp.inTok
	res.OutputTokens += textResp.outTok
	res.TextTopP = textResp.topP
	switch {
	case textResp.errCode != "":
		textChk.Status = textResp.errCode
	case isNormalTopP(textResp.topP):
		textChk.Passed = true
		textChk.Status = "pass"
		res.Passed++
	case textResp.topP != nil:
		textChk.Status = VerdictDegraded
	default:
		textChk.Status = "missing_top_p"
	}
	res.Checks = append(res.Checks, textChk)

	// If even the minimal text probe failed (400 unsupported model, 401/403/429,
	// 5xx, timeout, etc.), stop immediately so we never mistake a model/account
	// rejection on Probe 2 for audio degradation or emit a contradictory "ok".
	if textResp.errCode != "" {
		res.Verdict = VerdictError
		res.TopPStatus = VerdictError
		res.AudioStatus = VerdictError
		res.Error = textResp.errCode
		res.Summary = "检测异常（文本探针未完成）"
		res.ElapsedMs = time.Since(totalStart).Milliseconds()
		res.Finished = time.Now().UTC()
		return res
	}

	// Probe 2: 0.5s builtin WAV via input_audio base64.
	if r.Progress != nil {
		r.Progress(1, TotalChecks())
	}
	audioStart := time.Now()
	actx, acancel := context.WithTimeout(ctx, checkTimeout)
	audioResp := r.send(actx, p, "Briefly describe what you hear in the audio in under 12 words.", []map[string]any{
		{"type": "input_text", "text": "What is in this audio?"},
		{"type": "input_audio", "audio_url": "data:audio/wav;base64," + testWAVBase64()},
	})
	acancel()

	audioChk := Check{
		ID:           "audio",
		Domain:       "audio",
		HTTPStatus:   audioResp.httpStatus,
		TopP:         audioResp.topP,
		Temperature:  audioResp.temperature,
		ServiceTier:  audioResp.serviceTier,
		Reply:        audioResp.reply,
		Error:        audioResp.errDetail,
		ElapsedMs:    time.Since(audioStart).Milliseconds(),
		InputTokens:  audioResp.inTok,
		OutputTokens: audioResp.outTok,
	}
	res.InputTokens += audioResp.inTok
	res.OutputTokens += audioResp.outTok
	res.AudioTopP = audioResp.topP

	lowerAudioErr := strings.ToLower(audioResp.errDetail)
	audioRejected := audioResp.httpStatus == http.StatusBadRequest ||
		audioResp.httpStatus == http.StatusUnsupportedMediaType ||
		audioResp.httpStatus == http.StatusUnprocessableEntity ||
		(audioResp.errCode == "stream_error" && (strings.Contains(lowerAudioErr, "audio") || strings.Contains(lowerAudioErr, "unsupported_content_type"))) ||
		(audioResp.errCode != "" && strings.Contains(lowerAudioErr, "audio"))

	switch {
	case audioResp.errCode == "" && audioResp.reply != "" && isAudioRefusalReply(audioResp.reply):
		res.AudioStatus = VerdictDegraded
		audioChk.Status = VerdictDegraded
	case audioResp.errCode == "" && audioResp.reply != "":
		res.AudioStatus = VerdictOK
		if audioResp.topP == nil || isNormalTopP(audioResp.topP) {
			audioChk.Passed = true
			audioChk.Status = "pass"
			res.Passed++
		} else {
			audioChk.Status = VerdictDegraded
		}
	case audioRejected:
		res.AudioStatus = VerdictDegraded
		audioChk.Status = VerdictDegraded
	default:
		res.AudioStatus = VerdictError
		if audioResp.errCode != "" {
			audioChk.Status = audioResp.errCode
		} else {
			audioChk.Status = "empty_response"
		}
	}
	res.Checks = append(res.Checks, audioChk)

	if r.Progress != nil {
		r.Progress(TotalChecks(), TotalChecks())
	}

	// Evaluate top_p across both probes (matching codex-probe's evaluate()).
	var topPValues []float64
	if textResp.topP != nil {
		topPValues = append(topPValues, *textResp.topP)
	}
	if audioResp.topP != nil {
		topPValues = append(topPValues, *audioResp.topP)
	}
	switch {
	case len(topPValues) == 0:
		res.TopPStatus = VerdictError
	default:
		allOne := true
		for _, v := range topPValues {
			if math.Abs(v-1.0) >= topPEpsilon {
				allOne = false
				break
			}
		}
		if allOne {
			res.TopPStatus = VerdictOK
		} else {
			res.TopPStatus = VerdictDegraded
		}
	}

	switch {
	case res.TopPStatus == VerdictOK && res.AudioStatus == VerdictOK:
		res.Verdict = VerdictOK
		res.Summary = "正常（top_p=1.0 且音频输入受支持）"
		score := 100.0
		res.Score = &score
	case res.TopPStatus == VerdictDegraded || res.AudioStatus == VerdictDegraded:
		res.Verdict = VerdictDegraded
		var reasons []string
		if res.TopPStatus == VerdictDegraded {
			reasons = append(reasons, fmt.Sprintf("top_p 偏离 1.0 (%s / %s)", formatTopPValue(res.TextTopP), formatTopPValue(res.AudioTopP)))
		}
		if res.AudioStatus == VerdictDegraded {
			reasons = append(reasons, "音频输入被拒绝或失效")
		}
		res.Summary = "疑似降智：" + strings.Join(reasons, "；")
		score := math.Round(1000*float64(res.Passed)/float64(TotalChecks())) / 10
		res.Score = &score
	default:
		res.Verdict = VerdictError
		res.Summary = "检测异常（请求未完整成功）"
		switch {
		case audioResp.errCode != "":
			res.Error = audioResp.errCode
		case res.TopPStatus == VerdictError:
			res.Error = "missing_top_p"
		case res.AudioStatus == VerdictError:
			res.Error = "empty_response"
		default:
			res.Error = "invalid_response"
		}
	}

	res.ElapsedMs = time.Since(totalStart).Milliseconds()
	res.Finished = time.Now().UTC()
	return res
}

// audioRefusalReplyRe detects degraded Codex models that return HTTP 200 to an
// input_audio probe while answering that they cannot hear/access/see the audio.
var audioRefusalReplyRe = regexp.MustCompile(`(?i)(?:` +
	`(?:can'?t|cannot|unable\s+to|don'?t|do\s+not|didn'?t|did\s+not|haven'?t|have\s+not|not\s+able\s+to)\s+(?:(?:directly|actually|currently)\s+)?(?:have\s+access\s+to|(?:access|hear|listen(?:\s+to)?|play|process|see|receive|received|read|open|analyze)(?:\s+or\s+(?:access|hear|listen(?:\s+to)?|play|process|see|receive|received|read|open|analyze))?)\s+(?:the\s+|this\s+|that\s+|any\s+|an\s+|your\s+)?(?:audio|sound|clip|recording|wav)` +
	`|no\s+audio(?:\s+(?:file|clip|input|recording|attachment))?\s+(?:(?:was\s+|is\s+)?(?:provided|attached|included|present|received|available|sent|uploaded)|in\s+(?:this|the|your)\s+message)` +
	`|(?:audio|sound)(?:\s+(?:file|clip|input|recording))?\s+(?:was\s+not|isn'?t|is\s+not|cannot\s+be|can'?t\s+be)\s+(?:provided|attached|included|accessible|heard|played|processed|received|sent)` +
	`|(?:无法|不能|没办法)(?:访问|听|听到|听见|播放|处理|读取|解析|查看).{0,8}(?:音频|声音|录音)` +
	`|(?:听不到|听不见|看不到|收不到).{0,8}(?:音频|声音|录音)` +
	`|(?:没有|未)(?:看到|收到|提供|附带).{0,8}(?:音频|声音|录音)` +
	`)`)

func isAudioRefusalReply(reply string) bool {
	normalized := strings.ReplaceAll(strings.TrimSpace(reply), "\u2019", "'")
	return audioRefusalReplyRe.MatchString(normalized)
}
