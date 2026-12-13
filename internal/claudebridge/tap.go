package claudebridge

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

//go:embed tap.js
var claudeTapJS []byte

// stageTapFiles writes apiary-claude-tap.js and creates an empty tap.ndjson file inside cwd.
func stageTapFiles(cwd string) (scriptPath, tapLogPath, guardPath string, err error) {
	scriptPath = filepath.Join(cwd, "apiary-claude-tap.js")
	if err = os.WriteFile(scriptPath, claudeTapJS, 0o600); err != nil {
		return "", "", "", fmt.Errorf("write tap script: %w", err)
	}
	tapLogPath = filepath.Join(cwd, "tap.ndjson")
	if err = os.WriteFile(tapLogPath, nil, 0o600); err != nil {
		return "", "", "", fmt.Errorf("create tap log: %w", err)
	}
	guardPath = filepath.Join(cwd, "guard.json")
	return scriptPath, tapLogPath, guardPath, nil
}

type tapEvent struct {
	index             int
	callID, name      string
	input             json.RawMessage
	stream            int
	estimated         int
	usage             UsageMetrics
	msgID, stopReason string
	kind              string // "text_delta" | "thinking_delta" | "signature_delta" | "redacted_thinking" | "quota"
	text              string
	signature         string
	redactedThinking  string
	quota             *UsageReport
}

// parseTapLine decodes one NDJSON line emitted by tap.js into zero or more tapEvents.
func parseTapLine(raw []byte) (event *tapEvent) {
	var line struct {
		Stream int               `json:"s"`
		End    string            `json:"end"`
		Open   bool              `json:"open"`
		H      map[string]string `json:"h"`
		E      json.RawMessage   `json:"e"`
	}
	if json.Unmarshal(raw, &line) != nil {
		return nil
	}
	defer func() {
		if event != nil {
			event.stream = line.Stream
		}
	}()
	if line.End == "cut" || line.End == "done" {
		return &tapEvent{kind: line.End}
	}
	if line.Open && len(line.H) > 0 {
		if q := ParseAnthropicRateLimitHeaders(line.H); q != nil {
			return &tapEvent{kind: "quota", quota: q}
		}
		return nil
	}
	if len(line.E) == 0 {
		return nil
	}
	var ev struct {
		Index   int
		Type    string `json:"type"`
		Usage   UsageMetrics
		Message struct {
			ID    string
			Usage UsageMetrics
		} `json:"message"`
		ContentBlock *struct {
			ID, Name                  string
			Text, Thinking, Signature string
			Input                     json.RawMessage
			Type                      string `json:"type"`
			Data                      string `json:"data"`
		} `json:"content_block"`
		Delta *struct {
			Estimated  int    `json:"estimated_tokens"`
			Partial    string `json:"partial_json"`
			Type       string `json:"type"`
			Text       string `json:"text"`
			Thinking   string `json:"thinking"`
			Signature  string `json:"signature"`
			StopReason string `json:"stop_reason"`
		} `json:"delta"`
	}
	if json.Unmarshal(line.E, &ev) != nil {
		return nil
	}
	switch ev.Type {
	case "message_start":
		return &tapEvent{kind: ev.Type, msgID: ev.Message.ID, usage: ev.Message.Usage}
	case "message_stop":
		return &tapEvent{kind: ev.Type}
	case "message_delta":
		if ev.Delta != nil {
			return &tapEvent{kind: ev.Type, stopReason: ev.Delta.StopReason, usage: ev.Usage}
		}
	case "content_block_stop":
		return &tapEvent{kind: ev.Type, index: ev.Index}
	case "content_block_start":
		if b := ev.ContentBlock; b != nil && b.Type == "text" && b.Text != "" {
			return &tapEvent{kind: "text_delta", index: ev.Index, text: b.Text}
		}
		if b := ev.ContentBlock; b != nil && b.Type == "thinking" && (b.Thinking != "" || b.Signature != "") {
			return &tapEvent{kind: b.Type, index: ev.Index, text: b.Thinking, signature: b.Signature}
		}
		if b := ev.ContentBlock; b != nil && b.Type == "tool_use" {
			return &tapEvent{kind: b.Type, index: ev.Index, callID: b.ID, name: b.Name, input: b.Input}
		}
		if ev.ContentBlock != nil && ev.ContentBlock.Type == "redacted_thinking" && ev.ContentBlock.Data != "" {
			return &tapEvent{kind: "redacted_thinking", index: ev.Index, redactedThinking: ev.ContentBlock.Data}
		}
	case "content_block_delta":
		if ev.Delta == nil {
			return nil
		}
		switch ev.Delta.Type {
		case "input_json_delta":
			return &tapEvent{kind: ev.Delta.Type, index: ev.Index, text: ev.Delta.Partial}
		case "text_delta":
			if ev.Delta.Text != "" {
				return &tapEvent{kind: "text_delta", index: ev.Index, text: ev.Delta.Text}
			}
		case "thinking_delta":
			if ev.Delta.Thinking != "" || ev.Delta.Estimated > 0 {
				return &tapEvent{kind: "thinking_delta", index: ev.Index, text: ev.Delta.Thinking, estimated: ev.Delta.Estimated}
			}
		case "signature_delta":
			if ev.Delta.Signature != "" {
				return &tapEvent{kind: "signature_delta", index: ev.Index, text: ev.Delta.Signature}
			}
		}
	}
	return nil
}

// ParseAnthropicRateLimitHeaders extracts passive 5h/7d/overage quota windows from
// anthropic-ratelimit-unified-* response headers captured by tap.js.
func ParseAnthropicRateLimitHeaders(hdr map[string]string) *UsageReport {
	if len(hdr) == 0 {
		return nil
	}
	rep := &UsageReport{
		UsageScope: "passive",
		Windows:    []UsageWindow{},
	}
	parsePct := func(k string) (float64, bool) {
		v := strings.TrimSpace(hdr[k])
		if v == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return 0, false
		}
		// Anthropic sends utilization as 0..1 fraction (e.g. 0.42 -> 42%).
		if f >= 0 && f <= 1 {
			f *= 100
		}
		return math.Max(0, math.Min(100, math.Round(f*10)/10)), true
	}
	parseReset := func(k string) string {
		v := strings.TrimSpace(hdr[k])
		if v == "" {
			return ""
		}
		if sec, err := strconv.ParseInt(v, 10, 64); err == nil && sec > 1_000_000_000 {
			return time.Unix(sec, 0).UTC().Format(time.RFC3339)
		}
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			return t.UTC().Format(time.RFC3339)
		}
		return ""
	}

	if pct, ok := parsePct("anthropic-ratelimit-unified-5h-utilization"); ok {
		reset := parseReset("anthropic-ratelimit-unified-5h-reset")
		rep.Quota5hUsedPct = pct
		rep.Reset5hAt = reset
		rep.Windows = append(rep.Windows, UsageWindow{
			Name:        "5 hours",
			Key:         "five_hour",
			Utilization: pct,
			ResetsAt:    reset,
		})
	}
	if pct, ok := parsePct("anthropic-ratelimit-unified-7d-utilization"); ok {
		reset := parseReset("anthropic-ratelimit-unified-7d-reset")
		rep.Quota7dUsedPct = pct
		rep.Reset7dAt = reset
		rep.Windows = append(rep.Windows, UsageWindow{
			Name:        "7 days",
			Key:         "seven_day",
			Utilization: pct,
			ResetsAt:    reset,
		})
	}
	if status := strings.ToLower(strings.TrimSpace(hdr["anthropic-ratelimit-unified-overage-status"])); status == "allowed" {
		rep.HasCredits = true
	}
	if len(rep.Windows) == 0 && !rep.HasCredits {
		return nil
	}
	return rep
}
