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
	kind             string // "text_delta" | "thinking_delta" | "signature_delta" | "redacted_thinking" | "quota"
	text             string
	redactedThinking string
	quota            *UsageReport
}

// parseTapLine decodes one NDJSON line emitted by tap.js into zero or more tapEvents.
func parseTapLine(raw []byte) *tapEvent {
	var line struct {
		Open bool              `json:"open"`
		H    map[string]string `json:"h"`
		E    json.RawMessage   `json:"e"`
	}
	if json.Unmarshal(raw, &line) != nil {
		return nil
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
		Type         string `json:"type"`
		ContentBlock *struct {
			Type string `json:"type"`
			Data string `json:"data"`
		} `json:"content_block"`
		Delta *struct {
			Type      string `json:"type"`
			Text      string `json:"text"`
			Thinking  string `json:"thinking"`
			Signature string `json:"signature"`
		} `json:"delta"`
	}
	if json.Unmarshal(line.E, &ev) != nil {
		return nil
	}
	switch ev.Type {
	case "content_block_start":
		if ev.ContentBlock != nil && ev.ContentBlock.Type == "redacted_thinking" && ev.ContentBlock.Data != "" {
			return &tapEvent{kind: "redacted_thinking", redactedThinking: ev.ContentBlock.Data}
		}
	case "content_block_delta":
		if ev.Delta == nil {
			return nil
		}
		switch ev.Delta.Type {
		case "text_delta":
			if ev.Delta.Text != "" {
				return &tapEvent{kind: "text_delta", text: ev.Delta.Text}
			}
		case "thinking_delta":
			if ev.Delta.Thinking != "" {
				return &tapEvent{kind: "thinking_delta", text: ev.Delta.Thinking}
			}
		case "signature_delta":
			if ev.Delta.Signature != "" {
				return &tapEvent{kind: "signature_delta", text: ev.Delta.Signature}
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
