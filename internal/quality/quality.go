// Package quality provides passive Codex model-mismatch observation and a
// lightweight 3-check manual single-turn probe.
package quality

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

const checkTimeout = 90 * time.Second

// Observation records a passive requested-vs-actual model check from live traffic.
type Observation struct {
	Requested string    `json:"requested"`
	Actual    string    `json:"actual"`
	Source    string    `json:"source"`
	Mismatch  bool      `json:"mismatch"`
	At        time.Time `json:"at"`
}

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
	ID           string `json:"id"`
	Domain       string `json:"domain"`
	Passed       bool   `json:"passed"`
	Status       string `json:"status"`
	ElapsedMs    int64  `json:"elapsed_ms"`
	InputTokens  int64  `json:"input_tokens"`
	OutputTokens int64  `json:"output_tokens"`
}

type Result struct {
	Model        string    `json:"model"`
	Effort       string    `json:"effort"`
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
	LastRun    *Result      `json:"last_run,omitempty"`
	Observed   int          `json:"observed"`
	Mismatches int          `json:"mismatches"`
	Last       *Observation `json:"last,omitempty"`
	Mismatch   *Observation `json:"mismatch,omitempty"`
}

type probeCase struct {
	id     string
	domain string
	prompt string
	grade  func(raw string) bool
}

var probeCases = []probeCase{
	{
		id:     "reasoning_schedule",
		domain: "reasoning",
		prompt: `Solve this scheduling puzzle. Four jobs A, B, C, D run in positions 1 to 4 (each position used once). Rules: (1) B runs immediately after A. (2) D cannot be position 1 or 4. (3) C runs before A. Compute total_cost = 10*pos(A) + 20*pos(B) + 30*pos(C) + 40*pos(D). Return ONLY a JSON object with keys "order" (array of 4 strings) and "total_cost" (integer), no extra text.`,
		grade: func(raw string) bool {
			var ans struct {
				Order     []string `json:"order"`
				TotalCost *int     `json:"total_cost"`
			}
			if !decodeJSONObject(raw, &ans) || ans.TotalCost == nil {
				return false
			}
			return slices.Equal(ans.Order, []string{"C", "D", "A", "B"}) && *ans.TotalCost == 220
		},
	},
	{
		id:     "code_trace",
		domain: "code",
		prompt: `Trace this pseudocode starting from x = 7, y = 3, acc = 0. For i from 1 to 6 inclusive: if (x + i) % 3 == 0 then x = x + 4; acc = acc + x; else if i % 2 == 0 then y = y * 2 - 1; acc = acc + y; else x = x - 1; acc = acc + (x ^ y) where ^ is bitwise XOR. Return ONLY a JSON object with integer keys "x", "y", "acc", no extra text.`,
		grade: func(raw string) bool {
			var ans struct {
				X   *int `json:"x"`
				Y   *int `json:"y"`
				Acc *int `json:"acc"`
			}
			if !decodeJSONObject(raw, &ans) || ans.X == nil || ans.Y == nil || ans.Acc == nil {
				return false
			}
			return *ans.X == 14 && *ans.Y == 17 && *ans.Acc == 60
		},
	},
	{
		id:     "instruction_format",
		domain: "instruction",
		prompt: `Given tokens ["k7", "a12", "m3", "b9", "z12", "c4"]: (1) Keep only tokens whose numeric suffix is >= 4. (2) Sort kept tokens by numeric suffix descending, breaking ties by letter ascending. (3) Uppercase each letter and join with "-" as "joined". (4) Compute "sum" as the integer sum of the numeric suffixes of the kept tokens. Return ONLY a JSON object with keys "joined" (string) and "sum" (integer), no extra text.`,
		grade: func(raw string) bool {
			var ans struct {
				Joined string `json:"joined"`
				Sum    *int   `json:"sum"`
			}
			if !decodeJSONObject(raw, &ans) || ans.Sum == nil {
				return false
			}
			return ans.Joined == "A12-Z12-B9-K7-C4" && *ans.Sum == 44
		},
	},
}

func TotalChecks() int { return len(probeCases) }

func decodeJSONObject(raw string, dst any) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	if json.Unmarshal([]byte(s), dst) == nil {
		return true
	}
	start := strings.IndexByte(s, '{')
	end := strings.LastIndexByte(s, '}')
	if start < 0 || end <= start {
		return false
	}
	return json.Unmarshal([]byte(s[start:end+1]), dst) == nil
}

type Runner struct {
	Client        *http.Client
	Progress      func(done, total int)
	BeforeRequest func(context.Context) error
	OnQuota       func(context.Context, string) error
}

type workerResponse struct {
	Output []map[string]any `json:"output"`
	Status string           `json:"status"`
	Error  any              `json:"error"`
	Usage  struct {
		Input  int64 `json:"input_tokens"`
		Output int64 `json:"output_tokens"`
	} `json:"usage"`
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

func (r Runner) ask(ctx context.Context, p Profile, prompt string) (string, int64, int64, error) {
	if r.BeforeRequest != nil {
		if err := r.BeforeRequest(ctx); err != nil {
			return "", 0, 0, err
		}
	}
	key := uuid.NewString()
	body, err := json.Marshal(map[string]any{
		"stream":           false,
		"store":            false,
		"model":            p.Model,
		"reasoning":        map[string]any{"effort": p.Effort},
		"instructions":     "Answer concisely and return strictly valid JSON as requested.",
		"input":            []map[string]any{{"role": "user", "content": prompt}},
		"prompt_cache_key": key,
	})
	if err != nil {
		return "", 0, 0, errors.New("invalid_request")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://worker/v1/responses", bytes.NewReader(body))
	if err != nil {
		return "", 0, 0, errors.New("invalid_request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Apiary-Gateway-Key-Id", "quality-"+key)
	req.Header.Set("X-Apiary-History", "gateway")

	resp, err := r.Client.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return "", 0, 0, errors.New("timeout")
		}
		if ctx.Err() != nil {
			return "", 0, 0, ctx.Err()
		}
		return "", 0, 0, errors.New("worker_unreachable")
	}
	defer resp.Body.Close()

	if rawQuota := resp.Header.Get("X-Apiary-Quota"); rawQuota != "" && r.OnQuota != nil {
		_ = r.OnQuota(ctx, rawQuota)
	}
	if resp.StatusCode != http.StatusOK {
		return "", 0, 0, fmt.Errorf("http_%d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20+1))
	var out workerResponse
	if err != nil || len(raw) > 2<<20 || json.Unmarshal(raw, &out) != nil || out.Error != nil || out.Status != "completed" {
		return "", 0, 0, errors.New("invalid_response")
	}
	text := extractReplyText(out.Output)
	if text == "" && out.Usage.Output == 0 {
		return "", out.Usage.Input, out.Usage.Output, errors.New("empty_response")
	}
	return text, out.Usage.Input, out.Usage.Output, nil
}

func (r Runner) Execute(ctx context.Context, p Profile) Result {
	res := Result{
		Model:  p.Model,
		Effort: p.Effort,
		Total:  len(probeCases),
		Checks: make([]Check, 0, len(probeCases)),
	}
	if !p.Valid() {
		res.Error = "invalid_profile"
		res.Finished = time.Now().UTC()
		return res
	}
	totalStart := time.Now()
	for i, tc := range probeCases {
		if r.Progress != nil {
			r.Progress(i, len(probeCases))
		}
		start := time.Now()
		cctx, cancel := context.WithTimeout(ctx, checkTimeout)
		reply, inTok, outTok, err := r.ask(cctx, p, tc.prompt)
		cancel()

		chk := Check{
			ID:           tc.id,
			Domain:       tc.domain,
			ElapsedMs:    time.Since(start).Milliseconds(),
			InputTokens:  inTok,
			OutputTokens: outTok,
		}
		res.InputTokens += inTok
		res.OutputTokens += outTok
		if err != nil {
			chk.Status = err.Error()
			res.Checks = append(res.Checks, chk)
			res.Error = chk.Status
			res.ElapsedMs = time.Since(totalStart).Milliseconds()
			res.Finished = time.Now().UTC()
			return res
		}
		if tc.grade(reply) {
			chk.Passed = true
			chk.Status = "pass"
			res.Passed++
		} else {
			chk.Status = "fail"
		}
		res.Checks = append(res.Checks, chk)
	}
	if r.Progress != nil {
		r.Progress(len(probeCases), len(probeCases))
	}
	score := math.Round(1000*float64(res.Passed)/float64(len(probeCases))) / 10
	res.Score = &score
	res.ElapsedMs = time.Since(totalStart).Milliseconds()
	res.Finished = time.Now().UTC()
	return res
}
