package quality

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"time"

	"github.com/google/uuid"
)

type Profile struct {
	Bank   string `json:"bank"`
	Model  string `json:"model"`
	Effort string `json:"effort"`
	Mode   string `json:"mode"`
}

var modelName = regexp.MustCompile(`^(gpt-|o[0-9]|codex-)[a-z0-9.-]{0,80}$`)

func ValidModel(name string) bool { return modelName.MatchString(name) }

func (p Profile) Valid() bool {
	if !ValidModel(p.Model) {
		return false
	}
	switch p.Effort {
	case "low", "medium", "high", "xhigh":
	default:
		return false
	}
	switch p.Mode {
	case "full", "quick", "deep":
		return p.Bank == Bank
	case "fingerprint":
		return p.Bank == FingerprintBank
	}
	return false
}

type Usage struct {
	Input  int64 `json:"input_tokens"`
	Output int64 `json:"output_tokens"`
}
type Sample struct {
	ID      string          `json:"id"`
	Domain  string          `json:"domain"`
	Round   int             `json:"round"`
	Status  string          `json:"status"`
	Score   *float64        `json:"score"`
	Checks  map[string]bool `json:"checks,omitempty"`
	Turns   int             `json:"turns"`
	Calls   int             `json:"calls"`
	Elapsed int64           `json:"elapsed_ms"`
	Usage
}
type Run struct {
	Group string `json:"group_id"`
	Profile
	ID          int64              `json:"id"`
	Account     string             `json:"account_id"`
	Source      string             `json:"source"`
	Started     time.Time          `json:"started"`
	Finished    time.Time          `json:"finished"`
	Error       string             `json:"error,omitempty"`
	Samples     []Sample           `json:"samples"`
	Dimensions  map[string]float64 `json:"dimensions,omitempty"`
	Score       *float64           `json:"score"`
	Baseline    *float64           `json:"baseline,omitempty"`
	Verdict     string             `json:"verdict,omitempty"`
	Fingerprint *Fingerprint       `json:"fingerprint,omitempty"`
	Usage
}

type Runner struct {
	// Transport is bound to exactly one private Worker socket by the caller.
	Client        *http.Client
	DataDir       string
	Progress      func(int, int)
	BeforeRequest func(context.Context) error
	OnQuota       func(context.Context, string) error
}
type response struct {
	Output []object
	Status string
	Error  any
	Usage  struct {
		Input  *int64 `json:"input_tokens"`
		Output *int64 `json:"output_tokens"`
	}
}

func (r Runner) request(ctx context.Context, p Profile, sample *Sample, input []object, tools []object, key string) ([]object, error) {
	body := object{"stream": false, "store": false, "model": p.Model, "reasoning": object{"effort": p.Effort}, "input": input, "prompt_cache_key": key}
	if len(tools) > 0 {
		body["tools"] = tools
		body["instructions"] = instructions
	}
	b, err := json.Marshal(body)
	if err != nil || len(b) > 12<<20 {
		return nil, errors.New("input_limit")
	}
	req, err := http.NewRequestWithContext(ctx, "POST", "http://worker/v1/responses", bytes.NewReader(b))
	if err != nil {
		return nil, errors.New("invalid_request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Apiary-Gateway-Key-Id", "quality-"+key)
	req.Header.Set("X-Apiary-History", "gateway")
	if r.BeforeRequest != nil {
		if err := r.BeforeRequest(ctx); err != nil {
			return nil, err
		}
	}
	sample.Turns++
	resp, err := r.Client.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, errors.New("timeout")
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("worker_unreachable")
	}
	defer resp.Body.Close()
	if raw := resp.Header.Get("X-Apiary-Quota"); raw != "" && r.OnQuota != nil {
		if err := r.OnQuota(ctx, raw); err != nil {
			return nil, errors.New("quota_update_failed")
		}
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http_%d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20+1))
	var out response
	if err != nil || len(raw) > 8<<20 || json.Unmarshal(raw, &out) != nil || out.Error != nil || out.Status != "completed" || out.Output == nil {
		return nil, errors.New("invalid_response")
	}
	u := out.Usage
	if u.Input == nil || u.Output == nil || *u.Input < 0 || *u.Output < 0 || *u.Input > 1<<32 || *u.Output > 1<<32 {
		return nil, errors.New("invalid_usage")
	}
	sample.Input += *u.Input
	sample.Output += *u.Output
	return out.Output, nil
}

func (r Runner) assess(ctx context.Context, p Profile, t task, sample *Sample) error {
	sim := newSimulator(t)
	history := []object{{"role": "user", "content": t.Prompt}}
	seen := map[string]bool{}
	key := uuid.NewString()
	for range 16 {
		beforeOut := sample.Output
		output, err := r.request(ctx, p, sample, history, t.tools(), key)
		if err != nil {
			return err
		}
		turnOut := sample.Output - beforeOut
		var results []object
		visible := false
		for _, item := range output {
			typ, _ := item["type"].(string)
			if typ == "" {
				return errors.New("invalid_output")
			}
			if typ == "message" {
				switch content := item["content"].(type) {
				case string:
					visible = visible || content != ""
				case []any:
					for _, part := range content {
						m, _ := part.(object)
						text, _ := m["text"].(string)
						visible = visible || text != ""
					}
				}
			}
			if typ != "function_call" {
				continue
			}
			id, _ := item["call_id"].(string)
			name, _ := item["name"].(string)
			raw, ok := item["arguments"].(string)
			if id == "" || seen[id] || name == "" || !ok {
				return errors.New("invalid_call")
			}
			seen[id] = true
			sample.Calls++
			if sample.Calls > 48 {
				return errors.New("call_limit")
			}
			result, _ := json.Marshal(sim.call(name, arguments(raw)))
			results = append(results, object{"type": "function_call_output", "call_id": id, "output": string(result)})
		}
		if len(results) > 0 {
			history = append(append(history, output...), results...)
			continue
		}
		if sim.answer == nil {
			// A completed response that spent output tokens (e.g. reasoning exhaustion
			// without visible text or submit_answer) is a non-submission (0 score),
			// not a transport failure. Reserve empty_response for zero-output replies.
			if !visible && turnOut == 0 {
				return errors.New("empty_response")
			}
			sample.Status = "no_submission"
			sample.Score = new(float64)
			return nil
		}
		sample.Checks = sim.checks()
		if len(sample.Checks) == 0 {
			return errors.New("ungradable")
		}
		var passed float64
		for _, v := range sample.Checks {
			if v {
				passed++
			}
		}
		score := passed / float64(len(sample.Checks))
		sample.Score = &score
		sample.Status = "incorrect"
		if score == 1 {
			sample.Status = "correct"
		}
		return nil
	}
	return errors.New("turn_limit")
}

func (run *Run) add(sample Sample, started time.Time, err error) {
	sample.Elapsed = time.Since(started).Milliseconds()
	if err != nil {
		sample.Status = err.Error()
		run.Error = sample.Status
	}
	run.Samples = append(run.Samples, sample)
	run.Input += sample.Input
	run.Output += sample.Output
}

// A failed turn invalidates the entire assessment, including failures after
// submit_answer. Never turn a transport failure into evidence against a Hive.
func (r Runner) Execute(ctx context.Context, run *Run) {
	if !run.Profile.Valid() {
		run.Error = "invalid_profile"
		return
	}
	if run.Mode == "fingerprint" {
		r.fingerprint(ctx, run)
		return
	}
	total, rounds := len(bank), 1
	if run.Mode == "quick" {
		total = 4
	}
	if run.Mode == "deep" {
		rounds = 3
		total *= rounds
	}
	scores := map[string]float64{}
	counts := map[string]int{}
	var sum float64
	for round := 1; round <= rounds; round++ {
		for _, t := range bank {
			if run.Mode == "quick" && !t.quick() {
				continue
			}
			if r.Progress != nil {
				r.Progress(len(run.Samples), total)
			}
			start := time.Now()
			sample := Sample{ID: t.ID, Domain: t.Domain, Round: round}
			turn, cancel := context.WithTimeout(ctx, 8*time.Minute)
			err := r.assess(turn, run.Profile, t, &sample)
			cancel()
			run.add(sample, start, err)
			if err != nil {
				return
			}
			scores[t.Domain] += *sample.Score
			counts[t.Domain]++
			sum += *sample.Score
		}
	}
	if len(run.Samples) != total {
		run.Error = "incomplete"
		return
	}
	for d, v := range scores {
		scores[d] = 100 * v / float64(counts[d])
	}
	score := 100 * sum / float64(total)
	run.Dimensions = scores
	run.Score = &score
}
