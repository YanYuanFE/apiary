package quality

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func reply(code int, b string) (*http.Response, error) {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(b))}, nil
}

var answers = []string{
	`{"first":"pérú.", "second":"CUBA"}`,
	`{"pos1_legal_moves":"30/2","pos1_checking_moves":"4.00","pos2_legal_moves":19}`,
	`{"message":"把坏卡退回给客户。"}`,
	`{"message":"NO_ONE GOT GAME TIME."}`,
	`{"steps":[12,16]}`,
	`{"sequence":[1,1,2,2,3,4,3],"misses":[4,5]}`,
	`{"build":"k6","credit_usd":75}`,
	`{"tariff_code":"cc 7","balance_usd":10060}`,
	`{"min_steps":13,"sequence":"CADACEACADADB"}`,
	`{"entries":["G:N/U","S:U/N","T:N/H","F:H/U","P:U/H"]}`,
	`{"candidate_id":"M5"}`,
	`{"released":["Coil","Dune","Elm","Fir","Gull","Hull"],"pending":["Ash","Bay"],"root_uses_remaining":2.0}`,
}

func trace(i int, call func(string, string)) {
	switch i {
	case 7:
		for _, id := range []string{"INDEX", "RULE", "CERT", "LEDGER", "TAR_C"} {
			call("fetch_document", fmt.Sprintf(`{"document_id":"%s"}`, id))
		}
	case 10:
		for _, id := range strings.Split("IABL", "") {
			call("probe_case", fmt.Sprintf(`{"case_id":"%s"}`, id))
		}
	case 11:
		call("inspect_queue", "{}")
		call("read_authorizations", "{}")
		for n, id := range []string{"Coil", "Dune", "Elm", "Fir", "Gull", "Hull"} {
			call("release_record", fmt.Sprintf(`{"record_id":"%s","approval_handle":"%s"}`, id, []string{"Birch", "Larch", "Birch", "Alder", "Finch", "Alder"}[n]))
		}
	}
}

func TestBankEndToEnd(t *testing.T) {
	if len(bank) != 12 {
		t.Fatal("bank")
	}
	for mode, count := range map[string]int{"quick": 4, "full": 12, "deep": 36} {
		seen := map[string]int{}
		client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(r.Body)
			var body struct {
				Input, Tools []object
				Instructions string
				Key          string `json:"prompt_cache_key"`
			}
			if json.Unmarshal(raw, &body) != nil || body.Instructions != instructions || body.Key == "" || strings.Contains(string(raw), `"grading":`) {
				t.Fatal("bad request")
			}
			seen[body.Key]++
			if len(body.Input) > 1 {
				if seen[body.Key] != 2 || body.Input[len(body.Input)-1]["type"] != "function_call_output" {
					t.Fatal("history")
				}
				return reply(200, `{"status":"completed","output":[],"usage":{"input_tokens":3,"output_tokens":2}}`)
			}
			for i, task := range bank {
				if task.Prompt != body.Input[0]["content"] {
					continue
				}
				if mode == "quick" && !task.quick() || len(body.Tools) != 1+len(task.Tools) {
					t.Fatal("wrong task/contract")
				}
				var output []object
				add := func(name, args string) {
					output = append(output, object{"type": "function_call", "name": name, "arguments": args, "call_id": fmt.Sprint(len(output) + 1)})
				}
				trace(i, add)
				add("submit_answer", "{}")
				add("submit_answer", answers[i])
				add("submit_answer", `{"a":1e999}`)
				b, _ := json.Marshal(output)
				return reply(200, fmt.Sprintf(`{"status":"completed","output":%s,"usage":{"input_tokens":2,"output_tokens":2}}`, b))
			}
			t.Fatal("unknown prompt")
			return nil, nil
		})}
		run := Run{Profile: Profile{Mode: mode, Bank: Bank, Model: "gpt-5.4", Effort: "high"}}
		Runner{Client: client}.Execute(t.Context(), &run)
		if run.Error != "" || run.Score == nil || *run.Score != 100 || len(run.Samples) != count || len(seen) != count || run.Input != int64(5*count) || run.Output != int64(4*count) || mode != "quick" && len(run.Dimensions) != 6 {
			t.Fatalf("%s: %+v", mode, run)
		}
	}
}

func TestNoGuessAndInvalidOperations(t *testing.T) {
	for _, i := range []int{7, 10, 11} {
		s := newSimulator(bank[i])
		s.call("submit_answer", arguments(answers[i]))
		for _, v := range s.checks() {
			if v {
				t.Fatal("accepted a guess")
			}
		}
		s.call("unknown", object{})
		trace(i, func(name, a string) { s.call(name, arguments(a)) })
		for _, v := range s.checks() {
			if v {
				t.Fatal("accepted invalid trace")
			}
		}
	}
	s := newSimulator(bank[1])
	s.call("submit_answer", arguments(`{"pos1_legal_moves":15,"pos1_checking_moves":true,"extra":1}`))
	if c := s.checks(); len(c) != 3 || !c["pos1_legal_moves"] || c["pos1_checking_moves"] || c["pos2_legal_moves"] {
		t.Fatal(c)
	}
	if normalize("_PERU_") == "peru" || normalize("-CUBA-") == "cuba" {
		t.Fatal("alias")
	}
	for _, raw := range []string{`{"a":1e999}`, `{"x":"` + strings.Repeat("😀", 50000) + `"}`, `{"x":` + strings.Repeat("[", 20) + "1" + strings.Repeat("]", 20) + "}", `{"x":1,"x":2}`, "[]", "{}{}", "null"} {
		if arguments(raw) != nil {
			t.Fatal(raw)
		}
	}
	if numeric("1.000000000000001", 1) || numeric("0/0", 1) || !numeric("０４/２", 2) {
		t.Fatal("numeric")
	}
}

func TestInvalidResponseNeverScores(t *testing.T) {
	for _, code := range []int{401, 429, 503, 200, 0} {
		first := true
		runner := Runner{Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			if first {
				first = false
				return reply(200, `{"status":"completed","output":[{"type":"function_call","name":"submit_answer","call_id":"c","arguments":"{}"}],"usage":{"input_tokens":1,"output_tokens":1}}`)
			}
			if code == 0 {
				return nil, context.DeadlineExceeded
			}
			return reply(code, `{"status":"incomplete","output":[],"secret":"redact-me"}`)
		})}}
		r := Run{Profile: Profile{Bank: Bank, Mode: "full", Model: "gpt-5", Effort: "high"}}
		runner.Execute(t.Context(), &r)
		data, _ := json.Marshal(r)
		if r.Error == "" || r.Score != nil || r.Samples[0].Score != nil || strings.Contains(string(data), "redact-me") {
			t.Fatal(string(data))
		}
	}
}

func TestReference(t *testing.T) {
	if _, err := loadReference(t.Context(), []byte("bad"), t.TempDir()); err == nil {
		t.Fatal("corrupt archive")
	}
	path := os.Getenv("APIARY_TEST_DUBIAS_ARCHIVE")
	if path == "" {
		t.Skip("optional offline reference archive")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	d, err := loadReference(t.Context(), b, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if d.BuiltAt() == "" {
		t.Fatal("reference")
	}
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "quality"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "quality", dataFile), b, 0600); err != nil {
		t.Fatal(err)
	}
	runner := Runner{DataDir: root, Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "worker" || r.Header.Get("Authorization") != "" {
			t.Fatal("external challenge")
		}
		text := strings.Repeat("17 244 83 333 96 258 174 316 71 126 ", 35)
		return reply(200, fmt.Sprintf(`{"status":"completed","output":[{"type":"message","content":[{"type":"output_text","text":"%s"}]}],"usage":{"input_tokens":1,"output_tokens":2}}`, text))
	})}}
	r := Run{Profile: Profile{Model: "gpt-5.4", Mode: "fingerprint", Bank: FingerprintBank, Effort: "high"}}
	runner.Execute(t.Context(), &r)
	if len(r.Samples) != 3 || r.Error != "" || r.Score != nil || r.Fingerprint == nil || r.Fingerprint.Prediction == "" {
		t.Fatalf("fingerprint %+v", r)
	}
	state := State{Status: Degraded}
	state.Apply(&r, Baseline{}, true)
	if !state.Held() {
		t.Fatal("fingerprint changed state")
	}
}

func TestReasoningExhaustionScoresNoSubmission(t *testing.T) {
	// Completed reply with reasoning-only output tokens (no visible text, no submit_answer)
	// must score 0 (no_submission) so degraded accounts do not dodge scoring as invalid runs.
	exhausted := Runner{Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		return reply(200, `{"status":"completed","output":[{"type":"reasoning"}],"usage":{"input_tokens":3711,"output_tokens":16062}}`)
	})}}
	run := Run{Profile: Profile{Bank: Bank, Mode: "quick", Model: "gpt-6.3-astra", Effort: "high"}}
	exhausted.Execute(t.Context(), &run)
	if run.Error != "" || run.Score == nil || *run.Score != 0 || len(run.Samples) != 4 {
		t.Fatalf("expected scored 0 run on reasoning-only exhaustion, got %+v", run)
	}
	for _, s := range run.Samples {
		if s.Status != "no_submission" || s.Score == nil || *s.Score != 0 {
			t.Fatalf("unexpected sample: %+v", s)
		}
	}

	// Truly empty completed reply with zero output tokens remains empty_response (invalid).
	empty := Runner{Client: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		return reply(200, `{"status":"completed","output":[],"usage":{"input_tokens":100,"output_tokens":0}}`)
	})}}
	bad := Run{Profile: Profile{Bank: Bank, Mode: "quick", Model: "gpt-6.3-astra", Effort: "high"}}
	empty.Execute(t.Context(), &bad)
	if bad.Error != "empty_response" || bad.Score != nil {
		t.Fatalf("expected empty_response invalid run on zero output tokens, got %+v", bad)
	}
}
