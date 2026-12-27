package codexbridge

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apiary-dev/apiary/internal/provider"
)

func TestCodexRejectedHistoryMessages(t *testing.T) {
	const (
		input   = `{"model":"gpt-5","input":[{"type":"reasoning","encrypted_content":"old_seal"},{"role":"user","content":"question"}]}`
		verify  = "The encrypted content for item rs_123 could not be verified."
		decrypt = "Encrypted content could not be decrypted or parsed."
	)
	for _, tc := range []struct {
		name, message, code, kind string
		sse, retry                bool
	}{
		{"http", verify, "invalid_request_error", "", false, true},
		{"sse", decrypt, "", "invalid_request_error", true, true},
		{"invalid reasoning", "Invalid encrypted reasoning", "invalid_request_error", "", false, true},
		{"foreign reasoning", "Encrypted reasoning was created for a different account or provider", "", "invalid_request_error", true, true},
		{"foreign policy", "invalid encrypted reasoning", "content_policy_violation", "", false, false},
		{"different user", "encrypted reasoning was created for a different user", "invalid_request_error", "", true, false},
		{"http policy", verify, "content_policy_violation", "", false, false},
		{"sse policy", decrypt, "invalid_request_error", "safety_violation", true, false},
		{"unrelated validation", "The encrypted content field is required.", "invalid_request_error", "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					w.WriteHeader(http.StatusUpgradeRequired)
					return
				}
				n := posts.Add(1)
				raw, _ := io.ReadAll(r.Body)
				if !strings.Contains(string(raw), "question") || strings.Contains(string(raw), "old_seal") != (n == 1) {
					t.Errorf("unexpected request %d: %s", n, raw)
				}
				if n > 1 {
					fmt.Fprint(w, "data: "+`{"type":"response.completed","response":{"id":"ok","output":[{"type":"message","content":"answer"}]}}`+"\n\n")
					return
				}
				failure := fmt.Sprintf(`{"type":%q,"code":%q,"message":%q}`, tc.kind, tc.code, tc.message)
				if tc.sse {
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprint(w, "data: "+`{"type":"response.created","response":{"id":"rejected"}}`+"\n\n")
					fmt.Fprintf(w, "data: "+`{"type":"response.failed","response":{"status":"failed","error":%s}}`+"\n\n", failure)
					return
				}
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprintf(w, `{"error":%s}`, failure)
			}))
			defer srv.Close()
			h := socketWorker(t, srv)
			h.basePrompts["gpt-5"] = "base"
			w := httptest.NewRecorder()
			h.handleResponses(w, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(input)))
			attempts, status, want := int32(1), http.StatusBadRequest, tc.message
			if tc.retry {
				attempts, status, want = 2, http.StatusOK, "answer"
			}
			if posts.Load() != attempts || w.Code != status || !strings.Contains(w.Body.String(), want) {
				t.Fatalf("%d attempts, HTTP %d: %s", posts.Load(), w.Code, w.Body.String())
			}
		})
	}
}

func TestCodexRejectedHistoryVariants(t *testing.T) {
	for _, msg := range []string{
		"invalid encrypted summary",
		"invalid_encrypted_reasoning",
		"Encrypted reasoning item rs_1 was created for a different provider.",
		"encrypted_reasoning_created_for_a_different_organization",
		"INVALID ENCRYPTED CONTENT",
		"Could not decrypt the provided encrypted_content.",
		"Could not decode the compaction blob.",
	} {
		if !provider.RejectedHistory(provider.StreamError{Message: msg}) {
			t.Errorf("missed history rejection %q", msg)
		}
	}
}

func TestRejectedCheckpointPreservesOwnedContext(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		owned, reasoning, sse bool
		attempts              int32
	}{
		{"owned", true, false, false, 1},
		{"owned prelude", true, false, true, 1},
		{"owned plus reasoning", true, true, false, 2},
		{"owned plus reasoning prelude", true, true, true, 2},
		{"foreign", false, false, false, 2},
		{"foreign plus reasoning", false, true, true, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" {
					w.WriteHeader(426)
					return
				}
				n := attempts.Add(1)
				body, _ := io.ReadAll(r.Body)
				if r.Header.Get("X-Apiary-Checkpoint") != "" || !strings.Contains(string(body), "question") || strings.Contains(string(body), "old-rs") != (n == 1 && tc.reasoning) || strings.Contains(string(body), "sealed-history") != (tc.owned || n < tc.attempts) {
					t.Errorf("bad attempt %d: %s", n, body)
				}
				if tc.sse {
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprint(w, `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"invalid_encrypted_content"}}}`+"\n\n")
				} else {
					w.WriteHeader(400)
					fmt.Fprint(w, `{"error":{"code":"invalid_encrypted_content"}}`)
				}
			}))
			defer server.Close()
			h := socketWorker(t, server)
			h.basePrompts["gpt-5"] = "base"
			reasoning := ""
			if tc.reasoning {
				reasoning = `{"type":"reasoning","encrypted_content":"old-rs","summary":[]},`
			}
			input := `{"model":"gpt-5","input":[{"type":"compaction","encrypted_content":"sealed-history"},` + reasoning + `{"role":"user","content":"question"}]}`
			r := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(input))
			if tc.owned {
				r.Header.Set("X-Apiary-Checkpoint", "1")
			}
			w := httptest.NewRecorder()
			h.handleResponses(w, r)
			if attempts.Load() != tc.attempts || w.Code != 400 || !strings.Contains(w.Body.String(), "invalid_encrypted_content") {
				t.Fatalf("%d attempts, %d: %s", attempts.Load(), w.Code, w.Body.String())
			}
		})
	}
}

func TestCodexHistoryRejectionReplayBoundary(t *testing.T) {
	const input = `{"model":"gpt-5","input":[{"type":"reasoning","encrypted_content":"stale"},{"role":"user","content":"question"}]}`
	const failure = `"error":{"code":"invalid_encrypted_content"}`
	for _, tc := range []struct {
		name    string
		status  int
		payload string
		retry   bool
	}{
		{"whole billable", 200, `{"status":"failed","usage":{"input_tokens":99},` + failure + `}`, false},
		{"whole output", 200, `{"status":"failed","output_text":"partial",` + failure + `}`, false},
		{"whole numbered policy", 200, `{"type":"error","status":400,"usage":{"input_tokens":99},"error":{"code":"cyber_policy"}}`, false},
		{"whole nested policy", 200, `{"type":"response.failed","response":{"usage":{"input_tokens":99},"error":{"code":"cyber_policy"}}}`, false},
		{"whole numeric veto", 200, `{"type":"error","status":429,"noRetry":true,"error":{"code":"rate_limit_exceeded"}}`, false},
		{"whole policy", 200, `{"status":"failed","usage":{"input_tokens":99},"error":{"code":"cyber_policy"}}`, false},
		{"detail", 400, `{"detail":"The encrypted content for item rs_123 could not be verified."}`, true},
		{"veto", 400, `{"noRetry":true,` + failure + `}`, false},
		{"header", 400, `{` + failure + `}`, false},
		{"unprocessable", 422, `{` + failure + `}`, true},
		{"started", 400, `{` + failure + `,"output_text":"partial"}`, false},
		{"usage", 503, `{` + failure + `,"usage":{"input_tokens":99,"output_tokens":8}}`, false},
		{"input only", 200, `{"type":"response.failed","response":{"status":"failed","usage":{"input_tokens":99},` + failure + `}}`, false},
		{"no usage", 200, `{"type":"response.failed","response":{"status":"failed","usage":{"input_tokens":0,"output_tokens":0},` + failure + `}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var n atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" {
					w.WriteHeader(426)
					return
				}
				if n.Add(1) > 1 {
					fmt.Fprint(w, `data: {"type":"response.completed","response":{"id":"ok","output":[{"type":"message","content":"answer"}]}}`+"\n\n")
					return
				}
				if tc.name == "header" {
					w.Header().Set("X-Should-Retry", "false")
				}
				if strings.HasPrefix(tc.name, "whole ") {
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprint(w, tc.payload)
					return
				}
				if tc.status == 200 {
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprint(w, "data: "+tc.payload+"\n\n")
				} else {
					w.WriteHeader(tc.status)
					fmt.Fprint(w, tc.payload)
				}
			}))
			defer server.Close()
			h := socketWorker(t, server)
			h.basePrompts["gpt-5"] = "base"
			w := httptest.NewRecorder()
			h.handleResponses(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(input)))
			if tc.retry {
				if n.Load() != 2 || w.Code != 200 {
					t.Fatal(n.Load(), w.Code, w.Body.String())
				}
			} else {
				if n.Load() != 1 || w.Code < 400 || w.Header().Get("X-Apiary-No-Retry") != "1" {
					t.Fatal(n.Load(), w.Code, w.Header())
				}
				if strings.Contains(tc.name, "policy") && (w.Code != 400 || !strings.Contains(w.Body.String(), "cyber_policy")) {
					t.Fatal(w.Code, w.Body)
				}
				if tc.name == "whole numeric veto" && (w.Code != 429 || w.Header().Get("X-Should-Retry") != "false") {
					t.Fatal(w.Code, w.Header())
				}
				if strings.Contains(tc.payload, "99") && !strings.Contains(w.Header().Get("X-Apiary-Usage"), "in=99") {
					t.Fatal(w.Header())
				}
			}
		})
	}
}

func TestCodexInvalidJSONSchemaFormatRetriesOnceAsJSONObject(t *testing.T) {
	var attempts atomic.Int32
	var secondBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			w.WriteHeader(426)
			return
		}
		reqBody, _ := io.ReadAll(r.Body)
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"error":{"type":"invalid_request_error","code":"invalid_json_schema","message":"Invalid schema for response_format 'geo_answer_analysis_batch': In context=('properties', 'analyses', 'items', 'properties', 'analysis', 'properties', 'entities', 'items'), 'required' is required to be supplied and to be an array including every key in properties. Missing 'recommendationScore'."}}`)
			return
		}
		secondBody = reqBody
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"type":"response.completed","response":{"id":"resp_ok","output":[{"type":"message","content":[{"type":"output_text","text":"{\"analyses\":[]}"}]}]}}`+"\n\n")
	}))
	defer server.Close()

	h := socketWorker(t, server)
	h.basePrompts["gpt-6-luna"] = "base"
	input := `{"model":"gpt-6-luna","stream":true,"input":"analyze","text":{"format":{"type":"json_schema","name":"geo_answer_analysis_batch","strict":false,"schema":{"type":"object","properties":{"analyses":{"type":"array"}}}}}}`
	w := httptest.NewRecorder()
	h.handleResponses(w, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(input)))
	if attempts.Load() != 2 || w.Code != http.StatusOK {
		t.Fatalf("attempts=%d status=%d body=%s", attempts.Load(), w.Code, w.Body.String())
	}
	var retried map[string]any
	if err := json.Unmarshal(secondBody, &retried); err != nil {
		t.Fatalf("decode retried body: %v", err)
	}
	textMap, _ := retried["text"].(map[string]any)
	formatMap, _ := textMap["format"].(map[string]any)
	if formatMap["type"] != "json_object" {
		t.Fatalf("expected retry text.format.type=json_object, got %#v", formatMap)
	}
	inputItems, _ := retried["input"].([]any)
	if len(inputItems) == 0 {
		t.Fatalf("expected non-empty input in retried body, got %s", string(secondBody))
	}
	lastMsg, _ := inputItems[len(inputItems)-1].(map[string]any)
	parts, _ := lastMsg["content"].([]any)
	part0, _ := parts[0].(map[string]any)
	instructionText, _ := part0["text"].(string)
	if lastMsg["role"] != "developer" || !strings.Contains(instructionText, `"analyses"`) || !strings.Contains(instructionText, "Respond with a single JSON value") {
		t.Fatalf("expected developer schema instruction in retried input, got %#v", lastMsg)
	}
}

func TestCodexSealedAgentMessageRetryAlignsMagpie7830(t *testing.T) {
	// 1. Sealed agent_message with "Message Type: MESSAGE\n" is replaced with a plain
	// note on invalid_encrypted_content retry (even with protected checkpoint), while
	// keeping compaction and NEW_TASK agent_message items intact.
	var attempts atomic.Int32
	var secondBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			w.WriteHeader(426)
			return
		}
		reqBody, _ := io.ReadAll(r.Body)
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"error":{"type":"invalid_request_error","code":"invalid_encrypted_content","message":"The encrypted content for item amsg_00109c3e could not be verified."}}`)
			return
		}
		secondBody = reqBody
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"type":"response.completed","response":{"id":"resp_ok","output":[{"type":"message","content":[{"type":"output_text","text":"done"}]}]}}`+"\n\n")
	}))
	defer server.Close()

	h := socketWorker(t, server)
	h.basePrompts["gpt-6-luna"] = "base"
	input := `{
		"model":"gpt-6-luna",
		"stream":true,
		"input":[
			{"type":"compaction","encrypted_content":"owned-checkpoint"},
			{"type":"reasoning","encrypted_content":"stale-rs","summary":[]},
			{"type":"agent_message","author":"/root/sub1","content":[
				{"type":"input_text","text":"Message Type: MESSAGE\nSender: /root/sub1\n"},
				{"type":"encrypted_content","encrypted_content":"gAAA_sealed_msg"}
			]},
			{"type":"agent_message","author":"/root","content":[
				{"type":"input_text","text":"Message Type: NEW_TASK\nSender: /root\n"},
				{"type":"encrypted_content","encrypted_content":"gAAA_sealed_task"}
			]},
			{"role":"user","content":"continue"}
		]
	}`
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(input))
	req.Header.Set("X-Apiary-Checkpoint", "1")
	w := httptest.NewRecorder()
	h.handleResponses(w, req)

	if attempts.Load() != 2 || w.Code != http.StatusOK {
		t.Fatalf("attempts=%d status=%d body=%s", attempts.Load(), w.Code, w.Body.String())
	}
	got := string(secondBody)
	if strings.Contains(got, "stale-rs") {
		t.Fatalf("expected reasoning item to be stripped on retry, got %s", got)
	}
	if strings.Contains(got, "gAAA_sealed_msg") {
		t.Fatalf("expected sealed agent_message MESSAGE encrypted_content to be replaced, got %s", got)
	}
	if !strings.Contains(got, "This message from /root/sub1 was sealed") {
		t.Fatalf("expected explanatory plain-text note for /root/sub1, got %s", got)
	}
	if !strings.Contains(got, "gAAA_sealed_task") {
		t.Fatalf("expected NEW_TASK agent_message encrypted_content to remain untouched, got %s", got)
	}
	if !strings.Contains(got, "owned-checkpoint") {
		t.Fatalf("expected protected compaction checkpoint to remain intact, got %s", got)
	}

	// 2. A request containing ONLY a sealed NEW_TASK (no reasoning, no MESSAGE) with
	// protected checkpoint must not be modified or retried.
	taskOnly := []byte(`{"model":"gpt-6-luna","input":[{"type":"agent_message","author":"/root","content":[{"type":"input_text","text":"Message Type: NEW_TASK\n"},{"type":"encrypted_content","encrypted_content":"gAAA_only_task"}]}]}`)
	if out, changed := withoutRejectedCodexContent(taskOnly, true); changed || out != nil {
		t.Fatalf("expected NEW_TASK-only body to remain untouched, got changed=%v out=%s", changed, string(out))
	}
}

func TestCodexEncryptedFunctionOutputRetry(t *testing.T) {
	var attempts atomic.Int32
	var secondBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			w.WriteHeader(426)
			return
		}
		reqBody, _ := io.ReadAll(r.Body)
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"error":{"type":"invalid_request_error","code":"invalid_encrypted_content","message":"Encrypted function output content could not be decrypted or decoded."}}`)
			return
		}
		secondBody = reqBody
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"type":"response.completed","response":{"id":"resp_ok","output":[{"type":"message","content":[{"type":"output_text","text":"done"}]}]}}`+"\n\n")
	}))
	defer server.Close()

	h := socketWorker(t, server)
	h.basePrompts["gpt-6-luna"] = "base"
	input := `{
		"model":"gpt-6-luna",
		"stream":true,
		"input":[
			{"type":"compaction","encrypted_content":"owned-checkpoint"},
			{"type":"function_call","call_id":"call_1","name":"shell","arguments":"{}"},
			{"type":"function_call_output","call_id":"call_1","output":[
				{"type":"input_text","text":"stdout ok"},
				{"type":"encrypted_content","encrypted_content":"gAAA_fn_out"}
			]},
			{"type":"function_call","call_id":"call_2","name":"secret_tool","arguments":"{}"},
			{"type":"function_call_output","call_id":"call_2","output":[
				{"type":"encrypted_content","encrypted_content":"gAAA_only_enc"}
			]}
		]
	}`
	req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(input))
	req.Header.Set("X-Apiary-Checkpoint", "1")
	w := httptest.NewRecorder()
	h.handleResponses(w, req)

	if attempts.Load() != 2 || w.Code != http.StatusOK {
		t.Fatalf("attempts=%d status=%d body=%s", attempts.Load(), w.Code, w.Body.String())
	}
	got := string(secondBody)
	if strings.Contains(got, "gAAA_fn_out") || strings.Contains(got, "gAAA_only_enc") {
		t.Fatalf("expected encrypted function_call_output parts stripped, got %s", got)
	}
	if !strings.Contains(got, "stdout ok") {
		t.Fatalf("expected readable function output preserved, got %s", got)
	}
	if !strings.Contains(got, "owned-checkpoint") {
		t.Fatalf("expected protected compaction checkpoint preserved, got %s", got)
	}
}

func TestCodexUnreadableAmsgFallback(t *testing.T) {
	// 1. Sealed FINAL_ANSWER agent_message is stripped on retry.
	finalAns := []byte(`{"model":"gpt-6-luna","input":[{"type":"agent_message","author":"/root/sub1","content":[{"type":"input_text","text":"Message Type: FINAL_ANSWER\n"},{"type":"encrypted_content","encrypted_content":"gAAA_final"}]}]}`)
	out, changed := withoutRejectedCodexContentForError(finalAns, "The encrypted content for item amsg_0ccc3272 could not be verified.", true)
	if !changed || strings.Contains(string(out), "gAAA_final") || !strings.Contains(string(out), "This message from /root/sub1 was sealed") {
		t.Fatalf("expected FINAL_ANSWER sealed agent_message replaced, changed=%v out=%s", changed, string(out))
	}

	// 2. Unlabeled non-NEW_TASK agent_message with top-level encrypted_content is stripped when error names amsg_*.
	unlabeled := []byte(`{"model":"gpt-6-luna","input":[{"type":"agent_message","author":"/root/sub2","encrypted_content":"gAAA_top","content":[{"type":"input_text","text":"hello"}]}]}`)
	out, changed = withoutRejectedCodexContentForError(unlabeled, "The encrypted content for item amsg_0ff1ead7 could not be verified.", true)
	if !changed || strings.Contains(string(out), "gAAA_top") {
		t.Fatalf("expected unlabeled amsg_* encrypted_content stripped, changed=%v out=%s", changed, string(out))
	}

	// 3. Exact item id match strips the refused item (Magpie withoutItem parity).
	exact := []byte(`{"model":"gpt-6-luna","input":[{"type":"agent_message","id":"amsg_exact_1","author":"/root","content":[{"type":"input_text","text":"Message Type: NEW_TASK\n"},{"type":"encrypted_content","encrypted_content":"gAAA_exact"}]},{"role":"user","content":"hi"}]}`)
	out, changed = withoutRejectedCodexContentForError(exact, "The encrypted content for item amsg_exact_1 could not be verified.", true)
	if !changed || strings.Contains(string(out), "amsg_exact_1") || !strings.Contains(string(out), `"hi"`) {
		t.Fatalf("expected exact amsg_exact_1 item removed, changed=%v out=%s", changed, string(out))
	}

	// 4. Named amsg_* with concurrent reasoning strips BOTH in a single retry (Magpie withoutUnreadable order).
	both := []byte(`{"model":"gpt-6-luna","input":[{"type":"reasoning","encrypted_content":"gAAA_rs"},{"type":"agent_message","author":"/root/sub3","encrypted_content":"gAAA_amsg","content":[{"type":"input_text","text":"hello"}]}]}`)
	out, changed = withoutRejectedCodexContentForError(both, "The encrypted content for item amsg_1234abcd could not be verified.", true)
	if !changed || strings.Contains(string(out), "gAAA_rs") || strings.Contains(string(out), "gAAA_amsg") {
		t.Fatalf("expected both reasoning and amsg_* stripped in one retry, changed=%v out=%s", changed, string(out))
	}

	// 5. Stripped-ID NEW_TASK agent_message explicitly refused as amsg_* replaces encrypted part while keeping header.
	newTaskNoID := []byte(`{"model":"gpt-6-luna","input":[{"type":"agent_message","author":"/root","content":[{"type":"input_text","text":"Message Type: NEW_TASK\n"},{"type":"encrypted_content","encrypted_content":"gAAA_task_sealed"}]}]}`)
	out, changed = withoutRejectedCodexContentForError(newTaskNoID, "The encrypted content for item amsg_99887766 could not be verified.", true)
	if !changed || strings.Contains(string(out), "gAAA_task_sealed") || !strings.Contains(string(out), "Message Type: NEW_TASK") {
		t.Fatalf("expected explicitly refused NEW_TASK seal replaced while keeping header, changed=%v out=%s", changed, string(out))
	}
}

func TestCodexItemSealAndObjectFunctionOutputStripped(t *testing.T) {
	body := []byte(`{
		"model":"gpt-6-luna",
		"input":[
			{"type":"compaction","encrypted_content":"owned-checkpoint"},
			{"type":"web_search_call","action":{"type":"search"},"encrypted_content":"gAAA_ws_seal"},
			{"type":"function_call","call_id":"call_obj","name":"inspect","arguments":"{}"},
			{"type":"function_call_output","call_id":"call_obj","output":{"type":"encrypted_content","encrypted_content":"gAAA_obj_out"}}
		]
	}`)
	out, changed := withoutRejectedCodexContent(body, true)
	if !changed {
		t.Fatalf("expected web_search_call seal and object function_call_output stripped")
	}
	got := string(out)
	if strings.Contains(got, "gAAA_ws_seal") || strings.Contains(got, "gAAA_obj_out") {
		t.Fatalf("expected foreign seals stripped, got %s", got)
	}
	if !strings.Contains(got, "owned-checkpoint") {
		t.Fatalf("expected protected compaction checkpoint preserved, got %s", got)
	}
}

func TestCodexRefusedSealsProactiveCache(t *testing.T) {
	var attempts atomic.Int32
	var turn2Body []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			w.WriteHeader(426)
			return
		}
		reqBody, _ := io.ReadAll(r.Body)
		n := attempts.Add(1)
		if strings.Contains(string(reqBody), "gAAA_foreign_1") {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"error":{"type":"invalid_request_error","code":"invalid_encrypted_content","message":"The encrypted content for item rs_foreign could not be verified."}}`)
			return
		}
		if n >= 3 {
			turn2Body = reqBody
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, `data: {"type":"response.completed","response":{"id":"resp_ok","output":[{"type":"message","content":[{"type":"output_text","text":"ok"}]}]}}`+"\n\n")
	}))
	defer server.Close()

	h := socketWorker(t, server)
	h.basePrompts["gpt-6-luna"] = "base"

	// Turn 1: foreign seal causes 1 internal 400 retry, recovers, and records hash in refusedSeals.
	turn1 := `{"model":"gpt-6-luna","stream":true,"prompt_cache_key":"conv-1","input":[{"type":"reasoning","encrypted_content":"gAAA_foreign_1"},{"role":"user","content":"turn 1"}]}`
	req1 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(turn1))
	req1.Header.Set("X-Apiary-Gateway-Key-Id", "gk-test")
	w1 := httptest.NewRecorder()
	h.handleResponses(w1, req1)
	if w1.Code != http.StatusOK || attempts.Load() != 2 {
		t.Fatalf("turn 1: status=%d attempts=%d body=%s", w1.Code, attempts.Load(), w1.Body.String())
	}

	// Turn 2: same conversation resends gAAA_foreign_1 plus a new seal gAAA_local_2.
	// refusedSeals proactively strips gAAA_foreign_1 before sending, keeping gAAA_local_2 intact -> 0 retries!
	turn2 := `{"model":"gpt-6-luna","stream":true,"prompt_cache_key":"conv-1","input":[{"type":"reasoning","encrypted_content":"gAAA_foreign_1"},{"type":"reasoning","encrypted_content":"gAAA_local_2"},{"role":"user","content":"turn 2"}]}`
	req2 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(turn2))
	req2.Header.Set("X-Apiary-Gateway-Key-Id", "gk-test")
	w2 := httptest.NewRecorder()
	h.handleResponses(w2, req2)
	if w2.Code != http.StatusOK || attempts.Load() != 3 {
		t.Fatalf("turn 2 expected 1 upstream attempt (total 3), got status=%d attempts=%d body=%s", w2.Code, attempts.Load(), w2.Body.String())
	}
	if strings.Contains(string(turn2Body), "gAAA_foreign_1") {
		t.Fatalf("expected foreign seal proactively stripped on turn 2, got %s", string(turn2Body))
	}
	if !strings.Contains(string(turn2Body), "gAAA_local_2") {
		t.Fatalf("expected new local seal preserved on turn 2, got %s", string(turn2Body))
	}

	// Thread-level fallback (no prompt_cache_key): different turn_id on same thread_id must still hit cache.
	if got := sealScopeKey("acc-1", "gk-test", "", ""); got != "" {
		t.Fatalf("expected empty scope when both cacheKey and threadID are empty, got %q", got)
	}
	t1Thread := `{"model":"gpt-6-luna","stream":true,"input":[{"type":"reasoning","encrypted_content":"gAAA_foreign_1"},{"role":"user","content":"thread turn 1"}]}`
	reqT1 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(t1Thread))
	reqT1.Header.Set("X-Apiary-Gateway-Key-Id", "gk-test")
	reqT1.Header.Set("X-Codex-Turn-Metadata", `{"thread_id":"thr-1","turn_id":"turn-a"}`)
	wT1 := httptest.NewRecorder()
	h.handleResponses(wT1, reqT1)
	if wT1.Code != http.StatusOK || attempts.Load() != 5 {
		t.Fatalf("thread turn 1 expected 2 upstream attempts (total 5), got status=%d attempts=%d body=%s", wT1.Code, attempts.Load(), wT1.Body.String())
	}
	t2Thread := `{"model":"gpt-6-luna","stream":true,"input":[{"type":"reasoning","encrypted_content":"gAAA_foreign_1"},{"role":"user","content":"thread turn 2"}]}`
	reqT2 := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(t2Thread))
	reqT2.Header.Set("X-Apiary-Gateway-Key-Id", "gk-test")
	reqT2.Header.Set("X-Codex-Turn-Metadata", `{"thread_id":"thr-1","turn_id":"turn-b"}`)
	wT2 := httptest.NewRecorder()
	h.handleResponses(wT2, reqT2)
	if wT2.Code != http.StatusOK || attempts.Load() != 6 {
		t.Fatalf("thread turn 2 expected 1 upstream attempt via thread_id cache hit (total 6), got status=%d attempts=%d body=%s", wT2.Code, attempts.Load(), wT2.Body.String())
	}
}
