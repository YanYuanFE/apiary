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
	"time"
)

func TestCodexAccountToolChoice(t *testing.T) {
	h := WorkerHandler{modelsFetched: time.Now()}
	for _, stream := range []bool{true, false} {
		for _, choice := range []string{`"required"`, `"none"`, `{"name":"run","type":"function"}`, `""`, `null`, ""} {
			want, field := choice, ""
			if choice != "" {
				field = `,"tool_choice":` + choice
			}
			if choice == "" || choice == `""` || choice == "null" {
				want = `"auto"`
			}
			raw := fmt.Sprintf(`{"model":"gpt-6.3-astra","input":"run","stream":%t,"tools":[{"type":"function","name":"run"}],"reasoning":{"effort":"persistent"}%s}`, stream, field)
			b, _, _, err := h.prepareResponsesBody(t.Context(), []byte(raw))
			var got struct {
				Choice    json.RawMessage `json:"tool_choice"`
				Reasoning struct{ Effort string }
			}
			if err != nil || json.Unmarshal(b, &got) != nil || string(got.Choice) != want || got.Reasoning.Effort != "disabled" || !strings.Contains(string(b), "reasoning.encrypted_content") {
				t.Errorf("stream=%t choice=%s: %v %s", stream, choice, err, b)
			}
		}
	}
	b, _, _, err := h.prepareResponsesBody(t.Context(), []byte(`{"model":"gpt-5","input":"title","tools":[],"tool_choice":"none"}`))
	if err != nil || !strings.Contains(string(b), `"tool_choice":"none"`) {
		t.Errorf("empty tools: %v %s", err, b)
	}
}

func TestCodexFilteredToolChoice(t *testing.T) {
	h := WorkerHandler{modelsFetched: time.Now()}
	for _, tc := range []struct{ input, choice, want string }{
		{`"title"`, "none", "none"},
		{`"run"`, "required", "auto"},
		{`[{"type":"additional_tools","tools":[{"type":"function","name":"run"}]},{"role":"user","content":"run"}]`, "required", "required"},
	} {
		b, _, _, err := h.prepareResponsesBody(t.Context(), []byte(fmt.Sprintf(`{"model":"gpt-5","input":%s,"tools":[{"type":"file_search"}],"tool_choice":%q}`, tc.input, tc.choice)))
		if err != nil || strings.Contains(string(b), "file_search") || !strings.Contains(string(b), `"tool_choice":"`+tc.want+`"`) {
			t.Error(string(b), err)
		}
	}
}

func TestCodexRetryKeepsTaskAndCompaction(t *testing.T) {
	const input = `{"model":"gpt-6-luna","input":[
		{"type":"compaction","encrypted_content":"gAAAAAcheckpoint"},
		{"type":"reasoning","summary":[{"type":"summary_text","text":"obsolete"}],"encrypted_content":"gAAAAAforeign"},
		{"type":"agent_message","content":[{"type":"input_text","text":"Message Type: NEW_TASK"},{"type":"encrypted_content","encrypted_content":"gAAAAAtask"}]}
	]}`
	for _, path := range []string{"/v1/responses", "/v1/responses/compact"} {
		t.Run(path, func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					w.WriteHeader(http.StatusUpgradeRequired)
					return
				}
				attempt := attempts.Add(1)
				raw, _ := io.ReadAll(r.Body)
				var q struct {
					Input []struct {
						Type    string
						Seal    string `json:"encrypted_content"`
						Content []struct {
							Type, Text string
							Seal       string `json:"encrypted_content"`
						}
					}
				}
				if json.Unmarshal(raw, &q) != nil || len(q.Input) < 2 || q.Input[0].Seal != "gAAAAAcheckpoint" {
					t.Errorf("lost compaction on attempt %d: %s", attempt, raw)
					w.WriteHeader(400)
					return
				}
				items := q.Input
				if strings.HasSuffix(path, "/compact") {
					if items[len(items)-1].Type != "compaction_trigger" {
						t.Errorf("missing trigger %s", raw)
					}
					items = items[:len(items)-1]
				}
				task := items[len(items)-1]
				if task.Type != "agent_message" || len(task.Content) != 2 || task.Content[0].Text != "Message Type: NEW_TASK" || task.Content[1].Type != "encrypted_content" || task.Content[1].Seal != "gAAAAAtask" {
					t.Errorf("task changed on attempt %d: %s", attempt, raw)
				}
				if attempt == 1 {
					if len(items) != 3 || items[1].Seal != "gAAAAAforeign" {
						t.Errorf("lost reasoning before rejection %s", raw)
					}
					w.WriteHeader(400)
					fmt.Fprint(w, `{"error":{"code":"invalid_encrypted_content"}}`)
					return
				}
				if len(items) != 2 {
					t.Errorf("retained rejected reasoning %s", raw)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, `data: {"type":"response.completed","response":{"id":"r2","output":[{"type":"compaction","encrypted_content":"new_checkpoint"}]}}`+"\n\n")
			}))
			defer server.Close()
			h := socketWorker(t, server)
			h.basePrompts["gpt-6-luna"] = "base"
			mux := http.NewServeMux()
			h.Register(mux)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, strings.NewReader(input)))
			if w.Code != http.StatusOK || attempts.Load() != 2 || !strings.Contains(w.Body.String(), "new_checkpoint") {
				t.Fatal(attempts.Load(), w.Code, w.Body.String())
			}
		})
	}
}

func TestCodexRejectedHistoryBeforeOutput(t *testing.T) {
	const (
		input   = `{"model":"gpt-5","input":[{"type":"compaction","encrypted_content":"checkpoint"},{"type":"reasoning","encrypted_content":"foreign"},{"role":"user","content":"question"}]`
		created = `data: {"type":"response.created","response":{"id":"rejected"}}` + "\n\n" +
			`event: response.in_progress` + "\n" + `data: {"response":{"output":[]}}` + "\n\n"
		placeholder = `data: {"type":"response.output_item.added","item":{"type":"message","role":"assistant","content":[]}}

data: {"type":"response.content_part.added","part":{"type":"output_text","text":""}}

`
		failed    = `data: {"type":"response.failed","response":{"status":"failed","error":{"code":"invalid_encrypted_content"}}}` + "\n\n"
		completed = `data: {"type":"response.completed","response":{"id":"accepted","output":[{"type":"compaction","encrypted_content":"new"}]}}` + "\n\n"
	)
	for _, tc := range []struct {
		name, first     string
		status, tries   int
		stream, compact bool
	}{
		{"unary", created + failed, 200, 2, false, false},
		{"compact", created + failed, 200, 2, false, true},
		{"stream", created + failed, 200, 2, true, false},
		{"blank", created + placeholder + `data: {"type":"response.output_text.delta","delta":" \n"}` + "\n\n" + failed, 200, 2, true, false},
		{"blank charged", created + `data: {"type":"response.output_text.delta","delta":" ","usage":{"input_tokens":1}}` + "\n\n" + failed, 400, 1, false, false},
		{"text started", created + "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n" + failed, 200, 1, true, false},
		{"tool started", created + "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\"}}\n\n" + failed, 200, 1, true, false},
		{"blank terminal output", created + strings.Replace(failed, `"status"`, `"output":[{"type":"message","content":[{"type":"output_text","text":" "}]}],"status"`, 1), 200, 2, false, false},
		{"terminal output", created + strings.Replace(failed, `"status"`, `"output":[{"type":"message"}],"status"`, 1), 400, 1, false, false},
		{"policy", created + strings.Replace(failed, `"code"`, `"type":"content_policy_violation","code"`, 1), 400, 1, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var posts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					w.WriteHeader(426)
					return
				}
				n := posts.Add(1)
				body, _ := io.ReadAll(r.Body)
				if !strings.Contains(string(body), "checkpoint") || strings.Contains(string(body), "foreign") != (n == 1) ||
					strings.Contains(string(body), "compaction_trigger") != tc.compact {
					t.Errorf("attempt %d: %s", n, body)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				if n == 1 {
					io.WriteString(w, tc.first)
					return
				}
				io.WriteString(w, completed)
			}))
			defer srv.Close()
			h := socketWorker(t, srv)
			h.basePrompts["gpt-5"] = "base"
			rec := httptest.NewRecorder()
			req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(fmt.Sprintf(`%s,"stream":%v}`, input, tc.stream)))
			if tc.compact {
				h.handleResponsesCompact(rec, req)
			} else {
				h.handleResponses(rec, req)
			}
			got := rec.Body.String()
			if n := int(posts.Load()); n != tc.tries || rec.Code != tc.status || strings.Contains(got, "accepted") != (n == 2) {
				t.Fatalf("%d attempts, HTTP %d: %s", n, rec.Code, got)
			}
			if tc.stream && (strings.Contains(got, "rejected") != (tc.tries == 1) || strings.Count(got, "response.failed") != 2-tc.tries) {
				t.Fatalf("wrong stream after prelude: %s", got)
			}
		})
	}
}

func TestRejectedHistoryPreludeStopsAndRestores(t *testing.T) {
	for name, wire := range map[string]string{
		"first output": "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
		"byte limit":   ":" + strings.Repeat("x", 1<<20+8) + "\n\n",
	} {
		t.Run(name, func(t *testing.T) {
			// An open stream that sends no more bytes cannot hold up delivery.
			r, w := io.Pipe()
			defer r.Close()
			defer w.Close()
			resp := &http.Response{Body: struct {
				io.Reader
				io.Closer
			}{io.MultiReader(strings.NewReader(wire), r), r}}
			done := make(chan bool, 1)
			go func() { done <- rejectedHistoryPrelude(t.Context(), resp) }()
			select {
			case retry := <-done:
				if retry {
					t.Fatal("unexpected retry")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("prelude waited for the rest of the stream")
			}
			w.Close()
			out, err := io.ReadAll(resp.Body)
			if err != nil || string(out) != wire {
				t.Fatalf("replayed %d of %d bytes, err=%v", len(out), len(wire), err)
			}
		})
	}
}

func TestPartialToolFilterDropsOrphanedHostedToolChoice(t *testing.T) {
	h := &WorkerHandler{basePrompts: map[string]string{"gpt-5": "base"}, modelsFetched: time.Now()}
	raw := `{"model":"gpt-5","input":"hi","tools":[{"type":"function","name":"calc","parameters":{"type":"object"}},{"type":"file_search"}],"tool_choice":{"type":"file_search"}}`
	b, _, _, err := h.prepareResponsesBody(t.Context(), []byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "file_search") || !strings.Contains(string(b), `"tool_choice":"auto"`) {
		t.Fatalf("expected orphaned hosted tool_choice replaced with auto: %s", b)
	}

	// Case-insensitive effort normalization in applyCodexDefaults.
	rawEff := `{"model":"gpt-5","input":"hi","reasoning":{"effort":"Persistent"}}`
	b2, _, _, err := h.prepareResponsesBody(t.Context(), []byte(rawEff))
	if err != nil || !strings.Contains(string(b2), `"effort":"disabled"`) {
		t.Fatalf("expected Persistent -> disabled, got %s (%v)", b2, err)
	}
	rawNone := `{"model":"gpt-5","input":"hi","reasoning":{"effort":"NONE"}}`
	b3, _, _, err := h.prepareResponsesBody(t.Context(), []byte(rawNone))
	if err != nil || !strings.Contains(string(b3), `"effort":"none"`) || strings.Contains(string(b3), `"include"`) {
		t.Fatalf("expected NONE -> none without include, got %s (%v)", b3, err)
	}
}

func TestCodexAgentMessageRefusalRetriedAsUser(t *testing.T) {
	var posts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(426)
			return
		}
		n := posts.Add(1)
		body, _ := io.ReadAll(r.Body)
		if n == 1 {
			if !strings.Contains(string(body), `"type":"agent_message"`) {
				t.Errorf("attempt 1 missing agent_message: %s", body)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"error":{"type":"invalid_request_error","message":"Unsupported input item: agent_message"}}`)
			return
		}
		if strings.Contains(string(body), `"type":"agent_message"`) || !strings.Contains(string(body), "From lead to worker") || !strings.Contains(string(body), "check logs") {
			t.Errorf("attempt 2 did not rewrite agent_message as user turn: %s", body)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"type":"response.completed","response":{"id":"resp_ok","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]}}`+"\n\n")
	}))
	defer srv.Close()

	h := socketWorker(t, srv)
	h.basePrompts["gpt-5"] = "base"
	reqBody := `{"model":"gpt-5","stream":false,"input":[{"type":"agent_message","author":"lead","recipient":"worker","content":[{"type":"input_text","text":"check logs"}]}]}`
	rec := httptest.NewRecorder()
	h.handleResponses(rec, httptest.NewRequest("POST", "/v1/responses", strings.NewReader(reqBody)))
	if rec.Code != 200 || posts.Load() != 2 || !strings.Contains(rec.Body.String(), `"resp_ok"`) {
		t.Fatalf("expected retry success: code=%d posts=%d body=%s", rec.Code, posts.Load(), rec.Body.String())
	}

	// Sealed agent_message must NEVER be rewritten.
	sealed := []byte(`{"input":[{"type":"agent_message","encrypted_content":"opaque","content":[{"type":"input_text","text":"x"}]}]}`)
	if _, changed := withoutCodexAgentMessages(sealed); changed {
		t.Fatal("sealed agent_message must not be rewritten")
	}
}
