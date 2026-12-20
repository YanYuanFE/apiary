package codexbridge

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAggregateResponsesEvents(t *testing.T) {
	for _, tc := range []struct {
		name, wire string
		status     int
		want       string
	}{
		{"items", `data: {"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","call_id":"abc","name":"weather","arguments":"{}"}}

data: {"type":"response.completed","response":{"id":"r1","status":"completed","output":[]}}`, 200, "weather"},
		{"text", `data: {"type":"response.output_text.delta","delta":"partial"}

data: {"type":"response.incomplete","response":{"id":"r1","status":"incomplete"}}`, 200, "partial"},
		{"incomplete without status", `event: response.incomplete
data: {"response":{"id":"partial","output":[]}}`, 200, `"status":"incomplete"`},
		{"cancelled", `data: {"type":"response.cancelled","response":{"id":"r","status":"cancelled"}}`, 502, "upstream_cancelled"},
		{"bad request", `data: {"type":"response.failed","response":{"error":{"type":"invalid_request_error","code":"context_length_exceeded","param":"input","message":"too long"}}}`, 400, `"param":"input"`},
		{"quota", `data: {"type":"response.failed","response":{"error":{"code":"usage_limit_reached","message":"spent"}}}`, 429, "usage_limit_reached"},
		{"flat", `data: {"type":"error","code":"invalid_value","message":"invalid input","status":400}`, 400, "invalid_value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			var saved string
			new(WorkerHandler).aggregateSSEToJSON(w, &http.Response{Body: io.NopCloser(strings.NewReader(tc.wire + "\n\n"))}, func(data []byte) { saved = string(data) })
			if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.want) {
				t.Fatalf("%d %s", w.Code, w.Body.String())
			}
			if tc.name == "items" && !strings.Contains(saved, "weather") || tc.name != "items" && saved != "" {
				t.Fatalf("saved %s", saved)
			}
		})
	}
}

func TestRelayRestoresCompletedOutput(t *testing.T) {
	const data = `data: {"type":"response.output_item.done","output_index":1,"item":{"type":"function_call","name":"last","call_id":"two","arguments":"{}"}}

event: response.output_item.done
data: {"output_index":0,"item":{"type":"function_call","name":"first","call_id":"one","arguments":"{}"}}

data: {"type":"response.completed","sequence_number":105,"response":{"id":"r1","status":"completed","output":[],"usage":{"output_tokens":12}}}

`
	w := httptest.NewRecorder()
	var saved []byte
	new(WorkerHandler).relaySSE(t.Context(), w, &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(data))}, func(b []byte) { saved = b })
	id, items := extractCompletedResponse(saved)
	if id != "r1" || len(items) != 2 || !strings.Contains(string(items[0]), "first") || !strings.Contains(string(items[1]), "last") || !strings.Contains(string(saved), `"sequence_number":105`) || !strings.Contains(w.Body.String(), string(saved)) || !strings.Contains(w.Body.String(), "out=12") {
		t.Fatal(w.Body.String())
	}
}

func TestCodexTerminalEvents(t *testing.T) {
	const lead = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"half\"}\n\n"
	for _, tc := range []struct{ name, tail, terminal string }{
		{"eof", "", "response.failed"},
		{"truncated", `data: {"type":"response.completed"`, "response.failed"},
		{"cancelled", `data: {"type":"response.cancelled","response":{"id":"r","status":"cancelled"}}`, "response.failed"},
		{"failed", `data: {"type":"response.failed","response":{"error":{"code":"bad"}}}`, "response.failed"},
		{"completed", `data: {"type":"response.completed","response":{"id":"r","status":"completed"}}`, "response.completed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			new(WorkerHandler).relaySSE(t.Context(), w, &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(lead + tc.tail))}, nil)
			got := w.Body.String()
			if strings.Count(got, "data: ") != 2 || !strings.Contains(got, `"type":"`+tc.terminal+`"`) || !strings.Contains(got, "half") {
				t.Fatal(got)
			}
			if tc.tail == "" && !strings.Contains(got, "upstream_stream_incomplete") {
				t.Fatal(got)
			}
		})
	}
}

func TestCodexWholeJSONReply(t *testing.T) {
	const body = `{"id":"r1","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hello"}]},{"type":"function_call","name":"tool","call_id":"abc","arguments":"{}"}],"usage":{"output_tokens":4}}`
	for _, stream := range []bool{true, false} {
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}
		w := httptest.NewRecorder()
		var saved string
		save := func(data []byte) { saved = string(data) }
		if stream {
			new(WorkerHandler).relaySSE(t.Context(), w, resp, save)
		} else {
			new(WorkerHandler).aggregateSSEToJSON(w, resp, save)
		}
		got := w.Body.String()
		if w.Code != 200 || !strings.Contains(got, "hello") || !strings.Contains(saved, `"call_id":"abc"`) || !strings.Contains(saved, `"annotations":[]`) {
			t.Fatal(w.Code, got, saved)
		}
		if stream && (strings.Count(got, `"type":"response.output_item.done"`) != 2 || !strings.Contains(got, "response.created") || !strings.Contains(got, "response.completed") || !strings.Contains(got, "out=4")) {
			t.Fatal(got)
		}
	}
}

func TestRelayDoesNotCompleteFailedOrCancelledTurns(t *testing.T) {
	for _, tc := range []struct{ payload, kind string }{
		{`{"type":"response.completed","response":{"id":"r","error":{"code":"lost"}}}`, "response.failed"},
		{`{"type":"response.completed","response":{"id":"r","status":"cancelled"}}`, "response.failed"},
		{`{"type":"response.completed","response":{"id":"r","status":"incomplete"}}`, "response.incomplete"},
	} {
		w := httptest.NewRecorder()
		resp := &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("data: " + tc.payload + "\n\n"))}
		new(WorkerHandler).relaySSE(t.Context(), w, resp, func([]byte) { t.Error("cached", tc.payload) })
		if got := w.Body.String(); !strings.Contains(got, `"type":"`+tc.kind+`"`) || strings.Contains(got, "response.completed") {
			t.Error(got)
		}
	}
}

func TestWholeJSONPolicyFailure(t *testing.T) {
	w := httptest.NewRecorder()
	resp := &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"error":{"type":"invalid_request_error","code":"content_policy_violation","message":"blocked"}}`))}
	new(WorkerHandler).aggregateSSEToJSON(w, resp, nil)
	if w.Code != 400 || !strings.Contains(w.Body.String(), "content_policy_violation") {
		t.Fatal(w.Code, w.Body.String())
	}
}

func checkCutFrame(t *testing.T, body, id, model string, created, seq int64) {
	t.Helper()
	_, tail, found := strings.Cut(body, "event: response.failed\ndata: ")
	var ev struct {
		Type     string
		Sequence *int64 `json:"sequence_number"`
		Response struct {
			ID, Model, Status, Object string
			Created                   int64 `json:"created_at"`
			Output, Tools             []any
			ToolChoice                string `json:"tool_choice"`
			Parallel                  bool   `json:"parallel_tool_calls"`
			Error                     struct{ Code string }
		}
	}
	if !found || json.Unmarshal([]byte(tail), &ev) != nil || ev.Type != "response.failed" || ev.Sequence == nil || *ev.Sequence != seq {
		t.Fatal(body)
	}
	r := ev.Response
	if r.ID != id || r.Model != model || r.Status != "failed" || r.Object != "response" || r.Created != created || r.Output == nil || r.Tools == nil || !r.Parallel || r.ToolChoice != "auto" || r.Error.Code != "upstream_stream_incomplete" {
		t.Fatal(body)
	}
}

func TestRelayIncompleteUsageAndCutIdentity(t *testing.T) {
	const partial = `data: {"type":"response.created","sequence_number":0,"response":{"id":"resp_abc","created_at":111,"model":"test"}}

data: {"type":"response.output_text.delta","sequence_number":19,"delta":"hello"}

`
	for _, final := range []string{"", `data: {"type":"response.incomplete","sequence_number":20,"response":{"id":"resp_abc","status":"incomplete","usage":{"input_tokens":10,"output_tokens":5,"input_tokens_details":{"cached_tokens":2}},"output":[]}}

`} {
		rec := httptest.NewRecorder()
		new(WorkerHandler).relaySSE(t.Context(), rec, &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(partial + final))}, func([]byte) { t.Fatal("saved unfinished turn") })
		if final == "" {
			checkCutFrame(t, rec.Body.String(), "resp_abc", "test", 111, 20)
		} else if got := rec.Body.String(); strings.Count(got, ": apiary-usage in=10 out=5 cc=0 cr=2") != 1 || strings.Contains(got, "response.failed") {
			t.Fatal(got)
		}
	}
}

func TestEmptyCompletionHasWholeFailure(t *testing.T) {
	wire := `data: {"type":"response.created","response":{"id":"resp_empty","created_at":123.5,"model":"m"},"sequence_number":1}

data: {"type":"response.completed","response":{"status":"completed","output":[],"usage":{"total_tokens":0}},"sequence_number":2}

`
	rec := httptest.NewRecorder()
	new(WorkerHandler).relaySSE(t.Context(), rec, &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(wire))}, nil)
	_, end, _ := strings.Cut(rec.Body.String(), "event: response.failed")
	for _, part := range []string{`"id":"resp_empty"`, `"created_at":123.5`, `"sequence_number":2`, `"code":"empty_response"`, `"model":"m"`, `"output":[]`} {
		if !strings.Contains(end, part) {
			t.Fatal(part, rec.Body.String())
		}
	}
}

func TestBufferedProgressSurvivesFailureOrCut(t *testing.T) {
	const failure = `data: {"type":"response.failed","response":{"error":{"code":"server_error","status":503}}}` + "\n\n"
	for _, tc := range []struct {
		name, lead string
		started    bool
	}{
		{"usage", `{"type":"response.in_progress","response":{"usage":{"input_tokens":99}}}`, true},
		{"text", `{"type":"response.output_text.delta","delta":"started"}`, true},
		{"part", `{"type":"response.content_part.added","part":{"type":"output_text","text":"started"}}`, true},
		{"tool", `{"type":"response.function_call_arguments.delta","delta":"{\"k\":"}`, true},
		{"blank", `{"type":"response.output_text.delta","delta":" \t"}`, false},
		{"blank item", `{"type":"response.output_item.done","item":{"type":"message","content":[{"type":"output_text","text":" "}]}}`, false},
		{"hosted", `{"type":"response.output_item.done","item":{"type":"web_search_call"}}`, true},
		{"mcp", `{"type":"response.output_item.added","item":{"type":"mcp_call"}}`, true},
		{"refusal", `{"type":"response.content_part.done","part":{"type":"refusal","refusal":" "}}`, true},
		{"framing", `{"type":"response.created","response":{"output":[],"usage":{"input_tokens":0}}}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, end := range []string{failure, ""} {
				wire := "data: " + tc.lead + "\n\n" + end
				for _, compact := range []bool{false, true} {
					w := httptest.NewRecorder()
					if compact {
						collectCompaction(t.Context(), strings.NewReader(wire), w)
					} else {
						new(WorkerHandler).aggregateSSEToJSON(w, &http.Response{Body: io.NopCloser(strings.NewReader(wire))}, nil)
					}
					if (w.Header().Get("X-Apiary-No-Retry") == "1") != tc.started || (tc.name == "usage" && !strings.Contains(w.Header().Get("X-Apiary-Usage"), "in=99")) {
						t.Fatalf("compact=%v, end=%q: %v", compact, end, w.Header())
					}
				}
			}
		})
	}
}

func TestWorkerPreservesHTTPWaitOnStreamFailure(t *testing.T) {
	const wire = "data: " + `{"type":"response.failed","response":{"status":"failed","error":{"code":"server_is_overloaded","status":529,"message":"overloaded","headers":{"retry-after-ms":"1000"}}}}` + "\n\n"
	for _, stream := range []bool{true, false} {
		h := &WorkerHandler{}
		w := httptest.NewRecorder()
		resp := &http.Response{StatusCode: 200, Header: http.Header{"Retry-After": {"371"}}, Body: io.NopCloser(strings.NewReader(wire))}
		if stream {
			h.relaySSE(t.Context(), w, resp, nil)
		} else {
			h.aggregateSSEToJSON(w, resp, nil)
		}
		if w.Header().Get("Retry-After") != "371" || w.Header().Get("Retry-After-Ms") != "" {
			t.Fatal(stream, w.Header(), w.Body.String())
		}
	}
}
