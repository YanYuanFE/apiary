package codexbridge

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReplyAnnotations(t *testing.T) {
	for _, mode := range []string{"completed", "done"} {
		data := `data: {"type":"response.completed","response":{"id":"r","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hi"}]}]}}

`
		if mode == "done" {
			data = `data: {"type":"response.output_item.done","output_index":0,"item":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hi"}]}}

data: {"type":"response.completed","response":{"id":"r","status":"completed","output":[]}}

`
		}
		w := httptest.NewRecorder()
		new(WorkerHandler).aggregateSSEToJSON(w, &http.Response{Body: io.NopCloser(strings.NewReader(data))}, nil)
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"annotations":[]`) {
			t.Fatal(mode, w.Code, w.Body.String())
		}
	}
}

func TestRejectEmptyTerminal(t *testing.T) {
	rec := httptest.NewRecorder()
	raw := `data: {"type":"response.completed","response":{"status":"completed","output":[],"usage":{"total_tokens":0}}}

`
	new(WorkerHandler).aggregateSSEToJSON(rec, &http.Response{Body: io.NopCloser(strings.NewReader(raw))}, func([]byte) { t.Fatal("empty response cached") })
	if rec.Code != 502 || !strings.Contains(rec.Body.String(), "empty_response") {
		t.Fatal(rec.Code, rec.Body.String())
	}
}

func TestStreamAnnotationsAndCompletedText(t *testing.T) {
	raw := `data: {"type":"response.content_part.added","part":{"type":"output_text","text":"","annotations":null}}

data: {"type":"response.output_item.added","item":{"type":"message","content":[{"type":"output_text","text":"hi","annotations":[{"type":"url_citation"}]}]}}

data: {"type":"response.output_text.done","text":"hi"}

data: {"type":"response.completed","response":{"id":"r","output":[],"usage":{"total_tokens":0}}}

`
	w := httptest.NewRecorder()
	new(WorkerHandler).relaySSE(t.Context(), w, &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(raw))}, nil)
	out := w.Body.String()
	if !strings.Contains(out, "url_citation") || strings.Count(out, `"annotations":[]`) != 2 || strings.Contains(out, "response.failed") {
		t.Fatal(out)
	}
}
