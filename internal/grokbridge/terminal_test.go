package grokbridge

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGrokIncompleteStreamUsage(t *testing.T) {
	w := httptest.NewRecorder()
	body := "event: response.incomplete\ndata: " + `{"response":{"usage":{"input_tokens":100,"output_tokens":20,"input_tokens_details":{"cached_tokens":5,"cache_write_tokens":7}}}}` + "\n\n"
	_, err := (&WorkerHandler{}).relaySSE(t.Context(), w, &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))})
	if err != nil || !strings.Contains(w.Body.String(), ": apiary-usage in=100 out=20 cc=7 cr=5") {
		t.Fatal(w.Body.String(), err)
	}
}
