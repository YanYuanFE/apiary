package codexbridge

import (
	"fmt"
	"github.com/apiary-dev/apiary/internal/quality"
	"github.com/gorilla/websocket"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestModelObservations(t *testing.T) {
	for _, socket := range []bool{true, false} {
		for _, stream := range []bool{true, false} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/responses" {
					http.NotFound(w, r)
					return
				}
				frames := []string{`{"type":"response.created","response":{"model":"gpt-5.4-2026-03-05"}}`, `{"type":"response.completed","response":{"model":"gpt-5.4","id":"r","output":[{"type":"message","content":"ok"}]}}`}
				if websocket.IsWebSocketUpgrade(r) {
					if !socket {
						w.WriteHeader(405)
						return
					}
					u := websocket.Upgrader{}
					c, err := u.Upgrade(w, r, http.Header{"Openai-Model": {"gpt-5-stale"}})
					if err != nil {
						return
					}
					defer c.Close()
					if _, _, err := c.ReadMessage(); err != nil {
						return
					}
					frames = append([]string{`{"type":"codex.response.metadata","response":{"headers":{"X-OpenAI-Model":"gpt-5-mini"}}}`}, frames...)
					for _, v := range frames {
						_ = c.WriteMessage(websocket.TextMessage, []byte(v))
					}
				} else {
					w.Header().Set("OpenAI-Model", "gpt-5-mini")
					for _, v := range frames {
						fmt.Fprintf(w, "data: %s\n\n", v)
					}
				}
			}))
			h := socketWorker(t, srv)
			var observations []quality.Observation
			h.cfg.ObserveModel = func(o quality.Observation) { observations = append(observations, o) }
			for _, kind := range []string{"", "thread_title"} {
				req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(fmt.Sprintf(`{"model":"codex/gpt-5.4","input":"test","stream":%v}`, stream)))
				req.Header.Set("X-OpenAI-Subagent", kind)
				w := httptest.NewRecorder()
				h.handleResponses(w, req)
				if w.Code != 200 {
					t.Fatal(w.Body.String())
				}
			}
			srv.Close()
			if len(observations) != 1 || !observations[0].Mismatch || observations[0].Requested != "gpt-5.4" || observations[0].Actual != "gpt-5-mini" {
				t.Fatalf("socket %v stream %v got %+v", socket, stream, observations)
			}
		}
	}
}
func TestModelAliasAndHeaderDisagreement(t *testing.T) {
	p := &preparedResponses{model: "gpt-5.4"}
	p.beginObservation(nil, nil, &http.Response{})
	p.observeModel("gpt-5.4-2026-03-05", "created")
	p.observeModel("gpt-5.4-20260305", "created")
	if p.observation.Mismatch {
		t.Fatal("dated snapshot")
	}
	p.observeModel("Bearer secret", "bad")
	if p.observation.Source == "bad" {
		t.Fatal("unexpected value")
	}
	e := responseEvent{Type: "response.created", data: `{"response":{"model":"gpt-5-mini"}}`}
	e.observeModel([]*preparedResponses{p})
	if !p.observation.Mismatch {
		t.Fatal("missing body mismatch")
	}
}
