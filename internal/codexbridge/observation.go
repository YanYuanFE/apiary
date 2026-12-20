package codexbridge

import (
	"encoding/json"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/quality"
)

var snapshotSuffix = regexp.MustCompile(`-(?:[0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{8}|latest)$`)

func (p *preparedResponses) observeModel(raw, source string) {
	if p.observation == nil {
		return
	}
	o := p.observation
	actual := strings.ToLower(strings.TrimSpace(raw))
	if !quality.ValidModel(actual) {
		return
	}
	// Prefer evidence of disagreement even if another field echoes the input.
	if o.Mismatch {
		return
	}
	o.Actual, o.Source = actual, source
	o.Mismatch = snapshotSuffix.ReplaceAllString(actual, "") != snapshotSuffix.ReplaceAllString(o.Requested, "")
}

func (p *preparedResponses) beginObservation(h http.Header, raw []byte, resp *http.Response) {
	requested := strings.ToLower(strings.TrimSpace(p.model))
	if !quality.ValidModel(requested) || AuxiliaryCall(h, raw, requested) {
		return
	}
	p.observation = &quality.Observation{Requested: requested}
	// Socket handshake headers describe the connection. Only the current
	// turn's frames are authoritative, including metadata before created.
	if _, socket := resp.Body.(*socketStream); !socket {
		for _, key := range []string{"OpenAI-Model", "X-OpenAI-Model"} {
			p.observeModel(resp.Header.Get(key), "http."+key)
		}
	}
}

func (e responseEvent) observeModel(prepared []*preparedResponses) {
	if len(prepared) == 0 || prepared[0] == nil || prepared[0].observation == nil {
		return
	}
	switch e.Type {
	case "response.created", "response.completed", "codex.response.metadata", "response.metadata", "response.headers":
	default:
		return
	}
	var frame struct {
		Headers  map[string]any
		OpenAI   string `json:"openai-model"`
		XOpenAI  string `json:"x-openai-model"`
		Response struct {
			Model   string
			Headers map[string]any
		}
	}
	if json.Unmarshal([]byte(e.data), &frame) != nil {
		return
	}
	p := prepared[0]
	p.observeModel(frame.OpenAI, e.Type+".openai-model")
	p.observeModel(frame.XOpenAI, e.Type+".x-openai-model")
	for _, headers := range []map[string]any{frame.Headers, frame.Response.Headers} {
		for k, v := range headers {
			if strings.EqualFold(k, "openai-model") || strings.EqualFold(k, "x-openai-model") {
				if vs, ok := v.([]any); ok && len(vs) > 0 {
					v = vs[0]
				}
				model, _ := v.(string)
				p.observeModel(model, e.Type+".headers."+strings.ToLower(k))
			}
		}
	}
	if e.Type == "response.created" || e.Type == "response.completed" {
		p.observeModel(frame.Response.Model, e.Type+".model")
	}
}

func (h *WorkerHandler) reportModel(p *preparedResponses) {
	if o := p.observation; o != nil && o.Actual != "" {
		o.At = time.Now().UTC()
		h.cfg.ObserveModel(*o)
	}
}
