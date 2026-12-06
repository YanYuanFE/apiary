package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

type telemetryResponseWriter struct {
	http.ResponseWriter
	startedAt  time.Time
	statusCode int
	gotFirst   bool
	ttftMs     int64
	errBuf     bytes.Buffer
	sseErrCode string
	sseErrMsg  string
}

func (w *telemetryResponseWriter) WriteHeader(code int) {
	if w.statusCode == 0 {
		w.statusCode = code
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *telemetryResponseWriter) Write(p []byte) (int, error) {
	if !w.gotFirst && len(p) > 0 {
		w.gotFirst = true
		w.ttftMs = time.Since(w.startedAt).Milliseconds()
		if w.ttftMs < 1 {
			w.ttftMs = 1
		}
	}
	if w.statusCode >= 400 {
		if w.errBuf.Len() < 4096 {
			rem := 4096 - w.errBuf.Len()
			if len(p) > rem {
				w.errBuf.Write(p[:rem])
			} else {
				w.errBuf.Write(p)
			}
		}
	} else if w.sseErrCode == "" && len(p) > 0 {
		if bytes.Contains(p, []byte(`"response.failed"`)) || bytes.Contains(p, []byte(`"type":"error"`)) || bytes.Contains(p, []byte(`"server_is_overloaded"`)) {
			w.sniffSSEError(p)
		}
	}
	return w.ResponseWriter.Write(p)
}

func (w *telemetryResponseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *telemetryResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *telemetryResponseWriter) sniffSSEError(chunk []byte) {
	for _, line := range bytes.Split(chunk, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		if len(payload) == 0 || payload[0] != '{' {
			continue
		}
		var env struct {
			Type  string `json:"type"`
			Error *struct {
				Code    string `json:"code"`
				Type    string `json:"type"`
				Message string `json:"message"`
			} `json:"error"`
			Response *struct {
				Error *struct {
					Code    string `json:"code"`
					Type    string `json:"type"`
					Message string `json:"message"`
				} `json:"error"`
			} `json:"response"`
		}
		if json.Unmarshal(payload, &env) != nil {
			continue
		}
		if env.Response != nil && env.Response.Error != nil {
			w.sseErrCode = firstErrField(env.Response.Error.Code, env.Response.Error.Type, "response_failed")
			w.sseErrMsg = strings.TrimSpace(env.Response.Error.Message)
			return
		}
		if env.Error != nil {
			w.sseErrCode = firstErrField(env.Error.Code, env.Error.Type, "stream_error")
			w.sseErrMsg = strings.TrimSpace(env.Error.Message)
			return
		}
	}
}

func (w *telemetryResponseWriter) extractError(finalCode int) (string, string) {
	if w.sseErrCode != "" || w.sseErrMsg != "" {
		return w.sseErrCode, w.sseErrMsg
	}
	if finalCode < 400 {
		return "", ""
	}
	raw := bytes.TrimSpace(w.errBuf.Bytes())
	if len(raw) > 0 && raw[0] == '{' {
		var parsed struct {
			Error any `json:"error"`
		}
		if json.Unmarshal(raw, &parsed) == nil && parsed.Error != nil {
			switch v := parsed.Error.(type) {
			case string:
				return http.StatusText(finalCode), strings.TrimSpace(v)
			case map[string]any:
				code, _ := v["code"].(string)
				typ, _ := v["type"].(string)
				msg, _ := v["message"].(string)
				return firstErrField(code, typ, http.StatusText(finalCode)), strings.TrimSpace(msg)
			}
		}
	}
	msg := strings.TrimSpace(string(raw))
	if len(msg) > 300 {
		msg = msg[:300]
	}
	return http.StatusText(finalCode), msg
}

func firstErrField(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
