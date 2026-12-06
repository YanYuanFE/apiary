package gateway

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

const maxSSELineBuf = 8192

type telemetryResponseWriter struct {
	http.ResponseWriter
	startedAt  time.Time
	statusCode int
	gotFirst   bool
	ttftMs     int64
	isSSE      bool
	checkedSSE bool
	errBuf     bytes.Buffer
	sseLineBuf []byte
	sseErrCode string
	sseErrMsg  string
}

func (w *telemetryResponseWriter) WriteHeader(code int) {
	if w.statusCode == 0 {
		w.statusCode = code
	}
	w.detectSSE(nil)
	w.ResponseWriter.WriteHeader(code)
}

func (w *telemetryResponseWriter) detectSSE(firstChunk []byte) {
	if w.checkedSSE {
		return
	}
	ct := strings.ToLower(w.Header().Get("Content-Type"))
	if strings.Contains(ct, "text/event-stream") {
		w.isSSE = true
		w.checkedSSE = true
		return
	}
	if ct != "" {
		w.checkedSSE = true
		return
	}
	if len(firstChunk) > 0 {
		trimmed := bytes.TrimSpace(firstChunk)
		if bytes.HasPrefix(trimmed, []byte("event:")) || bytes.HasPrefix(trimmed, []byte("data:")) {
			w.isSSE = true
		}
		w.checkedSSE = true
	}
}

func (w *telemetryResponseWriter) Write(p []byte) (int, error) {
	if w.statusCode == 0 {
		w.statusCode = http.StatusOK
	}
	w.detectSSE(p)
	if w.statusCode >= 400 {
		if w.errBuf.Len() < 4096 {
			rem := 4096 - w.errBuf.Len()
			if len(p) > rem {
				w.errBuf.Write(p[:rem])
			} else {
				w.errBuf.Write(p)
			}
		}
	} else if w.isSSE {
		if len(p) > 0 {
			w.feedSSE(p)
		}
	} else if !w.gotFirst && len(bytes.TrimSpace(p)) > 0 {
		w.recordTTFT()
	}
	return w.ResponseWriter.Write(p)
}

func (w *telemetryResponseWriter) recordTTFT() {
	if w.gotFirst || w.statusCode >= 400 {
		return
	}
	w.gotFirst = true
	w.ttftMs = time.Since(w.startedAt).Milliseconds()
	if w.ttftMs < 1 {
		w.ttftMs = 1
	}
}

func (w *telemetryResponseWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *telemetryResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *telemetryResponseWriter) feedSSE(chunk []byte) {
	for len(chunk) > 0 {
		nl := bytes.IndexByte(chunk, '\n')
		if nl < 0 {
			if len(w.sseLineBuf) < maxSSELineBuf {
				rem := maxSSELineBuf - len(w.sseLineBuf)
				if len(chunk) > rem {
					w.sseLineBuf = append(w.sseLineBuf, chunk[:rem]...)
				} else {
					w.sseLineBuf = append(w.sseLineBuf, chunk...)
				}
			}
			return
		}
		var line []byte
		if len(w.sseLineBuf) > 0 {
			rem := maxSSELineBuf - len(w.sseLineBuf)
			part := chunk[:nl]
			if len(part) > rem {
				part = part[:rem]
			}
			w.sseLineBuf = append(w.sseLineBuf, part...)
			line = w.sseLineBuf
			w.sseLineBuf = nil
		} else {
			line = chunk[:nl]
		}
		w.inspectSSELine(line)
		chunk = chunk[nl+1:]
	}
}

func (w *telemetryResponseWriter) inspectSSELine(line []byte) {
	line = bytes.TrimSpace(line)
	if len(line) == 0 || line[0] == ':' {
		// Ignore blank separators and SSE comments/keepalive heartbeats.
		return
	}
	if !bytes.HasPrefix(line, []byte("data:")) {
		return
	}
	payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
	if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
		return
	}
	if w.sseErrCode == "" && payload[0] == '{' && (bytes.Contains(payload, []byte(`"response.failed"`)) || bytes.Contains(payload, []byte(`"error"`))) {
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
		if json.Unmarshal(payload, &env) == nil {
			if env.Type == "response.failed" && env.Response != nil && env.Response.Error != nil {
				w.sseErrCode = firstErrField(env.Response.Error.Code, env.Response.Error.Type, "response_failed")
				w.sseErrMsg = strings.TrimSpace(env.Response.Error.Message)
				return
			}
			if (env.Type == "" || env.Type == "error") && env.Error != nil {
				w.sseErrCode = firstErrField(env.Error.Code, env.Error.Type, "stream_error")
				w.sseErrMsg = strings.TrimSpace(env.Error.Message)
				return
			}
		}
	}
	if !w.gotFirst && w.sseErrCode == "" {
		w.recordTTFT()
	}
}

func (w *telemetryResponseWriter) extractError(finalCode int) (string, string) {
	if w.isSSE && w.sseErrCode == "" && len(w.sseLineBuf) > 0 {
		w.inspectSSELine(w.sseLineBuf)
		w.sseLineBuf = nil
	}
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
				return http.StatusText(finalCode), truncateRunesGW(strings.TrimSpace(v), 300)
			case map[string]any:
				code, _ := v["code"].(string)
				typ, _ := v["type"].(string)
				msg, _ := v["message"].(string)
				return firstErrField(code, typ, http.StatusText(finalCode)), truncateRunesGW(strings.TrimSpace(msg), 300)
			}
		}
	}
	return http.StatusText(finalCode), truncateRunesGW(strings.TrimSpace(string(raw)), 300)
}

func truncateRunesGW(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}

func firstErrField(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
