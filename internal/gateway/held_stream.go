package gateway

import (
	"bytes"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

// A single client stream spans all attempts. Comments bypass per-attempt
// telemetry and history, so a failed prelude is still safe to discard.
type heldStreamKey struct{}
type heldStream struct {
	http.ResponseWriter
	protocol provider.Protocol
	model    string
	sent     bool
	last     time.Time
	status   int
	header   http.Header
	failure  bytes.Buffer
}

func (w *heldStream) Header() http.Header {
	if w.sent {
		return w.header
	}
	return w.ResponseWriter.Header()
}
func (w *heldStream) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
func (w *heldStream) keepAlive() error {
	w.last = time.Now()
	if !w.sent {
		w.header = w.Header().Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.ResponseWriter.WriteHeader(http.StatusOK)
		w.sent = true
	}
	_, err := io.WriteString(w.ResponseWriter, ": keepalive\n\n")
	w.Flush()
	return err
}
func (w *heldStream) WriteHeader(status int) {
	if !w.sent {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	w.status = status
}
func (w *heldStream) Write(b []byte) (int, error) {
	if w.sent && w.status >= 400 {
		if w.failure.Len() < 64<<10 {
			w.failure.Write(b[:min(len(b), 64<<10-w.failure.Len())])
		}
		return len(b), nil
	}
	return w.ResponseWriter.Write(b)
}
func (w *heldStream) finish() {
	if !w.sent || w.status < 400 {
		return
	}
	e := provider.DecodeStreamError(w.failure.Bytes())
	e.Status = w.status
	// A keepalive already committed the HTTP headers. Carry the final
	// attempt's numeric retry delay on the stream failure instead.
	if w.status == http.StatusTooManyRequests && e.ResetsInSeconds == 0 {
		if secs, err := strconv.Atoi(w.Header().Get("Retry-After")); err == nil && secs > 0 {
			e.ResetsInSeconds = secs
		}
	}
	c := newIRCollector(w.protocol, w.model, true, w.ResponseWriter)
	c.failure = &e
	c.writeFailure(e.Message)
}

// Waiting for the worker's response headers can be the longest quiet period,
// especially while starting a CLI process. Join the timer before forwarding
// the response, so no two goroutines write client headers or events at once.
func requestWorker(client *http.Client, req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	held, _ := ctx.Value(heldStreamKey{}).(*heldStream)
	if held == nil {
		return client.Do(req)
	}
	done, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(stopped)
		timer := time.NewTimer(held.nextHeartbeat())
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case <-timer.C:
				if held.keepAlive() != nil {
					return
				}
				timer.Reset(held.nextHeartbeat())
			}
		}
	}()
	resp, err := client.Do(req)
	close(done)
	<-stopped
	return resp, err
}

func (w *heldStream) nextHeartbeat() time.Duration {
	if w.last.IsZero() {
		return 3 * time.Second
	}
	return max(0, 5*time.Second-time.Since(w.last))
}
