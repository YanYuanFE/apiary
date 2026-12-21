package gateway

import (
	"compress/gzip"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/klauspost/compress/zstd"
)

var (
	errBodyBusy            = errors.New("gateway is processing other large requests, retry shortly")
	errBodySize            = errors.New("request body exceeds 512 MiB")
	requestBodyReadTimeout = time.Minute
)

// A large inline-media turn counts against one shared decoded-byte budget
// until it finishes, including the time it spends in a WebSocket queue.
// Ordinary turns retain the original independent limit.
type bodyReservation struct {
	gw            *Gateway
	size, charged int64
}

func (b *bodyReservation) Write(p []byte) (int, error) {
	if err := b.reserve(b.size + int64(len(p))); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Expanding cached history and translating a local request reuse the
// original reservation. Charge only growth, before allocating the merge.
func (b *bodyReservation) reserve(n int64) error {
	if n > guard.MaxRequestBytes {
		return errBodySize
	}
	if n > b.charged && n > guard.MaxInspectBytes {
		delta := n - b.charged
		if b.gw.largeBodyBytes.Add(delta) > guard.MaxRequestBytes {
			b.gw.largeBodyBytes.Add(-delta)
			return errBodyBusy
		}
		b.charged = n
	}
	b.size = n
	return nil
}

func (b *bodyReservation) release() {
	if b != nil && b.charged > 0 {
		b.gw.largeBodyBytes.Add(-b.charged)
		b.charged = 0
	}
}

func (b *bodyReservation) read(r io.Reader) ([]byte, error) {
	return io.ReadAll(io.TeeReader(io.LimitReader(r, guard.MaxRequestBytes+1), b))
}

type bodyFailure struct {
	status    int
	code, msg string
}

func (b *bodyReservation) readHTTP(w http.ResponseWriter, r *http.Request) ([]byte, *bodyFailure) {
	tooLarge := &bodyFailure{413, "request_too_large", errBodySize.Error()}
	if r.ContentLength > guard.MaxRequestBytes {
		return nil, tooLarge
	}
	// These bodies were decoded and reserved by the outer WS/Gemini handler.
	if local, ok := r.Body.(*bytesReadCloser); ok {
		if err := b.reserve(int64(len(local.raw))); err != nil {
			if err == errBodyBusy {
				return nil, &bodyFailure{503, "body_busy", err.Error()}
			}
			return nil, tooLarge
		}
		local.Seek(0, io.SeekEnd)
		return local.raw, nil
	}
	ctl := http.NewResponseController(w)
	if ctl.SetReadDeadline(time.Now().Add(requestBodyReadTimeout)) == nil {
		defer ctl.SetReadDeadline(time.Time{})
	}
	wire := http.MaxBytesReader(w, r.Body, guard.MaxRequestBytes)
	var rd io.Reader = wire
	var err error
	switch strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))) {
	case "", "identity":
	case "gzip", "x-gzip":
		var gr *gzip.Reader
		gr, err = gzip.NewReader(wire)
		if err == nil {
			defer gr.Close()
			rd = gr
		}
	case "zstd":
		var zr *zstd.Decoder
		zr, err = zstd.NewReader(wire, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(guard.MaxRequestBytes))
		if err == nil {
			defer zr.Close()
			rd = zr
		}
	default:
		return nil, &bodyFailure{400, "invalid_encoding", "unsupported content encoding"}
	}
	var raw []byte
	if err == nil {
		raw, err = b.read(rd)
	}
	if err == nil {
		// If the underlying conn read hit a deadline or error that canceled the
		// connection-level context, do not allow HTTP/1.1 keep-alive reuse.
		if r.Context().Err() != nil {
			w.Header().Set("Connection", "close")
		}
		r.Header.Del("Content-Encoding")
		return raw, nil
	}
	// Any read error on r.Body (especially SetReadDeadline i/o timeout) causes Go's
	// net/http connReader to cancel the connection-level context. Closing the
	// connection prevents a poisoned keep-alive socket from returning "context canceled"
	// to subsequent unrelated requests pooled by a reverse proxy (e.g. Caddy).
	w.Header().Set("Connection", "close")
	var maxErr *http.MaxBytesError
	var timeout net.Error
	switch {
	case errors.Is(err, errBodySize), errors.As(err, &maxErr):
		return nil, tooLarge
	case errors.Is(err, errBodyBusy):
		return nil, &bodyFailure{503, "body_busy", err.Error()}
	case errors.As(err, &timeout) && timeout.Timeout():
		return nil, &bodyFailure{408, "request_timeout", "request body timed out"}
	default:
		return nil, &bodyFailure{400, "invalid_encoding", "could not decode request body"}
	}
}
