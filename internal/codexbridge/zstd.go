package codexbridge

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/klauspost/compress/zstd"
)

// codexZstdEncoder matches Magpie's codex_zstd.go and openai/codex's codex-rs/http-client/src/request.rs:
// Zstandard level 3 (SpeedDefault), no frame checksum, 2 MiB window, bounded concurrency & memory.
var codexZstdEncoder = newCodexZstdEncoder()

func newCodexZstdEncoder() *zstd.Encoder {
	z, _ := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithEncoderCRC(false),
		zstd.WithWindowSize(2<<20),
		zstd.WithEncoderConcurrency(2),
		zstd.WithLowerEncoderMem(true),
	)
	return z
}

var codexZstdForceForTests atomic.Bool

// isCodexChatGPTResponsesURL reports whether req targets ChatGPT's /responses endpoint.
func isCodexChatGPTResponsesURL(req *http.Request) bool {
	if req == nil || req.URL == nil || req.Method != http.MethodPost {
		return false
	}
	if !strings.HasSuffix(req.URL.Path, "/responses") {
		return false
	}
	if codexZstdForceForTests.Load() {
		return true
	}
	host := strings.ToLower(req.URL.Hostname())
	return host == "chatgpt.com" || strings.HasSuffix(host, ".chatgpt.com")
}

// applyCodexZstdBody compresses POST /backend-api/codex/responses bodies with zstd
// (Content-Encoding: zstd) when talking to ChatGPT's backend, matching Codex CLI / Magpie.
func applyCodexZstdBody(req *http.Request, body []byte) {
	if len(body) == 0 || !isCodexChatGPTResponsesURL(req) || codexZstdEncoder == nil {
		return
	}
	if enc := req.Header.Get("Content-Encoding"); enc != "" && !strings.EqualFold(enc, "identity") {
		return
	}
	compressed := codexZstdEncoder.EncodeAll(body, make([]byte, 0, len(body)/4+64))
	req.Body = io.NopCloser(bytes.NewReader(compressed))
	req.ContentLength = int64(len(compressed))
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(compressed)), nil
	}
	req.Header.Set("Content-Encoding", "zstd")
}
