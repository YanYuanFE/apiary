package codexbridge

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

func TestSanitizeCodexEncryptedContentAndStripAll(t *testing.T) {
	raw := []byte(`{
		"model": "gpt-6-luna",
		"include": ["reasoning.encrypted_content", "output.encrypted_content"],
		"input": [
			{"type": "reasoning", "encrypted_content": "gAAA_rs_seal", "summary": []},
			{"type": "message", "role": "assistant", "encrypted_content": "gAAA_msg_seal", "content": [{"type": "output_text", "text": "hi"}, {"type": "encrypted_content", "encrypted_content": "gAAA_part"}]}
		]
	}`)
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if !sanitizeCodexEncryptedContent(m, false) {
		t.Fatalf("expected initial sanitization to remove output.encrypted_content and message encrypted_content")
	}
	inc, _ := m["include"].([]any)
	if len(inc) != 1 || inc[0] != "reasoning.encrypted_content" {
		t.Fatalf("unexpected include after sanitize: %#v", inc)
	}
	items := m["input"].([]any)
	if len(items) != 2 {
		t.Fatalf("expected 2 items initially, got %d", len(items))
	}
	if _, ok := items[0].(map[string]any)["encrypted_content"]; !ok {
		t.Fatalf("expected reasoning encrypted_content to be preserved before 400 fallback")
	}
	if _, ok := items[1].(map[string]any)["encrypted_content"]; ok {
		t.Fatalf("expected message encrypted_content to be stripped")
	}

	b, _ := json.Marshal(m)
	stripped, changed := stripAllEncryptedContentFromBody(b)
	if !changed {
		t.Fatalf("expected stripAllEncryptedContentFromBody to remove reasoning encrypted_content")
	}
	var m2 map[string]any
	if err := json.Unmarshal(stripped, &m2); err != nil {
		t.Fatal(err)
	}
	items2 := m2["input"].([]any)
	if len(items2) != 1 {
		t.Fatalf("expected empty reasoning stub to be dropped after stripAll, got %d items: %#v", len(items2), items2)
	}
}

func TestCodexZstdCompressionRoundTrip(t *testing.T) {
	plain := []byte(`{"model":"gpt-6-luna","stream":true,"store":false,"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello world hello world hello world"}]}]}`)
	req, err := http.NewRequest(http.MethodPost, "https://chatgpt.com/backend-api/codex/responses", bytes.NewReader(plain))
	if err != nil {
		t.Fatal(err)
	}
	applyCodexZstdBody(req, plain)
	if got := req.Header.Get("Content-Encoding"); got != "zstd" {
		t.Fatalf("Content-Encoding = %q, want zstd", got)
	}
	wire, err := io.ReadAll(req.Body)
	if err != nil {
		t.Fatal(err)
	}
	dec, err := zstd.NewReader(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	out, err := dec.DecodeAll(wire, nil)
	if err != nil {
		t.Fatalf("zstd decode failed: %v", err)
	}
	if !bytes.Equal(out, plain) {
		t.Fatalf("decoded payload mismatch")
	}

	// Local test servers should stay plain by default.
	localReq, _ := http.NewRequest(http.MethodPost, "http://127.0.0.1:9999/backend-api/codex/responses", bytes.NewReader(plain))
	applyCodexZstdBody(localReq, plain)
	if got := localReq.Header.Get("Content-Encoding"); got != "" {
		t.Fatalf("expected local test server to remain uncompressed, got %q", got)
	}
}

func TestParseWhamUsageAllowedTrueCaps100(t *testing.T) {
	raw := []byte(`{
		"plan_type": "pro",
		"rate_limit": {
			"allowed": true,
			"secondary_window": {"used_percent": 100, "limit_window_seconds": 604800, "reset_at": 1796900000}
		},
		"credits": {"has_credits": true, "unlimited": false, "balance": "25.00"}
	}`)
	rep, err := ParseWhamUsageJSON(raw, time.Unix(1796800000, 0).UTC())
	if err != nil {
		t.Fatal(err)
	}
	if !rep.HasCredits {
		t.Fatalf("expected HasCredits=true")
	}
	if rep.Quota7dUsedPct >= 100 {
		t.Fatalf("expected allowed=true to cap Quota7dUsedPct below 100, got %v", rep.Quota7dUsedPct)
	}
}
