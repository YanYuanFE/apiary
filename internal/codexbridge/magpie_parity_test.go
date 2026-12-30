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
	if rep.PlanType != "pro" {
		t.Fatalf("expected PlanType=pro, got %q", rep.PlanType)
	}
	if rep.Quota7dUsedPct >= 100 {
		t.Fatalf("expected allowed=true to cap Quota7dUsedPct below 100, got %v", rep.Quota7dUsedPct)
	}

	// Zero balance with has_credits=true must NOT mark HasCredits=true.
	zeroRaw := []byte(`{
		"plan_type": "plus",
		"rate_limit": {"allowed": false, "secondary_window": {"used_percent": 100, "limit_window_seconds": 604800, "reset_at": 1796900000}},
		"credits": {"has_credits": true, "unlimited": false, "balance": "0.0"}
	}`)
	zeroRep, err := ParseWhamUsageJSON(zeroRaw, time.Unix(1796800000, 0).UTC())
	if err != nil {
		t.Fatal(err)
	}
	if zeroRep.HasCredits {
		t.Fatalf("expected zero balance to keep HasCredits=false")
	}
	if zeroRep.PlanType != "plus" {
		t.Fatalf("expected PlanType=plus, got %q", zeroRep.PlanType)
	}
}

func TestSanitizePreservesCompactionEncryptedContent(t *testing.T) {
	raw := []byte(`{
		"model": "gpt-6-luna",
		"input": [
			{"type": "compaction", "encrypted_content": "gAAA_compact_seal"},
			{"type": "message", "role": "user", "content": [{"type": "input_text", "text": "continue"}]}
		]
	}`)
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	sanitizeCodexEncryptedContent(m, false)
	items := m["input"].([]any)
	if enc, _ := items[0].(map[string]any)["encrypted_content"].(string); enc != "gAAA_compact_seal" {
		t.Fatalf("expected compaction encrypted_content to be preserved on normal pass, got %#v", items[0])
	}
	b, _ := json.Marshal(m)
	stripped, changed := stripAllEncryptedContentFromBody(b)
	if !changed {
		t.Fatalf("expected stripAll to remove compaction stub")
	}
	var m2 map[string]any
	_ = json.Unmarshal(stripped, &m2)
	if len(m2["input"].([]any)) != 1 {
		t.Fatalf("expected emptied compaction stub to be dropped on stripAll, got %#v", m2["input"])
	}
}

func TestParseCodexRateLimitEventWindowMinutesAndTopLevelCredits(t *testing.T) {
	now := time.Unix(1796800000, 0).UTC()
	// 1. Primary window with window_minutes=10080 (7d) and top-level credits.
	ev := []byte(`{
		"type": "codex.rate_limits",
		"rate_limits": {
			"primary": {"used_percent": 87, "window_minutes": 10080, "resets_at": 1796900000}
		},
		"credits": {"has_credits": true, "unlimited": false, "balance": "15.50"}
	}`)
	rep := ParseCodexRateLimitEvent(ev, now)
	if rep == nil {
		t.Fatalf("expected non-nil UsageReport")
	}
	if rep.Quota7dUsedPct != 87 || rep.Quota5hUsedPct != 0 {
		t.Fatalf("expected 7d=87 5h=0 from window_minutes=10080, got 5h=%v 7d=%v", rep.Quota5hUsedPct, rep.Quota7dUsedPct)
	}
	if !rep.HasCredits || rep.CreditsBalance != "15.50" {
		t.Fatalf("expected top-level credits parsed, got has=%v bal=%q", rep.HasCredits, rep.CreditsBalance)
	}

	// 2. Per-model metered_limit_name != "codex" must be ignored.
	perModel := []byte(`{
		"type": "codex.rate_limits",
		"metered_limit_name": "gpt-5.5-pro",
		"rate_limits": {
			"primary": {"used_percent": 100, "window_minutes": 300, "resets_at": 1796900000}
		}
	}`)
	if got := ParseCodexRateLimitEvent(perModel, now); got != nil {
		t.Fatalf("expected non-codex metered_limit_name to be ignored, got %#v", got)
	}
}

func TestWorkerHandlerCachesAndReplaysTurnStatePerCacheKey(t *testing.T) {
	h := NewWorkerHandler(Config{})
	hdr1 := http.Header{"X-Codex-Turn-Metadata": []string{`{"turn_id":"turn-1"}`}}
	hdr2 := http.Header{"X-Codex-Turn-Metadata": []string{`{"turn_id":"turn-2"}`}}

	k1 := extractCodexTurnKey(hdr1, "conv-a", "")
	k2 := extractCodexTurnKey(hdr2, "conv-a", "")
	if k1 == k2 {
		t.Fatalf("expected distinct turn keys for turn-1 vs turn-2, got %q", k1)
	}
	if got := h.loadTurnState("key", k1, ""); got != "" {
		t.Fatalf("expected empty initial turn state, got %q", got)
	}
	h.saveTurnState("key", k1, "ts-token-1")
	if got := h.loadTurnState("key", k1, ""); got != "ts-token-1" {
		t.Fatalf("expected ts-token-1 for same turn, got %q", got)
	}
	if got := h.loadTurnState("key", k2, ""); got != "" {
		t.Fatalf("expected new turn in same thread not to inherit stale turn state, got %q", got)
	}
	// Foreign incoming turn state and another turn's state must both be rejected;
	// the issuing turn (or a turn-key-less caller in the same scope) still accepts its own state.
	if got := h.loadTurnState("key", k2, "ts-foreign"); got != "" {
		t.Fatalf("expected foreign incoming turn state to be rejected, got %q", got)
	}
	if got := h.loadTurnState("key", k2, "ts-token-1"); got != "" {
		t.Fatalf("expected previous turn's state to be rejected on new turn, got %q", got)
	}
	if got := h.loadTurnState("key", k1, "ts-token-1"); got != "ts-token-1" {
		t.Fatalf("expected issuing turn to accept its own turn state, got %q", got)
	}
	if got := h.loadTurnState("key", "", "ts-token-1"); got != "ts-token-1" {
		t.Fatalf("expected turn-key-less caller in same scope to accept own issued turn state, got %q", got)
	}
}
