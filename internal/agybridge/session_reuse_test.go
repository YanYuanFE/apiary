package agybridge

import (
	"context"
	"database/sql"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAgySessionReuseCacheAndLegacyModelAliases(t *testing.T) {
	home := t.TempDir()
	dbDir := ConversationsDir(home)
	if err := os.MkdirAll(dbDir, 0o700); err != nil {
		t.Fatal(err)
	}
	convUUID := "11111111-2222-3333-4444-555555555555"
	if err := os.WriteFile(filepath.Join(dbDir, convUUID+".db"), []byte("sqlite"), 0o600); err != nil {
		t.Fatal(err)
	}

	var cache agySessionCache
	req1 := chatReq{
		Model: "claude-sonnet-5-5",
		Messages: []struct {
			Role       string `json:"role"`
			Content    any    `json:"content"`
			ToolCallID string `json:"tool_call_id"`
		}{
			{Role: "user", Content: "hi"},
		},
	}
	k1 := fingerprintChatPrefix("gk-1", "claude-sonnet-5-5-high", req1, false, "hello!")
	cache.Put(k1, convUUID, time.Now())

	// Next turn with matching prefix under same gateway key hits the cached native UUID.
	req2 := chatReq{
		Model: "claude-sonnet-5-5",
		Messages: []struct {
			Role       string `json:"role"`
			Content    any    `json:"content"`
			ToolCallID string `json:"tool_call_id"`
		}{
			{Role: "user", Content: "hi"},
			{Role: "assistant", Content: "hello!"},
			{Role: "user", Content: "next question"},
		},
	}
	// Different gateway key cannot hit gk-1's conversation.
	otherPrefix := fingerprintChatPrefix("gk-2", "claude-sonnet-5-5-high", req2, true, "")
	if _, ok := cache.Take(otherPrefix, home, time.Now()); ok {
		t.Fatal("cross-key session reuse must not match")
	}
	samePrefix := fingerprintChatPrefix("gk-1", "claude-sonnet-5-5-high", req2, true, "")
	gotUUID, ok := cache.Take(samePrefix, home, time.Now())
	if !ok || gotUUID != convUUID {
		t.Fatalf("expected cached UUID %q, got %q (ok=%v)", convUUID, gotUUID, ok)
	}

	// Legacy model aliases map to live catalog routes.
	h := NewWorkerHandler(Config{HomeDir: home})
	h.modelsFetched = time.Now()
	h.modelRoutes = map[string]agyEffortRoute{
		"claude-sonnet-5-5": {byEffort: map[string]string{"high": "claude-sonnet-5-5-high"}, efforts: []string{"high"}, defaultEffort: "high"},
		"gemini-4-neon":     {byEffort: map[string]string{"high": "gemini-4-neon-high"}, efforts: []string{"high"}, defaultEffort: "high"},
	}
	if got := h.resolveModelForTurn(context.Background(), "claude-sonnet-4-6", ""); got != "claude-sonnet-5-5-high" {
		t.Fatalf("legacy sonnet alias: got %q, want claude-sonnet-5-5-high", got)
	}
	if got := h.resolveModelForTurn(context.Background(), "gemini-2.5-pro", ""); got != "gemini-4-neon-high" {
		t.Fatalf("legacy gemini alias: got %q, want gemini-4-neon-high", got)
	}
	// Real unfolded models (e.g. gemini-4-argon) must NEVER fall back across quota pools to gemini-4-neon.
	if got := h.resolveModelForTurn(context.Background(), "gemini-4-argon", ""); got != "gemini-4-argon-high" {
		t.Fatalf("unfolded argon model must stay in argon pool: got %q, want gemini-4-argon-high", got)
	}
}

func TestReadLiveReplyGenMetadataFallback(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "genmeta.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	_, err = db.Exec(`
		CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type INTEGER, status INTEGER, step_payload BLOB);
		CREATE TABLE gen_metadata (step_idx INTEGER, metadata BLOB);
	`)
	if err != nil {
		t.Fatal(err)
	}

	payload := EncodePlannerPayload("hello from gen_metadata", "")
	if _, err := db.Exec(`INSERT INTO steps (idx, step_type, status, step_payload) VALUES (1, ?, ?, ?)`,
		stepTypePlannerResponse, stepStatusCompleted, payload); err != nil {
		t.Fatal(err)
	}

	// Build model_usage protobuf: field 2=120 (in), 3=45 (out), 4=10 (cc), 5=300 (cr).
	var usage []byte
	for _, kv := range [][2]uint64{{2, 120}, {3, 45}, {4, 10}, {5, 300}} {
		usage = binary.AppendUvarint(usage, (kv[0]<<3)|0)
		usage = binary.AppendUvarint(usage, kv[1])
	}
	metaBlob := appendProtoBytes(nil, 9, usage)
	if _, err := db.Exec(`INSERT INTO gen_metadata (step_idx, metadata) VALUES (1, ?)`, metaBlob); err != nil {
		t.Fatal(err)
	}

	step, err := ReadLiveReply(dbPath, 0)
	if err != nil {
		t.Fatalf("ReadLiveReply: %v", err)
	}
	if step == nil || step.Text != "hello from gen_metadata" {
		t.Fatalf("unexpected step: %#v", step)
	}
	if step.InputTokens != 120 || step.OutputTokens != 45 || step.CacheCreationTokens != 10 || step.CacheReadTokens != 300 {
		t.Fatalf("expected (120,45,10,300), got (%d,%d,%d,%d)",
			step.InputTokens, step.OutputTokens, step.CacheCreationTokens, step.CacheReadTokens)
	}
}
