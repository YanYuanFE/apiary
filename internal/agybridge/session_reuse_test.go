package agybridge

import (
	"context"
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
}
