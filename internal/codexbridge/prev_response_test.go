package codexbridge

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestPreviousResponseRestoreAndReject(t *testing.T) {
	sharedPrevResponses.mu.Lock()
	sharedPrevResponses.entries = make(map[string]prevResponseEntry)
	sharedPrevResponses.mu.Unlock()

	h := NewWorkerHandler(Config{VolumeDir: t.TempDir()})
	ctx := context.Background()

	// 1. Turn 1: initial user prompt -> save completed response under key-a.
	p1, err := h.prepareResponsesRequest(ctx, "key-a", []byte(`{"model":"gpt-6-luna","instructions":"be concise","input":"hello"}`))
	if err != nil {
		t.Fatalf("turn 1 prepare failed: %v", err)
	}
	sharedPrevResponses.Save(
		"key-a",
		"resp_turn1",
		p1.instructions,
		p1.inputItems,
		[]json.RawMessage{json.RawMessage(`{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hi there"}]}`)},
		time.Now(),
	)

	// 2. Turn 2 with previous_response_id on same key-a reconstructs full input + instructions.
	p2, err := h.prepareResponsesRequest(ctx, "key-a", []byte(`{"model":"gpt-6-luna","previous_response_id":"resp_turn1","input":"what did I say?"}`))
	if err != nil {
		t.Fatalf("turn 2 prepare failed: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal(p2.body, &out); err != nil {
		t.Fatal(err)
	}
	if _, exists := out["previous_response_id"]; exists {
		t.Fatal("previous_response_id should be stripped before upstream")
	}
	if p2.instructions != "be concise" {
		t.Fatalf("client instructions not restored: %v", p2.instructions)
	}
	if out["instructions"] == "" {
		t.Fatalf("expected Codex base instructions in top-level instructions, got %v", out["instructions"])
	}
	items, _ := out["input"].([]any)
	if len(items) != 4 {
		t.Fatalf("expected 4 reconstructed input items (developer restored instructions + turn1 user + turn1 assistant + turn2 user), got %d: %s", len(items), string(p2.body))
	}
	devMsg, _ := items[0].(map[string]any)
	if devMsg["role"] != "developer" {
		t.Fatalf("expected input[0] to be developer message with restored instructions, got %#v", devMsg)
	}

	// 3. Different gateway key cannot access key-a's previous_response_id -> explicit error.
	if _, err := h.prepareResponsesRequest(ctx, "key-b", []byte(`{"model":"gpt-6-luna","previous_response_id":"resp_turn1","input":"steal"}`)); !errors.Is(err, errPreviousResponseNotFound) {
		t.Fatalf("expected errPreviousResponseNotFound across keys, got %v", err)
	}

	// 4. Unknown previous_response_id -> explicit error (never silently dropped).
	if _, err := h.prepareResponsesRequest(ctx, "key-a", []byte(`{"model":"gpt-6-luna","previous_response_id":"resp_missing","input":"next"}`)); !errors.Is(err, errPreviousResponseNotFound) {
		t.Fatalf("expected errPreviousResponseNotFound, got %v", err)
	}

	// 5. Stateful conversation field -> explicit unsupported error.
	if _, err := h.prepareResponsesRequest(ctx, "key-a", []byte(`{"model":"gpt-6-luna","conversation":"conv_123","input":"next"}`)); !errors.Is(err, errConversationUnsupported) {
		t.Fatalf("expected errConversationUnsupported, got %v", err)
	}
}
