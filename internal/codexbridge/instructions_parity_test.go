package codexbridge

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestPrepareResponsesInstructionsMagpieParity(t *testing.T) {
	const codexBase = "You are Codex, based on GPT-6.\nFollow all coding rules."

	newHandler := func() *WorkerHandler {
		h := NewWorkerHandler(Config{VolumeDir: t.TempDir()})
		h.modelsMu.Lock()
		h.modelsFetched = time.Now()
		h.basePrompts["gpt-6-luna"] = codexBase
		h.basePrompts["gpt-6.2-sol"] = codexBase
		h.modelsMu.Unlock()
		return h
	}

	ctx := context.Background()

	t.Run("non-6.2 empty instructions injects codex base", func(t *testing.T) {
		h := newHandler()
		body, _, _, err := h.prepareResponsesBody(ctx, []byte(`{"model":"gpt-6-luna","input":"hi","prompt_cache_options":{"mode":"explicit"},"enable_thinking":true,"thinking":{"type":"enabled"}}`))
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatal(err)
		}
		for _, dropped := range []string{"prompt_cache_options", "enable_thinking", "thinking"} {
			if _, exists := out[dropped]; exists {
				t.Fatalf("expected %s to be stripped", dropped)
			}
		}
		if out["instructions"] != codexBase {
			t.Fatalf("instructions = %q, want %q", out["instructions"], codexBase)
		}
		items, _ := out["input"].([]any)
		if len(items) != 1 {
			t.Fatalf("expected 1 input item, got %d", len(items))
		}
	})

	t.Run("non-6.2 custom client instructions moves own to developer and sets codex base", func(t *testing.T) {
		h := newHandler()
		body, _, _, err := h.prepareResponsesBody(ctx, []byte(`{"model":"gpt-6-luna","instructions":"Be super concise.","input":"hi"}`))
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatal(err)
		}
		if out["instructions"] != codexBase {
			t.Fatalf("instructions = %q, want %q", out["instructions"], codexBase)
		}
		items, _ := out["input"].([]any)
		if len(items) != 2 {
			t.Fatalf("expected 2 input items, got %d", len(items))
		}
		dev, _ := items[0].(map[string]any)
		if dev["role"] != "developer" {
			t.Fatalf("input[0].role = %v, want developer", dev["role"])
		}
		content, _ := dev["content"].([]any)
		part, _ := content[0].(map[string]any)
		if part["text"] != "Be super concise." {
			t.Fatalf("input[0] text = %q, want client instructions", part["text"])
		}
	})

	t.Run("non-6.2 client already sending codex instructions keeps own without duplicating", func(t *testing.T) {
		h := newHandler()
		clientCodex := "You are Codex, based on GPT-6.\nCustom client edition."
		raw, _ := json.Marshal(map[string]any{
			"model":        "gpt-6-luna",
			"instructions": clientCodex,
			"input":        "hi",
		})
		body, _, _, err := h.prepareResponsesBody(ctx, raw)
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatal(err)
		}
		if out["instructions"] != clientCodex {
			t.Fatalf("instructions = %q, want %q", out["instructions"], clientCodex)
		}
		items, _ := out["input"].([]any)
		if len(items) != 1 {
			t.Fatalf("expected 1 input item (no duplicate developer msg), got %d", len(items))
		}
	})

	t.Run("gpt-6.2 puts codex base and own instructions into input and deletes top-level instructions", func(t *testing.T) {
		h := newHandler()
		body, _, _, err := h.prepareResponsesBody(ctx, []byte(`{"model":"gpt-6.2-sol","instructions":"Be concise.","input":"hi"}`))
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatal(err)
		}
		if _, exists := out["instructions"]; exists {
			t.Fatalf("expected top-level instructions to be deleted on gpt-6.2, got %v", out["instructions"])
		}
		items, _ := out["input"].([]any)
		if len(items) != 3 {
			t.Fatalf("expected 3 input items (codex dev + client dev + user), got %d", len(items))
		}
		dev0, _ := items[0].(map[string]any)
		dev1, _ := items[1].(map[string]any)
		if dev0["role"] != "developer" || dev1["role"] != "developer" {
			t.Fatalf("expected first two items to be developer messages, got %#v, %#v", dev0, dev1)
		}
		p0, _ := dev0["content"].([]any)[0].(map[string]any)
		p1, _ := dev1["content"].([]any)[0].(map[string]any)
		if p0["text"] != codexBase {
			t.Fatalf("input[0] text = %q, want codex base", p0["text"])
		}
		if p1["text"] != "Be concise." {
			t.Fatalf("input[1] text = %q, want client instructions", p1["text"])
		}
	})

	t.Run("responses lite skips codex instructions injection", func(t *testing.T) {
		h := newHandler()
		body, _, _, err := h.prepareResponsesBody(ctx, []byte(`{
			"model":"gpt-6-luna",
			"reasoning":{"context":"all_turns"},
			"input":[{"type":"message","role":"developer","content":[{"type":"input_text","text":"lite prompt"}]},{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]}]
		}`))
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		if err := json.Unmarshal(body, &out); err != nil {
			t.Fatal(err)
		}
		if _, exists := out["instructions"]; exists {
			t.Fatalf("expected no instructions on responses lite turn, got %v", out["instructions"])
		}
		items, _ := out["input"].([]any)
		if len(items) != 2 {
			t.Fatalf("expected 2 input items unchanged, got %d", len(items))
		}
	})

	t.Run("instructionsAfterInput version matching", func(t *testing.T) {
		cases := map[string]bool{
			"gpt-6-luna":         false,
			"gpt-6.1-sol":        false,
			"gpt-6.2-sol":        true,
			"gpt-6.3-astra":      true,
			"openai/gpt-6.2-sol": true,
			"gpt-6.10":           true,
			"gpt-7":              true,
			"gpt-7-mini":         true,
			"gpt-5.4":            false,
			"o3-mini":            false,
		}
		for model, want := range cases {
			if got := instructionsAfterInput(model); got != want {
				t.Errorf("instructionsAfterInput(%q) = %v, want %v", model, got, want)
			}
		}
	})

	t.Run("conversationKey derives stable prompt_cache_key across turns", func(t *testing.T) {
		h := newHandler()
		body1, _, key1, err := h.prepareResponsesBody(ctx, []byte(`{
			"model":"gpt-6-luna",
			"instructions":"You are helpful.",
			"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}]
		}`))
		if err != nil {
			t.Fatal(err)
		}
		if key1 == "" || len(key1) != 36 {
			t.Fatalf("expected 36-char UUID cache key, got %q", key1)
		}
		var out1 map[string]any
		_ = json.Unmarshal(body1, &out1)
		if out1["prompt_cache_key"] != key1 {
			t.Fatalf("prompt_cache_key = %v, want %q", out1["prompt_cache_key"], key1)
		}

		// Turn 2 with same prefix + assistant reply + follow-up user message produces identical key.
		_, _, key2, err := h.prepareResponsesBody(ctx, []byte(`{
			"model":"gpt-6-luna",
			"instructions":"You are helpful.",
			"input":[
				{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]},
				{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hi"}]},
				{"type":"message","role":"user","content":[{"type":"input_text","text":"follow up"}]}
			]
		}`))
		if err != nil {
			t.Fatal(err)
		}
		if key2 != key1 {
			t.Fatalf("turn 2 cacheKey = %q, want %q", key2, key1)
		}

		// Explicit client prompt_cache_key is preserved untouched.
		_, _, key3, err := h.prepareResponsesBody(ctx, []byte(`{
			"model":"gpt-6-luna",
			"prompt_cache_key":"client-custom-key",
			"input":"hello"
		}`))
		if err != nil {
			t.Fatal(err)
		}
		if key3 != "client-custom-key" {
			t.Fatalf("explicit prompt_cache_key = %q, want client-custom-key", key3)
		}
	})

	t.Run("rawProbe skips defaultInstructions and applyCodexDefaults", func(t *testing.T) {
		h := newHandler()
		prep, err := h.prepareResponsesRequestWithOptions(ctx, "", []byte(`{
			"model":"gpt-6.3-astra",
			"instructions":"Reply with OK.",
			"reasoning":{"effort":"low"},
			"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"},{"type":"input_audio","audio_url":"data:audio/wav;base64,UklGR"}]}]
		}`), false, true)
		if err != nil {
			t.Fatal(err)
		}
		var out map[string]any
		if err := json.Unmarshal(prep.body, &out); err != nil {
			t.Fatal(err)
		}
		if out["instructions"] != "Reply with OK." {
			t.Fatalf("instructions = %v, want exact raw probe instructions", out["instructions"])
		}
		if _, hasText := out["text"]; hasText {
			t.Fatalf("rawProbe should not inject applyCodexDefaults text field: %v", out["text"])
		}
		if _, hasInc := out["include"]; hasInc {
			t.Fatalf("rawProbe should not inject applyCodexDefaults include field: %v", out["include"])
		}
		inputItems, _ := out["input"].([]any)
		if len(inputItems) != 1 {
			t.Fatalf("expected 1 input item without injected developer prompt, got %d: %v", len(inputItems), inputItems)
		}
		raw, _ := json.Marshal(inputItems)
		if !strings.Contains(string(raw), `"input_audio"`) {
			t.Fatalf("rawProbe dropped input_audio: %s", raw)
		}
	})

	t.Run("default HTTPClient has no 60s hard stream timeout", func(t *testing.T) {
		cfg := Config{}
		cfg.normalize()
		if cfg.HTTPClient.Timeout != 0 {
			t.Fatalf("expected default HTTPClient.Timeout == 0 for streaming, got %v", cfg.HTTPClient.Timeout)
		}
	})
}
