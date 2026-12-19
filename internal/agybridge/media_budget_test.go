package agybridge

import (
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestHistoryMediaBudget(t *testing.T) {
	const summary = "Another language model started to solve this problem and produced a summary of its thinking process."
	im := map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64,iVBORw0KGgo="}}
	var kept []any
	for range 17 {
		kept = append(kept, im)
	}
	compacted := append(kept, map[string]any{"type": "text", "text": "\n\n" + summary}, im)
	req := chatReq{Model: "gemini-4-neon", Messages: []chatMessage{{Role: "user", Content: compacted}}}
	txt, media, _, err := buildTranscriptPromptWithMediaAndPDF(req, true)
	if len(media) != 4 || strings.Count(txt, "an earlier image") != 14 || err != nil {
		t.Fatalf("compacted: images %d (want 4), notes %d (want 14); err=%v", len(media), strings.Count(txt, "an earlier image"), err)
	}
	req.Messages = []chatMessage{{Role: "user", Content: kept}, {Role: "assistant", Content: "saw"}, {Role: "user", Content: []any{im}}}
	txt, media, _, err = buildTranscriptPromptWithMediaAndPDF(req, true)
	if len(media) != 4 || strings.Count(txt, "an earlier image") != 14 || err != nil {
		t.Fatalf("ordinary: images %d (want 4), notes %d (want 14); err=%v", len(media), strings.Count(txt, "an earlier image"), err)
	}
	_, _, media, _, err = buildSeedStepsWithMediaAndPDF(req, 180000, true)
	if len(media) != 4 || err != nil {
		t.Fatal(len(media), err)
	}
}

func TestFailedUsageDoesNotRenew(t *testing.T) {
	home := t.TempDir()
	if err := os.MkdirAll(filepath.Dir(TokenFilePath(home)), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(TokenFilePath(home), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	fake := filepath.Join(home, "fake-agy")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\necho '{\"status\":\"SUCCESS\",\"windows\":[{\"pool\":\"Gemini\",\"used\":7}]}'\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	rep, err := FetchUsage(t.Context(), fake, home)
	if err == nil || rep != nil {
		t.Fatal(rep, err)
	}
}

func TestNoRouteKeepsAgyID(t *testing.T) {
	h := &WorkerHandler{modelsFetched: time.Now()}
	for _, model := range []string{"gemini-4-neon", "gemini-4-neon-max", "orchestrator", "claude-opus-5-5"} {
		if got := h.resolveModelForTurn(t.Context(), model, ""); got != model {
			t.Fatal(got)
		}
	}
}

func TestMediaBeforeSummaryIsNotCurrent(t *testing.T) {
	old := map[string]any{"type": "input_file", "filename": "bad.pdf", "file_data": "not base64"}
	large := map[string]any{"type": "input_image", "image_url": "data:image/png;base64," + base64.StdEncoding.EncodeToString(make([]byte, 4*agyMB+1))}
	req := chatReq{Messages: []chatMessage{{Role: "user", Content: []any{old, large, map[string]any{"type": "text", "text": compactionSummaryPrefix}}}}}
	text, media, pdfs, err := buildTranscriptPromptWithMediaAndPDF(req, true)
	if hasCurrentPdf(req.Messages) || len(media)+len(pdfs) != 0 || err != nil || !strings.Contains(text, "an earlier image") || !strings.Contains(text, agyOlderPDFNote) {
		t.Fatal(text, len(media), len(pdfs), err)
	}
}
