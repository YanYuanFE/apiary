package claudebridge

import (
	"bytes"
	"encoding/base64"
	"image"
	"image/color"
	"image/png"
	"strings"
	"testing"
)

func TestNormalizeClaudeImageDownscalesOversizedPNG(t *testing.T) {
	img := image.NewRGBA(image.Rect(0, 0, 2400, 1200))
	img.Set(0, 0, color.RGBA{R: 255, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	out, mt := normalizeClaudeImage(buf.Bytes(), "image/png")
	if mt != "image/jpeg" {
		t.Fatalf("expected downscaled image/jpeg, got %q", mt)
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(out))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Width != 2000 || cfg.Height != 1000 {
		t.Fatalf("expected 2000x1000, got %dx%d", cfg.Width, cfg.Height)
	}
}

func TestNormalizeClaudeCLIModel1M(t *testing.T) {
	if got := normalizeClaudeCLIModel("claude-opus-5-5", 200*1024); got != "claude-opus-5-5[1m]" {
		t.Fatalf("expected [1m] suffix for large gen5 prompt, got %q", got)
	}
	if got := normalizeClaudeCLIModel("claude-opus-5-5", 10*1024); got != "claude-opus-5-5" {
		t.Fatalf("expected no [1m] suffix for small prompt, got %q", got)
	}
	if got := normalizeClaudeCLIModel("claude-sonnet-4-6", 250*1024); got != "claude-sonnet-4-6" {
		t.Fatalf("expected no [1m] suffix for gen4 model, got %q", got)
	}
}

func TestParseCanonicalTurnPhase4ParamsAndDocument(t *testing.T) {
	pdfB64 := base64.StdEncoding.EncodeToString([]byte("%PDF-1.4 sample"))
	raw := []byte(`{
		"model": "claude-opus-5-5",
		"thinking": {"type": "disabled"},
		"output_config": {"effort": "high", "format": {"type": "json_schema", "schema": {"type": "object"}}},
		"messages": [{
			"role": "user",
			"content": [
				{"type": "text", "text": "Summarize"},
				{"type": "document", "source": {"type": "text", "data": "Doc inline text"}},
				{"type": "document", "source": {"type": "base64", "media_type": "application/pdf", "data": "` + pdfB64 + `"}}
			]
		}]
	}`)
	turn := parseCanonicalTurn("/v1/messages", raw)
	if !turn.ThinkingDisabled {
		t.Fatalf("expected ThinkingDisabled=true")
	}
	if turn.Effort != "high" {
		t.Fatalf("expected Effort=high, got %q", turn.Effort)
	}
	if !strings.Contains(turn.Prompt, "Doc inline text") {
		t.Fatalf("expected inline document text in prompt, got %q", turn.Prompt)
	}
	if !strings.Contains(turn.Prompt, "json_schema") {
		t.Fatalf("expected JSON schema instruction in prompt, got %q", turn.Prompt)
	}
	if len(turn.Images) != 1 || turn.Images[0].MediaType != "application/pdf" {
		t.Fatalf("expected staged PDF attachment, got %+v", turn.Images)
	}
}
