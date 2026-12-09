package claudebridge

import (
	"bytes"
	"image"
	"image/color"
	"image/draw"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"
	"strings"
)

const (
	claudeImageMaxDim = 2000
	// Anthropic's 5 MiB limit applies to Base64-encoded payloads (~3.75 MiB raw bytes, Magpie claude_images.go).
	claudeImageMaxRawBytes = (5 << 20) * 3 / 4
)

// normalizeClaudeImage downscales oversized PNG/JPEG/GIF images to <=2000px and <=3.75MiB raw
// (<=5MiB base64), compositing transparent images onto a white background before JPEG encoding
// so transparent PNGs never turn black.
func normalizeClaudeImage(raw []byte, mediaType string) ([]byte, string) {
	if len(raw) == 0 {
		return raw, mediaType
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil {
		return raw, mediaType
	}
	if cfg.Width <= claudeImageMaxDim && cfg.Height <= claudeImageMaxDim && len(raw) <= claudeImageMaxRawBytes {
		return raw, mediaType
	}
	src, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil {
		return raw, mediaType
	}
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	if w <= 0 || h <= 0 {
		return raw, mediaType
	}
	dstW, dstH := w, h
	if w > claudeImageMaxDim || h > claudeImageMaxDim {
		if w >= h {
			dstW = claudeImageMaxDim
			dstH = max(1, h*claudeImageMaxDim/w)
		} else {
			dstH = claudeImageMaxDim
			dstW = max(1, w*claudeImageMaxDim/h)
		}
	}
	dst := resizeOnWhite(src, dstW, dstH)
	for _, q := range []int{85, 72, 58} {
		var out bytes.Buffer
		if err := jpeg.Encode(&out, dst, &jpeg.Options{Quality: q}); err == nil {
			if out.Len() <= claudeImageMaxRawBytes || q == 58 {
				return out.Bytes(), "image/jpeg"
			}
		}
	}
	return raw, mediaType
}

// resizeOnWhite downscales src onto an opaque white RGBA canvas so transparent PNGs
// encode cleanly to JPEG without black backgrounds.
func resizeOnWhite(src image.Image, dstW, dstH int) *image.RGBA {
	sb := src.Bounds()
	sw, sh := sb.Dx(), sb.Dy()
	flat := image.NewRGBA(image.Rect(0, 0, sw, sh))
	draw.Draw(flat, flat.Bounds(), &image.Uniform{C: color.White}, image.Point{}, draw.Src)
	draw.Draw(flat, flat.Bounds(), src, sb.Min, draw.Over)

	dst := image.NewRGBA(image.Rect(0, 0, dstW, dstH))
	for y := 0; y < dstH; y++ {
		sy := (y * sh) / dstH
		for x := 0; x < dstW; x++ {
			sx := (x * sw) / dstW
			dst.SetRGBA(x, y, flat.RGBAAt(sx, sy))
		}
	}
	return dst
}

func turnHasPDF(turn CanonicalTurn) bool {
	for _, img := range turn.Images {
		if strings.EqualFold(strings.TrimSpace(img.MediaType), "application/pdf") {
			return true
		}
	}
	return false
}

// normalizeClaudeCLIModel appends [1m] for Claude 5 family models (Magpie claude_subscription.go:4122-4135)
// so both single-turn and multi-turn TUI sessions unlock the 1M context window from session start.
func normalizeClaudeCLIModel(model string, _ int) string {
	m := strings.TrimSpace(model)
	if m == "" || strings.Contains(m, "[1m]") {
		return m
	}
	low := strings.ToLower(m)
	if strings.HasPrefix(low, "claude-opus-5") || strings.HasPrefix(low, "claude-sonnet-5") || strings.HasPrefix(low, "claude-fable-5") {
		return m + "[1m]"
	}
	return m
}
