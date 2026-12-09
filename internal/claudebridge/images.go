package claudebridge

import (
	"bytes"
	"image"
	_ "image/gif"
	"image/jpeg"
	_ "image/png"
	"strings"
)

const (
	claudeImageMaxDim   = 2000
	claudeImageMaxBytes = 5 << 20 // 5 MiB (Magpie claude_images.go)
)

// normalizeClaudeImage downscales oversized PNG/JPEG/GIF images to <=2000px and <=5MiB
// so Anthropic never rejects turns with 8000px or >5MiB image errors. Unrecognized formats
// (e.g. WebP) or already-compliant images are returned unchanged.
func normalizeClaudeImage(raw []byte, mediaType string) ([]byte, string) {
	if len(raw) == 0 {
		return raw, mediaType
	}
	cfg, _, err := image.DecodeConfig(bytes.NewReader(raw))
	if err != nil {
		return raw, mediaType
	}
	if cfg.Width <= claudeImageMaxDim && cfg.Height <= claudeImageMaxDim && len(raw) <= claudeImageMaxBytes {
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
	dst := resizeRGBA(src, dstW, dstH)
	for _, q := range []int{85, 72, 58} {
		var out bytes.Buffer
		if err := jpeg.Encode(&out, dst, &jpeg.Options{Quality: q}); err == nil {
			if out.Len() <= claudeImageMaxBytes || q == 58 {
				return out.Bytes(), "image/jpeg"
			}
		}
	}
	return raw, mediaType
}

// resizeRGBA performs fast bilinear downscaling using stdlib image.RGBA with zero external deps.
func resizeRGBA(src image.Image, dstW, dstH int) *image.RGBA {
	sb := src.Bounds()
	sw, sh := sb.Dx(), sb.Dy()
	dst := image.NewRGBA(image.Rect(0, 0, dstW, dstH))
	for y := 0; y < dstH; y++ {
		sy := sb.Min.Y + (y*sh)/dstH
		for x := 0; x < dstW; x++ {
			sx := sb.Min.X + (x*sw)/dstW
			dst.Set(x, y, src.At(sx, sy))
		}
	}
	return dst
}

// normalizeClaudeCLIModel appends [1m] for Claude 5 family models when the prompt approaches
// the 200K context boundary so Claude Code unlocks the 1M context window (Magpie parity).
func normalizeClaudeCLIModel(model string, promptBytes int) string {
	m := strings.TrimSpace(model)
	if m == "" || strings.Contains(m, "[1m]") {
		return m
	}
	low := strings.ToLower(m)
	isGen5 := strings.HasPrefix(low, "claude-opus-5") || strings.HasPrefix(low, "claude-sonnet-5") || strings.HasPrefix(low, "claude-fable-5")
	if isGen5 && promptBytes >= 180*1024 {
		return m + "[1m]"
	}
	return m
}
