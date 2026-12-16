package agybridge

import (
	"encoding/base64"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

const (
	agyMB               = 1024 * 1024
	agyMaxImageBytes    = 10 * agyMB
	agyMaxVideoBytes    = 50 * agyMB
	agyPasteLines       = 20
	agyMediaSupportedTx = "agy's prompt attaches images (PNG, JPEG, GIF, WebP, BMP, TIFF, SVG) and videos (MP4, MOV, WebM, AVI) only"
)

var (
	agyMediaTypes = map[string]string{
		"image/png":       "png",
		"image/jpeg":      "jpg",
		"image/gif":       "gif",
		"image/webp":      "webp",
		"image/bmp":       "bmp",
		"image/tiff":      "tiff",
		"image/svg+xml":   "svg",
		"video/mp4":       "mp4",
		"video/quicktime": "mov",
		"video/webm":      "webm",
		"video/x-msvideo": "avi",
	}
	agySameType = map[string]string{
		"image/jpg":     "image/jpeg",
		"image/tif":     "image/tiff",
		"video/avi":     "video/x-msvideo",
		"video/msvideo": "video/x-msvideo",
		"video/mov":     "video/quicktime",
	}
	agyExtToType = map[string]string{
		"png":  "image/png",
		"jpg":  "image/jpeg",
		"jpeg": "image/jpeg",
		"gif":  "image/gif",
		"webp": "image/webp",
		"bmp":  "image/bmp",
		"tif":  "image/tiff",
		"tiff": "image/tiff",
		"svg":  "image/svg+xml",
		"mp4":  "video/mp4",
		"mov":  "video/quicktime",
		"webm": "video/webm",
		"avi":  "video/x-msvideo",
	}
	agyDataURLRe    = regexp.MustCompile(`(?s)^data:([^;,]*)((?:;[^;,]*)*),(.*)$`)
	agySchemeRe     = regexp.MustCompile(`(?i)^[a-z][a-z0-9+.-]*://`)
	agyShellQuoteRe = regexp.MustCompile(`[\s'"\\]`)
	agyAttachedRe   = regexp.MustCompile(`📎\s*(\d+)\s+media attached`)
)

// agyMedia represents a validated inline image or video attachment extracted from a chat message.
type agyMedia struct {
	Type string // canonical MIME type from agyMediaTypes
	Data []byte
}

func agyMediaKind(mimeType string) string {
	if strings.HasPrefix(mimeType, "video/") {
		return "video"
	}
	return "image"
}

func agyMaxMediaBytes(mimeType string) int {
	if strings.HasPrefix(mimeType, "video/") {
		return agyMaxVideoBytes
	}
	return agyMaxImageBytes
}

func agyMediaNamed(mimeType string) string {
	t := strings.ToLower(strings.TrimSpace(mimeType))
	switch {
	case t == "":
		return "a file of no type"
	case t == "application/pdf":
		return "a PDF"
	case strings.HasPrefix(t, "audio/"):
		return fmt.Sprintf("audio (%s)", t)
	case strings.HasPrefix(t, "image/"):
		return fmt.Sprintf("an image of type %s", t)
	case strings.HasPrefix(t, "video/"):
		return fmt.Sprintf("a video of type %s", t)
	default:
		return fmt.Sprintf("a file of type %s", t)
	}
}

func agyNormalizeMediaType(t string) string {
	t = strings.ToLower(strings.TrimSpace(t))
	if mapped, ok := agySameType[t]; ok {
		return mapped
	}
	return t
}

func agyTypeByFilename(name string) string {
	ext := strings.ToLower(strings.TrimPrefix(filepath.Ext(strings.TrimSpace(name)), "."))
	return agyExtToType[ext]
}

// decodeAgyMediaURL parses a data: URL into an agyMedia payload, enforcing agy's
// supported MIME types and size limits (10 MB image / 50 MB video), matching Magpie mediaOf.
func decodeAgyMediaURL(rawURL, fallbackType string) (agyMedia, error) {
	m := agyDataURLRe.FindStringSubmatch(rawURL)
	if len(m) != 4 {
		return agyMedia{}, fmt.Errorf("agy-tui takes images and videos sent inline (a data: URL), not a link to one")
	}
	mimeType := strings.TrimSpace(m[1])
	if mimeType == "" {
		mimeType = strings.TrimSpace(fallbackType)
	}
	mimeType = agyNormalizeMediaType(mimeType)
	if _, ok := agyMediaTypes[mimeType]; !ok {
		return agyMedia{}, fmt.Errorf("%s; the message has %s", agyMediaSupportedTx, agyMediaNamed(mimeType))
	}

	isBase64 := strings.HasSuffix(strings.ToLower(m[2]), ";base64")
	var data []byte
	var err error
	if isBase64 {
		clean := strings.Map(func(r rune) rune {
			if r == '\r' || r == '\n' || r == ' ' || r == '\t' {
				return -1
			}
			return r
		}, m[3])
		data, err = base64.StdEncoding.DecodeString(clean)
		if err != nil {
			data, err = base64.RawStdEncoding.DecodeString(clean)
		}
	} else {
		var unescaped string
		unescaped, err = url.QueryUnescape(m[3])
		if err == nil {
			data = []byte(unescaped)
		}
	}
	kind := agyMediaKind(mimeType)
	article := "an image"
	if kind == "video" {
		article = "a video"
	}
	if err != nil {
		return agyMedia{}, fmt.Errorf("the message has %s that can't be read", article)
	}
	if len(data) == 0 {
		return agyMedia{}, fmt.Errorf("the message has an empty %s", kind)
	}
	limit := agyMaxMediaBytes(mimeType)
	if len(data) > limit {
		mb := (len(data) + agyMB - 1) / agyMB
		return agyMedia{}, fmt.Errorf("%s is %d MB; agy attaches up to %d MB of one", article, mb, limit/agyMB)
	}
	return agyMedia{Type: mimeType, Data: data}, nil
}

func decodeAgyFilePart(part map[string]any) (agyMedia, error) {
	f := part
	if part["type"] != "input_file" {
		if inner, ok := part["file"].(map[string]any); ok {
			f = inner
		}
	}
	var mimeType string
	for _, k := range []string{"mediaType", "media_type", "mime_type"} {
		if s, ok := f[k].(string); ok && strings.TrimSpace(s) != "" {
			mimeType = s
			break
		}
	}
	if mimeType == "" {
		if fn, ok := f["filename"].(string); ok {
			mimeType = agyTypeByFilename(fn)
		}
	}
	mimeType = agyNormalizeMediaType(mimeType)

	var src string
	for _, k := range []string{"file_data", "data", "file_url", "url"} {
		if s, ok := f[k].(string); ok && s != "" {
			src = s
			break
		}
	}
	if src == "" {
		if _, hasID := f["file_id"]; hasID {
			return agyMedia{}, fmt.Errorf("%s; the message has a file by its id", agyMediaSupportedTx)
		}
		return agyMedia{}, fmt.Errorf("%s; the message has %s", agyMediaSupportedTx, agyMediaNamed(mimeType))
	}
	if strings.HasPrefix(src, "data:") {
		return decodeAgyMediaURL(src, mimeType)
	}
	if agySchemeRe.MatchString(src) {
		if _, ok := agyMediaTypes[mimeType]; !ok {
			return agyMedia{}, fmt.Errorf("%s; the message has %s", agyMediaSupportedTx, agyMediaNamed(mimeType))
		}
		return decodeAgyMediaURL(src, mimeType)
	}
	return decodeAgyMediaURL(fmt.Sprintf("data:%s;base64,%s", mimeType, src), mimeType)
}

// extractMsgParts extracts text and inline image/video media from an OpenAI message content
// field, inserting `[Image N]` / `[Video N]` placeholders in place (matching Magpie partsOf).
func extractMsgParts(content any, media *[]agyMedia) (string, error) {
	switch c := content.(type) {
	case string:
		return c, nil
	case []any:
		var parts []string
		addMedia := func(m agyMedia) {
			*media = append(*media, m)
			kind := agyMediaKind(m.Type)
			count := 0
			for _, x := range *media {
				if agyMediaKind(x.Type) == kind {
					count++
				}
			}
			label := "Image"
			if kind == "video" {
				label = "Video"
			}
			parts = append(parts, fmt.Sprintf("[%s %d]", label, count))
		}
		for _, raw := range c {
			item, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			typ, _ := item["type"].(string)
			switch typ {
			case "", "text", "input_text", "output_text":
				if t, ok := item["text"].(string); ok {
					parts = append(parts, t)
				}
			case "image":
				mime, _ := item["mimeType"].(string)
				data, _ := item["data"].(string)
				img, err := decodeAgyMediaURL("data:"+mime+";base64,"+data, "")
				if err != nil {
					return "", err
				}
				addMedia(img)
			case "image_url", "input_image":
				var rawURL string
				switch iv := item["image_url"].(type) {
				case string:
					rawURL = iv
				case map[string]any:
					rawURL, _ = iv["url"].(string)
				}
				if rawURL == "" {
					rawURL, _ = item["url"].(string)
				}
				m, err := decodeAgyMediaURL(rawURL, "")
				if err != nil {
					return "", err
				}
				addMedia(m)
			case "video_url", "input_video":
				var rawURL string
				switch vv := item["video_url"].(type) {
				case string:
					rawURL = vv
				case map[string]any:
					rawURL, _ = vv["url"].(string)
				}
				if rawURL == "" {
					rawURL, _ = item["url"].(string)
				}
				m, err := decodeAgyMediaURL(rawURL, "")
				if err != nil {
					return "", err
				}
				addMedia(m)
			case "file", "input_file":
				m, err := decodeAgyFilePart(item)
				if err != nil {
					return "", err
				}
				addMedia(m)
			case "input_audio", "audio":
				return "", fmt.Errorf("%s; the message has audio", agyMediaSupportedTx)
			default:
				return "", fmt.Errorf("%s; the message has a %s part", agyMediaSupportedTx, typ)
			}
		}
		return strings.Join(parts, "\n"), nil
	default:
		return "", nil
	}
}

// writeAgyMedia writes inline images/videos into dir as image-1.png, video-1.mp4, etc.
func writeAgyMedia(dir string, media []agyMedia) ([]string, error) {
	if len(media) == 0 {
		return nil, nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	counts := map[string]int{}
	files := make([]string, 0, len(media))
	for _, m := range media {
		kind := agyMediaKind(m.Type)
		counts[kind]++
		ext := agyMediaTypes[m.Type]
		if ext == "" {
			ext = "bin"
		}
		file := filepath.Join(dir, fmt.Sprintf("%s-%d.%s", kind, counts[kind], ext))
		if err := os.WriteFile(file, m.Data, 0o600); err != nil {
			return nil, err
		}
		files = append(files, file)
	}
	return files, nil
}

func agyPastedPaths(files []string) string {
	quoted := make([]string, 0, len(files))
	for _, f := range files {
		if !agyShellQuoteRe.MatchString(f) {
			quoted = append(quoted, f)
		} else {
			quoted = append(quoted, "'"+strings.ReplaceAll(f, "'", `'\''`)+"'")
		}
	}
	return strings.Join(quoted, "\n")
}

// agyAttachmentPastes splits file paths into bracketed pastes of at most agyPasteLines (20)
// paths each so agy does not fold a long paste into a non-attaching text placeholder.
func agyAttachmentPastes(files []string) []string {
	if len(files) == 0 {
		return nil
	}
	var out []string
	for i := 0; i < len(files); i += agyPasteLines {
		end := i + agyPasteLines
		if end > len(files) {
			end = len(files)
		}
		out = append(out, "\x1b[200~"+agyPastedPaths(files[i:end])+"\x1b[201~")
	}
	return out
}

// countAgyAttached returns the latest attached media count shown by agy ("📎 N media attached").
func countAgyAttached(rawScreen string) int {
	clean := stripAgyANSI(rawScreen)
	matches := agyAttachedRe.FindAllStringSubmatch(clean, -1)
	if len(matches) == 0 {
		return 0
	}
	n, _ := strconv.Atoi(matches[len(matches)-1][1])
	return n
}
