package agybridge

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
)

const (
	agyMB               = 1024 * 1024
	agyMaxImageBytes    = 10 * agyMB
	agyMaxVideoBytes    = 50 * agyMB
	agyPDFType          = "application/pdf"
	agyMaxPDFBytes      = 20 * agyMB
	agyMaxPDFCount      = 10
	agyPasteLines       = 20
	agyMediaSupportedTx = "agy's prompt attaches images (PNG, JPEG, GIF, WebP, BMP, TIFF, SVG) and videos (MP4, MOV, WebM, AVI) only"
	agyOlderPDFNote     = "[an earlier PDF, not attached again]"
	agyCurrentPDFNote   = "[an attached PDF, provided in the current message]"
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
		"pdf":  agyPDFType,
	}
	agyDataURLRe     = regexp.MustCompile(`(?s)^data:([^;,]*)((?:;[^;,]*)*),(.*)$`)
	agyPDFDataHeadRe = regexp.MustCompile(`(?i)^data:\s*application/pdf(?:\s*[;,]|$)`)
	agySchemeRe      = regexp.MustCompile(`(?i)^[a-z][a-z0-9+.-]*://`)
	agyShellQuoteRe  = regexp.MustCompile(`[\s'"\\]`)
	agyAttachedRe    = regexp.MustCompile(`📎\s*(\d+)\s+media attached`)
	agyPdfNameBadRe  = regexp.MustCompile("[\x00-\x1f\x7f\\[\\]\"'`\\\\]")
)

// agyMedia represents a validated inline image or video attachment extracted from a chat message.
type agyMedia struct {
	Type string // canonical MIME type from agyMediaTypes
	Data []byte
}

// agyPDF represents a validated inline PDF attachment staged under the turn workspace
// for Gemini models to inspect via scoped read_file (matching Magpie agy-tui 0.1.83).
type agyPDF struct {
	Type        string
	Hash        string
	Filename    string
	Data        []byte
	Placeholder string
}

func sanitizePdfName(name string) string {
	base := filepath.Base(strings.TrimSpace(name))
	if base == "" || base == "." || base == string(filepath.Separator) {
		return "document.pdf"
	}
	cleaned := agyPdfNameBadRe.ReplaceAllString(base, "")
	cleaned = strings.Join(strings.Fields(cleaned), " ")
	if cleaned == "" {
		return "document.pdf"
	}
	runes := []rune(cleaned)
	if len(runes) > 80 {
		cleaned = string(runes[:80])
	}
	return cleaned
}

func newPDFNonce() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func agyMediaStripParams(t string) string {
	if semi := strings.IndexByte(t, ';'); semi >= 0 {
		t = t[:semi]
	}
	return agyNormalizeMediaType(t)
}

// isPdfPart performs a lightweight metadata/header check without base64 decoding so PDFs in
// older turns degrade cleanly to agyOlderPDFNote and non-Gemini requests fail fast.
func isPdfPart(part map[string]any) bool {
	if part == nil {
		return false
	}
	typ, _ := part["type"].(string)
	if typ != "file" && typ != "input_file" {
		return false
	}
	f := part
	if typ != "input_file" {
		if inner, ok := part["file"].(map[string]any); ok {
			f = inner
		}
	}
	for _, k := range []string{"mediaType", "media_type", "mime_type"} {
		if s, ok := f[k].(string); ok && agyMediaStripParams(s) == agyPDFType {
			return true
		}
	}
	if fn, ok := f["filename"].(string); ok && agyTypeByFilename(fn) == agyPDFType {
		return true
	}
	for _, k := range []string{"file_data", "data", "file_url", "url"} {
		if s, ok := f[k].(string); ok && agyPDFDataHeadRe.MatchString(strings.TrimSpace(s)) {
			return true
		}
	}
	return false
}

// lastAssistantIndex returns the index of the last assistant message in msgs, or -1 if none.
func lastAssistantIndex(msgs []chatMessage) int {
	for i := len(msgs) - 1; i >= 0; i-- {
		if strings.EqualFold(strings.TrimSpace(msgs[i].Role), "assistant") {
			return i
		}
	}
	return -1
}

// hasCurrentPdf reports whether any user/tool message after the last assistant turn contains a PDF part.
func hasCurrentPdf(msgs []chatMessage) bool {
	cutoff, end := mediaBoundary(msgs)
	for i := max(0, cutoff); i < len(msgs); i++ {
		role := strings.ToLower(strings.TrimSpace(msgs[i].Role))
		if role != "user" && role != "tool" {
			continue
		}
		arr, ok := msgs[i].Content.([]any)
		if !ok {
			continue
		}
		for j, raw := range arr {
			if i == cutoff && j < end {
				continue
			}
			if item, ok := raw.(map[string]any); ok && isPdfPart(item) {
				return true
			}
		}
	}
	return false
}

func decodeAgyPDFPart(part map[string]any) (agyPDF, error) {
	f := part
	if part["type"] != "input_file" {
		if inner, ok := part["file"].(map[string]any); ok {
			f = inner
		}
	}
	var src string
	for _, k := range []string{"file_data", "data", "file_url", "url"} {
		if s, ok := f[k].(string); ok && s != "" {
			src = s
			break
		}
	}
	if src == "" {
		if _, hasID := f["file_id"]; hasID {
			return agyPDF{}, fmt.Errorf("agy-tui takes PDFs sent inline (base64 data: URL), not a file id")
		}
		return agyPDF{}, fmt.Errorf("the message has a PDF that can't be read")
	}
	var rawB64 string
	if strings.HasPrefix(src, "data:") {
		m := agyDataURLRe.FindStringSubmatch(src)
		if len(m) != 4 || !strings.HasSuffix(strings.ToLower(m[2]), ";base64") {
			return agyPDF{}, fmt.Errorf("agy-tui takes PDFs sent inline (base64 data: URL), not a link to one")
		}
		rawB64 = m[3]
	} else if agySchemeRe.MatchString(src) {
		return agyPDF{}, fmt.Errorf("agy-tui takes PDFs sent inline (base64 data: URL), not a link to one")
	} else {
		rawB64 = src
	}
	clean := strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r == ' ' || r == '\t' {
			return -1
		}
		return r
	}, rawB64)
	data, err := base64.StdEncoding.DecodeString(clean)
	if err != nil {
		data, err = base64.RawStdEncoding.DecodeString(clean)
	}
	if err != nil {
		return agyPDF{}, fmt.Errorf("the message has a PDF that can't be read")
	}
	if len(data) == 0 {
		return agyPDF{}, fmt.Errorf("the message has an empty PDF")
	}
	if len(data) > agyMaxPDFBytes {
		mb := (len(data) + agyMB - 1) / agyMB
		return agyPDF{}, fmt.Errorf("a PDF is %d MB; agy attaches up to %d MB of one", mb, agyMaxPDFBytes/agyMB)
	}
	headLen := min(len(data), 1024)
	if len(data) < 5 || !bytes.Contains(data[:headLen], []byte("%PDF-")) {
		return agyPDF{}, fmt.Errorf("the message has a PDF that can't be read")
	}
	fn, _ := f["filename"].(string)
	sum := sha256.Sum256(data)
	return agyPDF{
		Type:     agyPDFType,
		Hash:     hex.EncodeToString(sum[:]),
		Filename: sanitizePdfName(fn),
		Data:     data,
	}, nil
}

// stagePdfs writes validated inline PDFs into attDir as <sha256>.pdf (atomic O_EXCL temp +
// rename, rejecting symlinks) and replaces placeholders in prompt literally with read_file cues.
func stagePdfs(attDir string, pdfs []agyPDF, prompt string) (string, error) {
	if len(pdfs) == 0 {
		return prompt, nil
	}
	if err := os.MkdirAll(attDir, 0o700); err != nil {
		return "", err
	}
	info, err := os.Lstat(attDir)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return "", fmt.Errorf("invalid PDF attachment directory")
	}
	realDir, err := filepath.EvalSymlinks(attDir)
	if err != nil {
		return "", err
	}
	var prepended []string
	out := prompt
	for _, pdf := range pdfs {
		target := filepath.Join(realDir, pdf.Hash+".pdf")
		if st, err := os.Lstat(target); err == nil {
			if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
				return "", fmt.Errorf("unexpected non-regular file at staged PDF path")
			}
			if sys, ok := st.Sys().(*syscall.Stat_t); ok && sys.Nlink != 1 {
				return "", fmt.Errorf("unexpected hard-linked file at staged PDF path")
			}
		} else if !os.IsNotExist(err) {
			return "", err
		} else {
			tmpPath := filepath.Join(realDir, fmt.Sprintf(".pdf-%s-%s.tmp", pdf.Hash[:12], newPDFNonce()))
			f, err := os.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
			if err != nil {
				return "", err
			}
			_, werr := f.Write(pdf.Data)
			cerr := f.Close()
			if werr != nil || cerr != nil {
				_ = os.Remove(tmpPath)
				if werr != nil {
					return "", werr
				}
				return "", cerr
			}
			if err := os.Rename(tmpPath, target); err != nil {
				_ = os.Remove(tmpPath)
				return "", err
			}
		}
		note := fmt.Sprintf("[The user attached a PDF (%s): %s. Read it with read_file before answering.]", pdf.Filename, target)
		if pdf.Placeholder != "" && strings.Contains(out, pdf.Placeholder) {
			out = strings.ReplaceAll(out, pdf.Placeholder, note)
		} else {
			prepended = append(prepended, note)
		}
	}
	if len(prepended) > 0 {
		prefix := strings.Join(prepended, "\n")
		if strings.TrimSpace(out) != "" {
			out = prefix + "\n\n" + out
		} else {
			out = prefix
		}
	}
	return out, nil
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
	mimeType = agyMediaStripParams(mimeType)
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
	mimeType = agyMediaStripParams(mimeType)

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
	return extractMsgPartsWithPDF(content, media, nil, false, false)
}

// extractMsgPartsWithPDF extracts text, inline images/videos, and optionally inline PDFs.
// When dropOlderPDF is true, PDF parts degrade to agyOlderPDFNote without base64 decoding.
// When disallowPDF is true (e.g. system/developer role), any PDF part returns an error.
func extractMsgPartsWithPDF(content any, media *[]agyMedia, pdfs *[]agyPDF, dropOlderPDF, disallowPDF bool) (string, error) {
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
				if isPdfPart(item) {
					if disallowPDF {
						return "", fmt.Errorf("PDF attachments are not supported in system or developer messages")
					}
					if dropOlderPDF {
						parts = append(parts, agyOlderPDFNote)
						continue
					}
					if pdfs != nil {
						pdf, err := decodeAgyPDFPart(item)
						if err != nil {
							return "", err
						}
						if len(*pdfs) >= agyMaxPDFCount {
							return "", fmt.Errorf("the message has more than %d PDFs", agyMaxPDFCount)
						}
						pdf.Placeholder = fmt.Sprintf("__APIARY_PDF_%s_%d__", newPDFNonce(), len(*pdfs))
						*pdfs = append(*pdfs, pdf)
						parts = append(parts, pdf.Placeholder)
						continue
					}
				}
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

const compactionSummaryPrefix = "Another language model started to solve this problem and produced a summary of its thinking process."

// Parts before this boundary are history. Codex may keep only user
// messages before its summary, including parts in the summary message.
func mediaBoundary(msgs []chatMessage) (int, int) {
	last := lastAssistantIndex(msgs)
	summary := func(text string) bool { return strings.HasPrefix(strings.TrimSpace(text), compactionSummaryPrefix) }
	for i := len(msgs) - 1; i > last; i-- {
		if !strings.EqualFold(msgs[i].Role, "user") {
			continue
		}
		if s, ok := msgs[i].Content.(string); ok && summary(s) {
			return i, 0
		}
		parts, _ := msgs[i].Content.([]any)
		for j := len(parts) - 1; j >= 0; j-- {
			p, _ := parts[j].(map[string]any)
			s, _ := p["text"].(string)
			if (p["type"] == "text" || p["type"] == "input_text") && summary(s) {
				return i, j
			}
		}
	}
	if last < 0 {
		return -1, 0
	}
	parts, _ := msgs[last].Content.([]any)
	return last, len(parts)
}

// Keep a contiguous suffix of at most three prior attachments and 4 MiB.
// Do not modify the input used for session matching or stage an older PDF.
func budgetMedia(msgs []chatMessage) []chatMessage {
	last, end := mediaBoundary(msgs)
	if last < 0 {
		return msgs
	}
	out := append([]chatMessage(nil), msgs...)
	count, size := 0, 0
	full := false
	for i := last; i >= 0; i-- {
		parts, _ := msgs[i].Content.([]any)
		n := len(parts)
		if i == last {
			n = min(n, end)
		}
		if n == 0 {
			continue
		}
		copyParts := append([]any(nil), parts...)
		out[i].Content = copyParts
		for j := n - 1; j >= 0; j-- {
			p, _ := parts[j].(map[string]any)
			typ, _ := p["type"].(string)
			var note string
			switch typ {
			case "file", "input_file":
				if isPdfPart(p) {
					if msgs[i].Role == "system" || msgs[i].Role == "developer" {
						continue
					}
					note = agyOlderPDFNote
				}
			case "image", "image_url", "input_image", "video_url", "input_video":
			default:
				continue
			}
			if note == "" {
				kind := "image"
				if strings.Contains(typ, "video") {
					kind = "video"
				}
				if !full {
					var media []agyMedia
					_, err := extractMsgParts([]any{p}, &media)
					if err != nil || len(media) != 1 {
						continue
					}
					kind = agyMediaKind(media[0].Type)
					size += len(media[0].Data)
					count++
					if count <= 3 && size <= 4*agyMB {
						continue
					}
					full = true
				}
				note = "[an earlier " + kind + ", not attached again]"
			}
			copyParts[j] = map[string]any{"type": "text", "text": note}
		}
	}
	return out
}
