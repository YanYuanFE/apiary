package agybridge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	mcpOutputBudget = 10240
	imageFollows    = "[The image this tool returned is attached to the next message.]"
	outputFollows   = "[The output this tool returned is in the next message.]"
	continuesFrom   = "[continued from the previous message]\n"
)

type toolBlock struct {
	Text  string
	Image *agyMedia
}
type steerPart struct {
	text  string
	media []agyMedia
}

func resultBlocks(content any) ([]toolBlock, bool) {
	switch val := content.(type) {
	case string:
		return []toolBlock{{Text: val}}, true
	case nil:
		return []toolBlock{{}}, true
	case []any:
		var blocks []toolBlock
		for _, v := range val {
			part, _ := v.(map[string]any)
			switch part["type"] {
			case "text", "input_text", "output_text":
				text, _ := part["text"].(string)
				blocks = append(blocks, toolBlock{Text: text})
			case "image", "image_url", "input_image":
				var media []agyMedia
				if _, err := extractMsgParts([]any{v}, &media); err != nil || len(media) != 1 || agyMediaKind(media[0].Type) != "image" {
					return nil, false
				}
				blocks = append(blocks, toolBlock{Image: &media[0]})
			default:
				return nil, false
			}
		}
		return blocks, true
	default:
		b, err := json.Marshal(content)
		return []toolBlock{{Text: string(b)}}, err == nil
	}
}

func extractTrailingToolResults(req chatReq) []agyIncomingToolResult {
	end := len(req.Messages)
	for end > 0 && req.Messages[end-1].Role != "tool" {
		m := req.Messages[end-1]
		if len(m.ToolCalls) > 0 {
			return nil
		}
		switch m.Role {
		case "user", "system", "developer", "assistant":
		default:
			return nil
		}
		end--
	}
	start := end
	for start > 0 && req.Messages[start-1].Role == "tool" {
		start--
	}
	if start == end {
		return nil
	}
	var results []agyIncomingToolResult
	for i := start; i < end; i++ {
		m := req.Messages[i]
		if m.ToolCallID == "" {
			return nil
		}
		blocks, ok := resultBlocks(m.Content)
		for bi := range blocks {
			if blocks[bi].Image == nil && blocks[bi].Text != "" {
				blocks[bi].Text = cloakAgyUser(blocks[bi].Text)
			}
		}
		if i == end-1 {
			for _, note := range req.Messages[end:] {
				parts, valid := resultBlocks(note.Content)
				ok = ok && valid
				role := strings.ToLower(strings.TrimSpace(note.Role))
				for pi := range parts {
					if parts[pi].Image == nil && parts[pi].Text != "" {
						if role == "system" || role == "developer" {
							parts[pi].Text = cloakAgyOutgoing(parts[pi].Text)
						} else {
							parts[pi].Text = cloakAgyUser(parts[pi].Text)
						}
					}
				}
				blocks = append(blocks, toolBlock{Text: "[" + strings.ToUpper(note.Role[:1]) + note.Role[1:] + " message after the tool result]"})
				blocks = append(blocks, parts...)
			}
		}
		var texts []string
		for _, b := range blocks {
			if b.Image == nil {
				texts = append(texts, b.Text)
			}
		}
		results = append(results, agyIncomingToolResult{CallID: m.ToolCallID, Content: strings.Join(texts, "\n"), IsError: m.IsError, blocks: blocks, unsupported: !ok})
	}
	return results
}

func steerMessages(text string) []string {
	if len(text) <= maxPasteBytes {
		return []string{text}
	}
	pieces := chunkPromptText(text, maxPasteBytes-len(continuesFrom)-len(agySeedGoesOn))
	for i := range pieces {
		if i > 0 {
			pieces[i] = continuesFrom + pieces[i]
		}
		if i+1 < len(pieces) {
			pieces[i] += agySeedGoesOn
		}
	}
	return pieces
}

func combineSteers(parts []steerPart) steerPart {
	var out steerPart
	var lines []string
	sep := "\n"
	for _, part := range parts {
		out.media = append(out.media, part.media...)
		if part.text == "" {
			continue
		}
		lines = append(lines, part.text)
		if strings.Contains(part.text, "\n") {
			sep = "\n\n"
		}
	}
	out.text = strings.Join(lines, sep)
	return out
}

func splitResult(result agyIncomingToolResult, call *agyPendingCall, offset int) (agyToolResult, steerPart) {
	reply := agyToolResult{IsError: result.IsError}
	part := steerPart{}
	var text, marks []string
	for _, block := range result.blocks {
		if block.Image == nil {
			text = append(text, block.Text)
			reply.Blocks = append(reply.Blocks, block.Text)
			continue
		}
		part.media = append(part.media, *block.Image)
		marks = append(marks, fmt.Sprintf("[Image %d]", offset+len(part.media)))
		reply.Blocks = append(reply.Blocks, imageFollows)
	}
	if len(result.blocks) == 0 {
		reply.Blocks = []string{result.Content}
		text = reply.Blocks
	}
	// Go string lengths are UTF-8 bytes. agy joins text blocks with one LF.
	over := len(strings.Join(reply.Blocks, "\n")) > mcpOutputBudget
	if !over && len(marks) == 0 {
		return reply, part
	}
	part.text = fmt.Sprintf("[From the result of %s (tool call %s):]", call.OrigName, call.CallID)
	if len(marks) > 0 {
		part.text += " " + strings.Join(marks, " ")
	}
	if over {
		if body := strings.Join(text, "\n"); body != "" {
			part.text += "\n" + body
		}
		reply.Blocks = []string{outputFollows}
		if len(marks) > 0 {
			reply.Blocks = append(reply.Blocks, imageFollows)
		}
	}
	return reply, part
}

var sendingLine = regexp.MustCompile(`^⎿\s+Sending to agent\.\.\.$`)

func inputRules(lines []string) (int, int) {
	last := -1
	for i := len(lines) - 1; i >= 0; i-- {
		s := strings.TrimSpace(lines[i])
		if !strings.HasPrefix(s, "────") && !strings.HasPrefix(s, "━━━━") {
			continue
		}
		if last >= 0 {
			return i, last
		}
		last = i
	}
	if last >= 0 {
		return last, len(lines)
	}
	return len(lines), len(lines)
}

func queuedCount(screen string) int {
	lines := strings.Split(screen, "\n")
	end, _ := inputRules(lines)
	i := end - 1
	for i >= 0 {
		s := strings.TrimSpace(lines[i])
		if s != "" && s != "Press up to edit queued messages" {
			break
		}
		i--
	}
	if i < 0 || !sendingLine.MatchString(strings.TrimSpace(lines[i])) {
		return 0
	}
	count := 0
	for i--; i >= 0; i-- {
		s := strings.TrimSpace(lines[i])
		if strings.HasPrefix(s, "▸ ") {
			count++
			continue
		}
		if s == "" || strings.HasPrefix(s, "────") || strings.HasPrefix(s, "━━━━") || strings.Contains(s, "Working...") || strings.HasPrefix(s, "●") || strings.HasPrefix(s, "○") || !strings.HasPrefix(lines[i], "  ") {
			break
		}
	}
	return count
}
func promptHasInput(screen string) bool {
	lines := strings.Split(screen, "\n")
	start, end := inputRules(lines)
	if end == len(lines) {
		return false
	}
	for _, line := range lines[start+1 : end] {
		if after, ok := strings.CutPrefix(strings.TrimSpace(line), ">"); ok && strings.TrimSpace(after) != "" {
			return true
		}
	}
	return false
}

func (p *parkedAgyTurn) pendingAlive() bool {
	for _, call := range p.pendingOrder {
		select {
		case <-call.cancelled:
			return false
		default:
		}
	}
	return p.term == nil || p.term.alive.Load()
}

func (p *parkedAgyTurn) waitScreen(ctx context.Context, timeout time.Duration, match func(string) bool) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for ctx.Err() == nil && p.pendingAlive() {
		if match(p.screen()) {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return false
		case <-p.term.redraw:
		case <-time.After(50 * time.Millisecond):
		}
	}
	return false
}

// Interrupt a blocked PTY write as soon as the HTTP caller leaves.
func (p *parkedAgyTurn) writeInput(ctx context.Context, text string) bool {
	if ctx.Err() != nil || p.ptmx == nil || !p.pendingAlive() {
		return false
	}
	stop := context.AfterFunc(ctx, func() { _ = p.ptmx.Close() })
	defer stop()
	_, err := p.ptmx.WriteString(text)
	return err == nil
}

func (p *parkedAgyTurn) attach(ctx context.Context, media []agyMedia) bool {
	if len(media) == 0 {
		return true
	}
	files, err := writeAgyMedia(filepath.Join(p.workDir, fmt.Sprintf("attachments-%d", time.Now().UnixNano())), media)
	if err != nil {
		return false
	}
	for i, paste := range agyAttachmentPastes(files) {
		if !p.writeInput(ctx, paste) {
			return false
		}
		sent := min((i+1)*agyPasteLines, len(files))
		if !p.waitScreen(ctx, agyDuration("AGY_TUI_ATTACH_TIMEOUT_MS", 15*time.Second), func(s string) bool { return countAgyAttached(s) >= sent }) {
			return false
		}
	}
	return true
}

var (
	agyPathTokenRe  = regexp.MustCompile(`"[^"]*"|'[^']*'|(?:\\.|[^\s"'])+`)
	agyPathEscapeRe = regexp.MustCompile(`\\(.)`)
)

func agyTokenNamesFile(token, cwd string, exists func(string) bool) bool {
	f := token
	if len(f) >= 2 && ((f[0] == '"' && f[len(f)-1] == '"') || (f[0] == '\'' && f[len(f)-1] == '\'')) {
		f = f[1 : len(f)-1]
	} else {
		f = agyPathEscapeRe.ReplaceAllString(f, "$1")
	}
	if strings.HasPrefix(strings.ToLower(f), "file://") {
		u, err := url.Parse(f)
		if err != nil || !strings.EqualFold(u.Scheme, "file") || u.Path == "" {
			return false
		}
		f = u.Path
	}
	if f == "~" || strings.HasPrefix(f, "~/") {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			f = filepath.Join(home, strings.TrimPrefix(f, "~"))
		}
	}
	if f == "" {
		return false
	}
	target := f
	if !filepath.IsAbs(target) && cwd != "" {
		target = filepath.Join(cwd, target)
	}
	return exists(filepath.Clean(target))
}

// bracketedTextPastes mirrors Magpie agy-tui textPastes/bracketed:
// when every non-empty line in text resolves exclusively to existing host file path(s),
// agy 1.5.29+ intercepts a single bracketed paste as file attachment(s) and leaves the
// input box empty. Split into two bracketed pastes before the first path's final rune
// so agy inserts the literal text instead of attaching host files.
func bracketedTextPastes(text, cwd string) []string {
	return bracketedTextPastesWithExists(text, cwd, func(p string) bool {
		_, err := os.Stat(p)
		return err == nil
	})
}

func bracketedTextPastesWithExists(text, cwd string, exists func(string) bool) []string {
	one := []string{"\x1b[200~" + text + "\x1b[201~"}
	if text == "" {
		return one
	}
	firstPathEnd := func(line string) int {
		bare := strings.TrimSpace(line)
		if agyTokenNamesFile(bare, cwd, exists) {
			return strings.Index(line, bare) + len(bare)
		}
		locs := agyPathTokenRe.FindAllStringIndex(line, -1)
		if len(locs) == 0 || strings.TrimSpace(agyPathTokenRe.ReplaceAllString(line, "")) != "" {
			return -1
		}
		for _, loc := range locs {
			if !agyTokenNamesFile(line[loc[0]:loc[1]], cwd, exists) {
				return -1
			}
		}
		return locs[0][1]
	}
	lines := strings.Split(text, "\n")
	at := -1
	firstEnd := -1
	for i, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		end := firstPathEnd(line)
		if end < 0 {
			return one
		}
		if at < 0 {
			at = i
			firstEnd = end
		}
	}
	if at < 0 {
		return one
	}
	prefixLen := 0
	for i := 0; i < at; i++ {
		prefixLen += len(lines[i]) + 1
	}
	pathEnd := prefixLen + firstEnd
	_, lastSize := utf8.DecodeLastRuneInString(text[:pathEnd])
	cut := pathEnd - lastSize
	if cut <= 0 {
		_, firstSize := utf8.DecodeRuneInString(text)
		cut = firstSize
	}
	if cut <= 0 || cut >= len(text) {
		return one
	}
	return []string{
		"\x1b[200~" + text[:cut] + "\x1b[201~",
		"\x1b[200~" + text[cut:] + "\x1b[201~",
	}
}

func (p *parkedAgyTurn) writeTextPastes(ctx context.Context, text string) bool {
	pastes := bracketedTextPastes(text, p.workDir)
	for i, chunk := range pastes {
		if !p.writeInput(ctx, chunk) {
			return false
		}
		if i+1 < len(pastes) && !waitAgy(ctx, 20*time.Millisecond) {
			return false
		}
	}
	return true
}

func (p *parkedAgyTurn) steer(ctx context.Context, part steerPart) bool {
	if p.term == nil || strings.Contains(p.screen(), readyMarker) {
		return false
	}
	const keyWait = 5 * time.Second
	busy := func(s string) bool {
		return strings.Contains(s, busyMarker) && !strings.Contains(s, readyMarker) && queuedCount(s) == 0
	}
	if !p.waitScreen(ctx, keyWait, func(s string) bool { return busy(s) || strings.Contains(s, readyMarker) }) || !busy(p.screen()) || !p.attach(ctx, part.media) {
		return false
	}
	for i, piece := range steerMessages(cloakAgyUser(part.text)) {
		safe := sanitizePaste(defuseSlashCommands(piece))
		if safe == "" {
			safe = "."
		}
		if !p.writeTextPastes(ctx, safe) {
			return false
		}
		p.waitScreen(ctx, keyWait, promptHasInput)
		if !waitAgy(ctx, 300*time.Millisecond) || !p.writeInput(ctx, "\r") {
			return false
		}
		if !p.waitScreen(ctx, keyWait, func(s string) bool { return queuedCount(s) >= i+1 }) {
			return false
		}
	}
	return true
}

// Reserve the whole callback batch. Never release an MCP placeholder until
// the terminal acknowledged every piece, or a later serial call is pending.
func (p *parkedAgyTurn) deliver(ctx context.Context, home string, results []agyIncomingToolResult, ids map[string]string) bool {
	if !p.pendingAlive() || len(results) != len(p.pendingCalls) {
		return false
	}
	var calls []*agyPendingCall
	var replies []agyToolResult
	var parts []steerPart
	offset := 0
	for _, held := range p.held {
		offset += len(held.media)
	}
	for _, res := range results {
		c := p.pendingCalls[ids[res.CallID]]
		if c == nil || res.unsupported {
			return false
		}
		reply, part := splitResult(res, c, offset)
		calls = append(calls, c)
		replies = append(replies, reply)
		offset += len(part.media)
		if part.text != "" {
			parts = append(parts, part)
		}
	}
	// The SQLite writer may flush the planner only after the MCP callback.
	if p.dbPath == "" {
		p.dbPath = FindConversationDBForWorkspace(home, p.workDir, p.knownDBs)
	}
	if p.dbPath != "" {
		if p.awaitPlanner {
			if step, _ := ReadLiveReply(p.dbPath, p.stepBase); step != nil {
				p.awaitPlanner = false
			}
		}
		if idx, ok := LastStepIndex(p.dbPath); ok {
			p.stepBase = max(p.stepBase, idx)
			p.baseKnown = true
		}
		if idx, ok := LastGenMetaIndex(p.dbPath); ok {
			p.genMetaBase = max(p.genMetaBase, idx)
		}
		if row := lastPlanner(home, p.dbPath, 0, false); row != nil && len(row.Calls) > 0 && row.Index != nil {
			if *row.Index > p.stepBase {
				p.awaitPlanner = false
			}
			p.stepBase = max(p.stepBase, *row.Index)
		}
	}
	p.markStart(home)
	if len(parts) > 0 {
		p.held = append(p.held, combineSteers(parts))
	}
	if !p.holding() && len(p.held) > 0 {
		if !p.steer(ctx, combineSteers(p.held)) {
			return false
		}
		p.held = nil
	}
	if !p.pendingAlive() || ctx.Err() != nil {
		return false
	}
	for i, c := range calls {
		c.ResultCh <- replies[i]
	}
	p.pendingCalls = nil
	p.pendingOrder = nil
	return true
}
