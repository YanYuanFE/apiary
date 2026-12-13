package agybridge

import (
	"database/sql"
	"encoding/binary"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"
)

const (
	agySeedUserStep  = 14
	agySeedModelStep = 15
	agySeedDone      = 3
	agySeedGoesOn    = "\n\n[continued in the next message]"
)

const agySeedSchema = `CREATE TABLE trajectory_meta (trajectory_id text,cascade_id text,trajectory_type integer,source integer,PRIMARY KEY (trajectory_id));
CREATE TABLE steps (idx integer,step_type integer NOT NULL DEFAULT 0,status integer NOT NULL DEFAULT 0,has_subtrajectory numeric NOT NULL DEFAULT false,metadata blob,error_details blob,permissions blob,task_details blob,render_info blob,step_payload blob,step_format integer NOT NULL DEFAULT 0,PRIMARY KEY (idx));
CREATE INDEX idx_steps_status ON steps(status);
CREATE INDEX idx_steps_step_type ON steps(step_type);
CREATE TABLE gen_metadata (idx integer,data blob,size integer NOT NULL DEFAULT 0,PRIMARY KEY (idx));
CREATE TABLE executor_metadata (idx integer,data blob,PRIMARY KEY (idx));
CREATE TABLE parent_references (idx integer,data blob,PRIMARY KEY (idx));
CREATE TABLE trajectory_metadata_blob (id text DEFAULT "main",data blob,PRIMARY KEY (id));
CREATE TABLE battle_mode_infos (idx integer,data blob,PRIMARY KEY (idx));`

type agySeedStep struct {
	Role string // "user" or "model"
	Text string
}

// pbField is a minimal protobuf field for encoding agy's conversation steps,
// matching Magpie agy-tui's seed.mjs.
type pbField struct {
	num int
	val any // int, int64, uint64, string, []byte, or []pbField; nil is skipped
}

func pbEncode(fields []pbField) []byte {
	var out []byte
	var tmp [binary.MaxVarintLen64]byte
	appendVarint := func(v uint64) {
		n := binary.PutUvarint(tmp[:], v)
		out = append(out, tmp[:n]...)
	}
	for _, f := range fields {
		if f.val == nil {
			continue
		}
		switch v := f.val.(type) {
		case int:
			appendVarint(uint64(f.num<<3) | 0)
			appendVarint(uint64(v))
		case int64:
			appendVarint(uint64(f.num<<3) | 0)
			appendVarint(uint64(v))
		case uint64:
			appendVarint(uint64(f.num<<3) | 0)
			appendVarint(v)
		case string:
			b := []byte(v)
			appendVarint(uint64(f.num<<3) | 2)
			appendVarint(uint64(len(b)))
			out = append(out, b...)
		case []byte:
			appendVarint(uint64(f.num<<3) | 2)
			appendVarint(uint64(len(v)))
			out = append(out, v...)
		case []pbField:
			b := pbEncode(v)
			appendVarint(uint64(f.num<<3) | 2)
			appendVarint(uint64(len(b)))
			out = append(out, b...)
		}
	}
	return out
}

func pbTimestamp(ms int64) []pbField {
	return []pbField{
		{1, ms / 1000},
		{2, (ms % 1000) * 1_000_000},
	}
}

// chunkPromptText splits text into UTF-8-safe pieces of at most maxBytes bytes,
// preferring a newline break within the last 20% of each chunk (matching Magpie seed.mjs).
func chunkPromptText(text string, maxBytes int) []string {
	if maxBytes <= 0 || len(text) <= maxBytes {
		return []string{text}
	}
	b := []byte(text)
	var out []string
	at := 0
	for len(b)-at > maxBytes {
		end := at + maxBytes
		// Do not split in the middle of a UTF-8 rune.
		for end > at && !utf8.RuneStart(b[end]) {
			end--
		}
		if end == at {
			// Single rune larger than maxBytes; advance by one full rune.
			_, size := utf8.DecodeRune(b[at:])
			if size <= 0 {
				size = 1
			}
			end = at + size
		} else {
			minNL := at + int(float64(maxBytes)*0.8)
			if nl := strings.LastIndexByte(string(b[at:end]), '\n'); nl >= 0 && at+nl >= minNL {
				end = at + nl + 1
			}
		}
		out = append(out, string(b[at:end]))
		at = end
	}
	if at < len(b) {
		out = append(out, string(b[at:]))
	}
	return out
}

// buildSeedSteps converts an OpenAI chat request into agy conversation steps + a final
// prompt chunk guaranteed to fit within budget bytes, extracting any inline image/video
// attachments in order (matching Magpie index.mjs seedSteps).
func buildSeedSteps(req chatReq, budget int) (steps []agySeedStep, finalPrompt string, ok bool) {
	steps, finalPrompt, _, err := buildSeedStepsWithMedia(req, budget)
	return steps, finalPrompt, err == nil && len(steps) > 0
}

func buildSeedStepsWithMedia(req chatReq, budget int) (steps []agySeedStep, finalPrompt string, media []agyMedia, err error) {
	if len(req.Messages) == 0 {
		return nil, "", nil, nil
	}
	var systemParts []string
	var groups []agySeedStep
	addGroup := func(role, text string) {
		text = strings.TrimSpace(text)
		if text == "" {
			return
		}
		if n := len(groups); n > 0 && groups[n-1].Role == role {
			groups[n-1].Text += "\n\n" + text
			return
		}
		groups = append(groups, agySeedStep{Role: role, Text: text})
	}

	for _, m := range req.Messages {
		partText, perr := extractMsgParts(m.Content, &media)
		if perr != nil {
			return nil, "", nil, perr
		}
		text := strings.TrimSpace(partText)
		switch strings.ToLower(strings.TrimSpace(m.Role)) {
		case "system", "developer":
			if text != "" {
				systemParts = append(systemParts, text)
			}
		case "user":
			addGroup("user", text)
		case "assistant":
			if text != "" {
				addGroup("model", text)
			}
		case "tool":
			if text != "" {
				label := "Tool result"
				if strings.TrimSpace(m.ToolCallID) != "" {
					label = fmt.Sprintf("Tool result (%s)", strings.TrimSpace(m.ToolCallID))
				}
				addGroup("user", label+": "+text)
			}
		default:
			if text != "" {
				addGroup("user", text)
			}
		}
	}
	if len(groups) == 0 {
		return nil, "", media, nil
	}
	if groups[len(groups)-1].Role != "user" {
		// Ensure the final typed prompt is a user turn.
		groups = append(groups, agySeedStep{Role: "user", Text: "Please continue."})
	}
	if len(systemParts) > 0 {
		inst := strings.Join(systemParts, "\n\n")
		if groups[0].Role == "user" {
			groups[0].Text = inst + "\n\n" + groups[0].Text
		} else {
			groups = append([]agySeedStep{{Role: "user", Text: inst}}, groups...)
		}
	}

	chunkMax := budget - len(agySeedGoesOn)
	if chunkMax < 4096 {
		chunkMax = 4096
	}
	splitUser := func(text string) []string {
		parts := chunkPromptText(text, chunkMax)
		for i := 0; i < len(parts)-1; i++ {
			parts[i] += agySeedGoesOn
		}
		return parts
	}

	newest := groups[len(groups)-1]
	earlier := groups[:len(groups)-1]
	for _, g := range earlier {
		if g.Role == "model" {
			steps = append(steps, g)
		} else {
			for _, part := range splitUser(g.Text) {
				steps = append(steps, agySeedStep{Role: "user", Text: part})
			}
		}
	}
	typed := splitUser(newest.Text)
	finalPrompt = typed[len(typed)-1]
	for _, part := range typed[:len(typed)-1] {
		steps = append(steps, agySeedStep{Role: "user", Text: part})
	}
	return steps, finalPrompt, media, nil
}

func agyWorkspaceURI(dir string) string {
	u := url.URL{Scheme: "file", Path: dir}
	return u.String()
}

// WriteSeededConversation writes steps directly into agy's SQLite WAL store under homeDir
// so `agy --conversation <id>` resumes the full multi-turn or >180KB prompt natively
// without hitting the single-paste PTY limit (matching Magpie seed.mjs writeConversation).
func WriteSeededConversation(homeDir, workDir string, steps []agySeedStep) (string, error) {
	if len(steps) == 0 {
		return "", fmt.Errorf("no steps to seed")
	}
	acDir := filepath.Join(homeDir, ".gemini", "antigravity-cli")
	convDir := filepath.Join(acDir, "conversations")
	convID := uuid.NewString()
	trajID := uuid.NewString()
	brainDir := filepath.Join(acDir, "brain", convID)
	dbFile := filepath.Join(convDir, convID+".db")

	cleanupOnErr := func() {
		_ = os.RemoveAll(brainDir)
		for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
			_ = os.Remove(dbFile + suffix)
		}
	}

	if err := os.MkdirAll(convDir, 0o700); err != nil {
		return "", err
	}
	if err := os.MkdirAll(brainDir, 0o700); err != nil {
		return "", err
	}

	db, err := sql.Open("sqlite", dbFile)
	if err != nil {
		cleanupOnErr()
		return "", err
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	if _, err := db.Exec(`PRAGMA page_size=32768; PRAGMA journal_mode=WAL; PRAGMA user_version=1;`); err != nil {
		cleanupOnErr()
		return "", err
	}
	if _, err := db.Exec(agySeedSchema); err != nil {
		cleanupOnErr()
		return "", err
	}

	tx, err := db.Begin()
	if err != nil {
		cleanupOnErr()
		return "", err
	}
	if _, err := tx.Exec(`INSERT INTO trajectory_meta VALUES (?, ?, 4, 17)`, trajID, convID); err != nil {
		_ = tx.Rollback()
		cleanupOnErr()
		return "", err
	}

	nowMs := time.Now().UnixMilli()
	ws := workDir
	if strings.TrimSpace(ws) == "" {
		ws = homeDir
	}
	uri := agyWorkspaceURI(ws)
	metaBlob := pbEncode([]pbField{
		{1, []pbField{{1, uri}, {3, ""}}},
		{2, pbTimestamp(nowMs)},
		{3, uuid.NewString()},
		{6, convID},
		{7, uri},
		{25, 1},
	})
	if _, err := tx.Exec(`INSERT INTO trajectory_metadata_blob (id, data) VALUES ('main', ?)`, metaBlob); err != nil {
		_ = tx.Rollback()
		cleanupOnErr()
		return "", err
	}

	turn := -1
	for idx, s := range steps {
		isUser := s.Role == "user"
		if isUser && (idx == 0 || steps[idx-1].Role != "user") {
			turn++
		}
		atMs := nowMs - int64(len(steps)-idx)*1000
		roleCode := 2
		if isUser {
			roleCode = 4
		}
		var idxVal any
		if idx > 0 {
			idxVal = idx
		}
		var turnVal any
		if turn > 0 {
			turnVal = turn
		}
		meta := []pbField{
			{1, pbTimestamp(atMs)},
			{3, roleCode},
			{12, uuid.NewString()},
			{20, []pbField{{1, trajID}, {2, idxVal}, {3, turnVal}, {4, convID}}},
			{35, strings.ReplaceAll(uuid.NewString(), "-", "")},
		}
		var body pbField
		stepType := agySeedModelStep
		if isUser {
			stepType = agySeedUserStep
			body = pbField{19, []pbField{{2, s.Text}, {3, []pbField{{1, s.Text}}}, {4, ""}}}
		} else {
			body = pbField{20, []pbField{{1, s.Text}, {8, s.Text}}}
		}
		metaBytes := pbEncode(meta)
		payloadBytes := pbEncode([]pbField{
			{1, stepType},
			{4, agySeedDone},
			{5, meta},
			body,
		})
		if _, err := tx.Exec(
			`INSERT INTO steps (idx, step_type, status, metadata, step_payload) VALUES (?, ?, ?, ?, ?)`,
			idx, stepType, agySeedDone, metaBytes, payloadBytes,
		); err != nil {
			_ = tx.Rollback()
			cleanupOnErr()
			return "", err
		}
	}

	if err := tx.Commit(); err != nil {
		cleanupOnErr()
		return "", err
	}
	if err := db.Close(); err != nil {
		cleanupOnErr()
		return "", err
	}
	closed = true
	return convID, nil
}

// agyExperimentsReady checks agy's new log files for experiment refresh completion
// (matching Magpie seed.mjs experimented) so AGENTS.md/MCP/hooks are loaded before pasting.
func agyExperimentsReady(homeDir, workDir string, logsBefore map[string]bool) bool {
	logDir := filepath.Join(homeDir, ".gemini", "antigravity-cli", "log")
	entries, err := os.ReadDir(logDir)
	if err != nil {
		return false
	}
	base := filepath.Base(workDir)
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") || logsBefore[name] {
			continue
		}
		data, err := os.ReadFile(filepath.Join(logDir, name))
		if err != nil {
			continue
		}
		text := string(data)
		if !strings.Contains(text, base) {
			continue
		}
		if strings.Contains(text, "Experiments refreshed after login") || strings.Contains(text, "Failed to refresh experiments") {
			return true
		}
	}
	return false
}

func readAgyTurnLogs(homeDir, workDir string, logsBefore map[string]bool) string {
	logDir := filepath.Join(homeDir, ".gemini", "antigravity-cli", "log")
	entries, err := os.ReadDir(logDir)
	if err != nil {
		return ""
	}
	base := filepath.Base(workDir)
	var b strings.Builder
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") || logsBefore[name] {
			continue
		}
		data, err := os.ReadFile(filepath.Join(logDir, name))
		if err != nil {
			continue
		}
		text := string(data)
		if base != "" && !strings.Contains(text, base) {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(text)
	}
	return b.String()
}

// detectAgyLogRefusal scans newly created agy log files for this turn's workDir to catch
// fatal startup refusals (e.g. PERMISSION_DENIED #3501 / verification required / auth expired)
// that agy writes to cli.log even when the TUI screen stays on a blank/loading frame.
func detectAgyLogRefusal(homeDir, workDir string, logsBefore map[string]bool) *agyScreenError {
	text := readAgyTurnLogs(homeDir, workDir, logsBefore)
	if text == "" {
		return nil
	}
	if se := detectAgyStartupRefusal(text); se != nil {
		return guardAgyAuthFailure(se, homeDir, text, "")
	}
	return nil
}

func snapshotAgyLogs(homeDir string) map[string]bool {
	out := make(map[string]bool)
	entries, err := os.ReadDir(filepath.Join(homeDir, ".gemini", "antigravity-cli", "log"))
	if err != nil {
		return out
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".log") {
			out[e.Name()] = true
		}
	}
	return out
}

// snapshotAgyLogOffsets records the current file sizes of newly created agy log files
// belonging to workDir right before a turn executes, so repeated-429 detection on reused
// terminals only inspects bytes written by the current turn.
func snapshotAgyLogOffsets(homeDir, workDir string, logsBefore map[string]bool) map[string]int64 {
	logDir := filepath.Join(homeDir, ".gemini", "antigravity-cli", "log")
	entries, err := os.ReadDir(logDir)
	if err != nil {
		return nil
	}
	base := filepath.Base(workDir)
	offsets := make(map[string]int64)
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") || logsBefore[name] {
			continue
		}
		fullPath := filepath.Join(logDir, name)
		data, err := os.ReadFile(fullPath)
		if err != nil {
			continue
		}
		if base != "" && !strings.Contains(string(data), base) {
			continue
		}
		offsets[name] = int64(len(data))
	}
	return offsets
}

// detectAgyTurnLogRateLimit inspects bytes appended to this turn's agy cli.log since
// startOffsets and returns a 429 error once agy enters multi-attempt 429 backoff.
func detectAgyTurnLogRateLimit(homeDir, workDir string, logsBefore map[string]bool, startOffsets map[string]int64) *agyScreenError {
	logDir := filepath.Join(homeDir, ".gemini", "antigravity-cli", "log")
	entries, err := os.ReadDir(logDir)
	if err != nil {
		return nil
	}
	base := filepath.Base(workDir)
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") || logsBefore[name] {
			continue
		}
		fullPath := filepath.Join(logDir, name)
		data, err := os.ReadFile(fullPath)
		if err != nil {
			continue
		}
		if base != "" && !strings.Contains(string(data), base) {
			continue
		}
		offset := startOffsets[name]
		if offset < 0 || int(offset) >= len(data) {
			continue
		}
		if se := detectAgyRetryRateLimit(string(data[offset:])); se != nil {
			return se
		}
	}
	return nil
}

// forgetAgyConversation removes a temporary/failed conversation's SQLite files and brain
// folder so abandoned sessions do not accumulate on disk (matching Magpie index.mjs forget).
func forgetAgyConversation(homeDir, convID string) {
	id := strings.TrimSpace(convID)
	if id == "" || strings.ContainsAny(id, "/\\") || strings.Contains(id, "..") {
		return
	}
	acDir := filepath.Join(homeDir, ".gemini", "antigravity-cli")
	_ = os.RemoveAll(filepath.Join(acDir, "brain", id))
	base := filepath.Join(acDir, "conversations", id+".db")
	for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
		_ = os.Remove(base + suffix)
	}
}
