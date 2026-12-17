package agybridge

import (
	"database/sql"
	"encoding/binary"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	_ "modernc.org/sqlite"
)

const (
	stepTypePlannerResponse = 15
	stepStatusStreaming     = 8
	stepStatusCompleted     = 3
)

// LiveStep represents the latest model response row read from agy's conversations/<id>.db.
type LiveStep struct {
	PayloadBytes        int
	StepIndex           int64
	Status              int
	Text                string
	Thinking            string
	InputTokens         int64
	OutputTokens        int64
	CacheCreationTokens int64
	CacheReadTokens     int64
	Done                bool
}

// ConversationsDir returns the directory where agy writes per-conversation SQLite WAL databases.
func ConversationsDir(homeDir string) string {
	return filepath.Join(homeDir, ".gemini", "antigravity-cli", "conversations")
}

// SnapshotConversationDBs returns the set of existing *.db paths before a new agy turn starts.
func SnapshotConversationDBs(homeDir string) map[string]bool {
	out := make(map[string]bool)
	entries, err := os.ReadDir(ConversationsDir(homeDir))
	if err != nil {
		return out
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".db") {
			out[filepath.Join(ConversationsDir(homeDir), e.Name())] = true
		}
	}
	return out
}

// ConversationDBPath returns the exact SQLite DB path for a known conversation ID.
func ConversationDBPath(homeDir, convID string) string {
	convID = strings.TrimSpace(convID)
	if convID == "" || strings.ContainsAny(convID, "/\\") || strings.Contains(convID, "..") {
		return ""
	}
	return filepath.Join(ConversationsDir(homeDir), convID+".db")
}

// ConversationWorkspace reads the workspace path bound to a conversation DB from
// trajectory_metadata_blob (id='main', protobuf field 7, aligned with opencode-agy-tui-auth live.mjs).
func ConversationWorkspace(dbPath string) string {
	if dbPath == "" {
		return ""
	}
	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=busy_timeout(2000)")
	if err != nil {
		return ""
	}
	defer db.Close()

	var data []byte
	if err := db.QueryRow(`SELECT data FROM trajectory_metadata_blob WHERE id = 'main'`).Scan(&data); err != nil || len(data) == 0 {
		return ""
	}
	for _, f := range parseProtoFields(data) {
		if f.num == 7 && f.wire == 2 && utf8.Valid(f.bytes) {
			raw := strings.TrimSpace(string(f.bytes))
			if strings.HasPrefix(raw, "file://") {
				if u, uerr := url.Parse(raw); uerr == nil && u.Path != "" {
					return filepath.Clean(u.Path)
				}
			}
			return filepath.Clean(raw)
		}
	}
	return ""
}

// EncodeTrajectoryMetadata builds a protobuf trajectory_metadata_blob payload containing
// the workspace file:// URI in field 7 (matching agy 1.5.20+).
func EncodeTrajectoryMetadata(workDir string) []byte {
	clean := filepath.Clean(workDir)
	uri := "file://" + clean
	return appendProtoBytes(nil, 7, []byte(uri))
}

// FindConversationDBForWorkspace scans conversations/*.db for a newly created DB (not in knownDBs)
// whose trajectory_metadata_blob workspace strictly matches workDir.
// Never falls back to guessing by mtime across concurrent turns.
func FindConversationDBForWorkspace(homeDir, workDir string, knownDBs map[string]bool) string {
	target := filepath.Clean(workDir)
	if target == "" || target == "." {
		return ""
	}
	if real, err := filepath.EvalSymlinks(target); err == nil {
		target = filepath.Clean(real)
	}
	entries, err := os.ReadDir(ConversationsDir(homeDir))
	if err != nil {
		return ""
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".db") {
			continue
		}
		p := filepath.Join(ConversationsDir(homeDir), e.Name())
		if knownDBs != nil && knownDBs[p] {
			continue
		}
		ws := ConversationWorkspace(p)
		if ws == "" {
			continue
		}
		if realWS, err := filepath.EvalSymlinks(ws); err == nil {
			ws = filepath.Clean(realWS)
		}
		if ws == target {
			return p
		}
	}
	return ""
}

// LastStepIndex returns the highest step idx currently committed in dbPath, or (-1, true)
// when the steps table is empty. Returns (0, false) if the DB exists but cannot be read yet.
func LastStepIndex(dbPath string) (int64, bool) {
	if dbPath == "" {
		return -1, false
	}
	if _, err := os.Stat(dbPath); err != nil {
		return -1, true
	}
	db, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro&_pragma=busy_timeout(2000)")
	if err != nil {
		return 0, false
	}
	defer db.Close()

	var maxIdx sql.NullInt64
	if err := db.QueryRow(`SELECT max(idx) FROM steps`).Scan(&maxIdx); err != nil {
		return 0, false
	}
	if !maxIdx.Valid {
		return -1, true
	}
	return maxIdx.Int64, true
}

// LastGenMetaIndex returns the current maximum idx in agy's gen_metadata table (-1 if empty).
// gen_metadata uses its own auto-incrementing index space separate from steps.idx.
func LastGenMetaIndex(dbPath string) (int64, bool) {
	if dbPath == "" {
		return -1, false
	}
	dsn := "file:" + dbPath + "?mode=ro&_pragma=busy_timeout(2000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return -1, false
	}
	defer db.Close()

	var maxIdx sql.NullInt64
	if err := db.QueryRow(`SELECT max(idx) FROM gen_metadata`).Scan(&maxIdx); err != nil {
		return -1, false
	}
	if !maxIdx.Valid {
		return -1, true
	}
	return maxIdx.Int64, true
}

// ReadLiveReply opens agy's conversation SQLite DB strictly read-only and extracts the latest
// PLANNER_RESPONSE (step_type=15) row strictly after minStepIndex.
func ReadLiveReply(dbPath string, minStepIndex int64) (*LiveStep, error) {
	return ReadLiveReplyWithCursors(dbPath, minStepIndex, -1)
}

// ReadLiveReplyWithCursors reads the latest PLANNER_RESPONSE after minStepIndex and extracts
// per-turn token usage using independent cursors for gen_metadata (newer agy) and steps.metadata.
// Text is decoded from protobuf field 20 -> subfield 1; thinking from field 20 -> subfield 3.
func ReadLiveReplyWithCursors(dbPath string, minStepIndex, minGenMetaIndex int64) (*LiveStep, error) {
	if dbPath == "" {
		return nil, nil
	}
	dsn := "file:" + dbPath + "?mode=ro&_pragma=busy_timeout(2000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	defer db.Close()

	hasMeta := true
	rows, err := db.Query(
		`SELECT idx, status, step_payload, metadata FROM steps WHERE step_type = ? AND idx > ? ORDER BY idx ASC`,
		stepTypePlannerResponse, minStepIndex,
	)
	if err != nil {
		hasMeta = false
		rows, err = db.Query(
			`SELECT idx, status, step_payload FROM steps WHERE step_type = ? AND idx > ? ORDER BY idx ASC`,
			stepTypePlannerResponse, minStepIndex,
		)
		if err != nil {
			return nil, err
		}
	}
	defer rows.Close()

	var (
		found                               bool
		lastIdx                             int64
		lastStatus                          int
		texts, thoughts                     []string
		payloadBytes                        int
		totalIn, totalOut, totalCC, totalCR int64
	)
	for rows.Next() {
		var idx int64
		var status int
		var payload, meta []byte
		if hasMeta {
			if err := rows.Scan(&idx, &status, &payload, &meta); err != nil {
				return nil, err
			}
		} else {
			if err := rows.Scan(&idx, &status, &payload); err != nil {
				return nil, err
			}
		}
		if found {
			thoughts = append(thoughts, "[agy turned the step above down before it reached the client; the model is trying again]")
		}
		found = true
		payloadBytes += len(payload)
		text, thinking := decodePlannerPayload(payload)
		if text != "" {
			texts = append(texts, text)
		}
		if thinking != "" {
			thoughts = append(thoughts, thinking)
		}
		lastIdx = idx
		lastStatus = status

		if len(meta) > 0 {
			inTok, outTok, ccTok, crTok := decodeStepUsage(meta)
			totalIn += inTok
			totalOut += outTok
			totalCC += ccTok
			totalCR += crTok
		}
	}
	if !found {
		return nil, nil
	}
	// Prefer newer agy's gen_metadata table (using its own independent cursor) over steps.metadata;
	// never mix both tables for the same turn since they record the same model calls.
	if gIn, gOut, gCC, gCR := readGenMetadataUsage(db, minGenMetaIndex); gIn > 0 || gOut > 0 || gCC > 0 || gCR > 0 {
		totalIn, totalOut, totalCC, totalCR = gIn, gOut, gCC, gCR
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return &LiveStep{
		StepIndex:           lastIdx,
		Status:              lastStatus,
		Text:                strings.Join(texts, "\n\n"),
		Thinking:            strings.Join(thoughts, "\n\n"),
		PayloadBytes:        payloadBytes,
		InputTokens:         totalIn,
		OutputTokens:        totalOut,
		CacheCreationTokens: totalCC,
		CacheReadTokens:     totalCR,
		Done:                lastStatus == stepStatusCompleted,
	}, nil
}

// decodePlannerPayload decodes agy's PLANNER_RESPONSE protobuf wire bytes:
//   - outer field 20 (length-delimited) -> inner field 1 (text), inner field 3 (thinking)
func decodePlannerPayload(raw []byte) (text string, thinking string) {
	if len(raw) == 0 {
		return "", ""
	}
	var textParts, thinkParts []string
	foundField20 := false

	for _, f := range parseProtoFields(raw) {
		if f.num == 20 && f.wire == 2 {
			foundField20 = true
			for _, sub := range parseProtoFields(f.bytes) {
				if sub.wire != 2 || !utf8.Valid(sub.bytes) {
					continue
				}
				switch sub.num {
				case 1:
					textParts = append(textParts, string(sub.bytes))
				case 3:
					thinkParts = append(thinkParts, string(sub.bytes))
				}
			}
		}
	}
	if foundField20 {
		return strings.Join(textParts, ""), strings.Join(thinkParts, "")
	}
	return "", ""
}

// readGenMetadataUsage extracts token usage from newer agy SQLite DBs (`gen_metadata` table)
// matching agy-tui/live.mjs: SELECT idx, data FROM gen_metadata WHERE idx > ? ORDER BY idx ASC,
// where usage lives at protobuf path field 1 (chat, wire 2) -> field 4 (usage, wire 2) -> 2/3/4/5.
func readGenMetadataUsage(db *sql.DB, minGenMetaIndex int64) (inTok, outTok, ccTok, crTok int64) {
	rows, err := db.Query(`SELECT data FROM gen_metadata WHERE idx > ? ORDER BY idx ASC`, minGenMetaIndex)
	if err != nil {
		return 0, 0, 0, 0
	}
	defer rows.Close()
	for rows.Next() {
		var blob []byte
		if err := rows.Scan(&blob); err != nil || len(blob) == 0 {
			continue
		}
		i, o, cc, cr := decodeGenerationUsage(blob)
		inTok += i
		outTok += o
		ccTok += cc
		crTok += cr
	}
	return inTok, outTok, ccTok, crTok
}

// decodeGenerationUsage decodes a gen_metadata.data protobuf blob:
// field 1 (chat, wire 2) -> field 4 (model_usage, wire 2) -> subfields 2/3/4/5.
func decodeGenerationUsage(data []byte) (inTok, outTok, ccTok, crTok int64) {
	if len(data) == 0 {
		return 0, 0, 0, 0
	}
	for _, f := range parseProtoFields(data) {
		if f.num != 1 || f.wire != 2 {
			continue
		}
		for _, sub := range parseProtoFields(f.bytes) {
			if sub.num == 4 && sub.wire == 2 {
				return decodeModelUsageFields(sub.bytes)
			}
		}
	}
	return 0, 0, 0, 0
}

func decodeModelUsageFields(raw []byte) (inTok, outTok, ccTok, crTok int64) {
	var cc4, cc6 int64
	for _, sub := range parseProtoFields(raw) {
		if sub.wire != 0 {
			continue
		}
		switch sub.num {
		case 2:
			inTok = int64(sub.varint)
		case 3:
			outTok = int64(sub.varint)
		case 4:
			cc4 = int64(sub.varint)
		case 5:
			crTok = int64(sub.varint)
		case 6:
			cc6 = int64(sub.varint)
		}
	}
	if cc4 > 0 {
		ccTok = cc4
	} else {
		ccTok = cc6
	}
	return inTok, outTok, ccTok, crTok
}

// decodeStepUsage extracts per-turn token counts from agy's steps.metadata protobuf
// (field 9 model_usage -> subfields 2: input, 3: output, 4: cache_creation [agy-tui 0.1.40],
// 5: cache_read, with fallback to subfield 6 if 4 is absent).
func decodeStepUsage(meta []byte) (inTok, outTok, ccTok, crTok int64) {
	if len(meta) == 0 {
		return 0, 0, 0, 0
	}
	for _, f := range parseProtoFields(meta) {
		if f.num == 9 && f.wire == 2 {
			return decodeModelUsageFields(f.bytes)
		}
	}
	return 0, 0, 0, 0
}

type protoField struct {
	num    uint64
	wire   uint64
	varint uint64
	bytes  []byte
}

func parseProtoFields(data []byte) []protoField {
	var out []protoField
	i := 0
	for i < len(data) {
		tag, n := binary.Uvarint(data[i:])
		if n <= 0 {
			break
		}
		i += n
		num := tag >> 3
		wire := tag & 0x7
		switch wire {
		case 0: // varint
			v, vn := binary.Uvarint(data[i:])
			if vn <= 0 {
				return out
			}
			out = append(out, protoField{num: num, wire: wire, varint: v})
			i += vn
		case 1: // 64-bit
			if i+8 > len(data) {
				return out
			}
			i += 8
		case 2: // length-delimited
			l, ln := binary.Uvarint(data[i:])
			if ln <= 0 || i+ln+int(l) > len(data) {
				return out
			}
			i += ln
			out = append(out, protoField{num: num, wire: wire, bytes: data[i : i+int(l)]})
			i += int(l)
		case 5: // 32-bit
			if i+4 > len(data) {
				return out
			}
			i += 4
		default:
			return out
		}
	}
	return out
}

// EncodePlannerPayload constructs a valid agy PLANNER_RESPONSE protobuf payload (field 20 -> 1/3).
func EncodePlannerPayload(text, thinking string) []byte {
	var inner []byte
	if text != "" {
		inner = appendProtoBytes(inner, 1, []byte(text))
	}
	if thinking != "" {
		inner = appendProtoBytes(inner, 3, []byte(thinking))
	}
	if len(inner) == 0 {
		return nil
	}
	return appendProtoBytes(nil, 20, inner)
}

func appendProtoBytes(dst []byte, fieldNum uint64, val []byte) []byte {
	dst = binary.AppendUvarint(dst, (fieldNum<<3)|2)
	dst = binary.AppendUvarint(dst, uint64(len(val)))
	return append(dst, val...)
}
