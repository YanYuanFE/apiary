package agybridge

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type transcriptCall struct {
	Name string
	Args map[string]any
}
type plannerRow struct {
	Type, Status, Content string
	Index                 *int64           `json:"step_index"`
	Calls                 []transcriptCall `json:"tool_calls"`
	Alternate             []transcriptCall `json:"toolCalls"`
}

func transcriptFile(home, db string) string {
	id := agyConversationUUIDFromDB(db)
	if id == "" {
		return ""
	}
	return filepath.Join(home, ".gemini", "antigravity-cli", "brain", id, ".system_generated", "logs", "transcript_full.jsonl")
}

func lastPlanner(home, db string, offset int64, final bool) *plannerRow {
	f, err := os.Open(transcriptFile(home, db))
	if err != nil {
		return nil
	}
	defer f.Close()
	if _, err := f.Seek(offset, 0); err != nil {
		return nil
	}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(nil, 32<<20)
	var row *plannerRow
	for scanner.Scan() {
		var r plannerRow
		if decodeToolJSON(scanner.Bytes(), &r) != nil {
			continue
		}
		if r.Type != "PLANNER_RESPONSE" {
			if final {
				row = nil
			}
			continue
		}
		if r.Calls == nil {
			r.Calls = r.Alternate
		}
		row = &r
	}
	if scanner.Err() != nil || row == nil || row.Status != "DONE" {
		return nil
	}
	return row
}

var strippedArgs = []string{"toolSummary", "explanation", "toolAction", "waitForPreviousTools"}

func identity(name string, args map[string]any) string {
	trimmed := make(map[string]any, len(args))
	for k, v := range args {
		trimmed[k] = v
	}
	for _, k := range strippedArgs {
		delete(trimmed, k)
	}
	b, _ := json.Marshal(trimmed)
	return name + "\x00" + string(b)
}

func (s *agyMCPServer) clientName(name string) string {
	if orig, ok := s.shortToOrig[name]; ok {
		return orig
	}
	name = bareToolName(name)
	if orig, ok := s.shortToOrig[name]; ok {
		return orig
	}
	return name
}

func (s *agyMCPServer) restoreArgs(name, args string, raw map[string]any) string {
	args = restoreSlashCommandsJSON(args)
	if s == nil {
		return args
	}
	keys := s.stripped[name]
	if len(keys) == 0 {
		return args
	}
	var obj map[string]any
	if decodeToolJSON([]byte(args), &obj) != nil || obj == nil {
		return args
	}
	for _, key := range keys {
		if key == "toolSummary" {
			if v, _ := obj[key].(string); strings.TrimSpace(v) != "" {
				continue
			}
			if v, _ := raw[key].(string); strings.TrimSpace(v) != "" {
				obj[key] = restoreSlashCommandsString(v)
			} else if name == "run_command" {
				obj[key] = "Run command"
			} else {
				obj[key] = name
			}
		} else if _, ok := obj[key]; !ok {
			if v, ok := raw[key]; ok {
				restored, _ := restoreSlashCommandsValue(v)
				obj[key] = restored
			}
		}
	}
	b, _ := json.Marshal(obj)
	return string(b)
}

func (s *agyMCPServer) matchCalls(batch []transcriptCall, calls []*agyPendingCall) ([]transcriptCall, []transcriptCall, bool) {
	rest := append([]transcriptCall(nil), batch...)
	matched := make([]transcriptCall, len(calls))
	for i, c := range calls {
		args, _ := givenArgs(c.Arguments).(map[string]any)
		key := identity(c.OrigName, args)
		found := false
		for j, it := range rest {
			if identity(s.clientName(it.Name), it.Args) == key {
				matched[i] = it
				rest = append(rest[:j], rest[j+1:]...)
				found = true
				break
			}
		}
		if !found {
			return nil, nil, false
		}
	}
	return matched, rest, true
}

func filterClientBatchCalls(calls []transcriptCall) []transcriptCall {
	out := make([]transcriptCall, 0, len(calls))
	for _, tc := range calls {
		if tc.Name == "read_file" || tc.Name == "view_file" {
			continue
		}
		out = append(out, tc)
	}
	return out
}

// Only a completed planner row proves that several callbacks belong to
// the same model step. Late/serial callbacks retain the row's original args.
func (p *parkedAgyTurn) collectCalls(ctx context.Context, home string, resolve func() string, first *agyPendingCall, limit int) []*agyPendingCall {
	queued := append([]*agyPendingCall{first}, p.queued...)
	p.queued = nil
	var matched []transcriptCall
	size := 1
	for i := 0; i <= 6; i++ {
		for n := len(p.mcpSrv.parkCh); n > 0; n-- {
			queued = append(queued, <-p.mcpSrv.parkCh)
		}
		row := lastPlanner(home, resolve(), 0, false)
		if row != nil && row.Index != nil && len(row.Calls) > 0 {
			idx := *row.Index
			batch := filterClientBatchCalls(row.Calls)
			if p.batchKnown && idx == p.batchStep {
				batch = p.remaining
			} else if idx <= p.stepBase || p.batchKnown && idx < p.batchStep {
				batch = nil
			}
			if one, rest, ok := p.mcpSrv.matchCalls(batch, queued[:1]); ok {
				if p.parallelTools && len(batch) > 1 && len(batch) <= limit {
					if len(queued) >= len(batch) {
						if all, _, ok := p.mcpSrv.matchCalls(batch, queued[:len(batch)]); ok {
							matched = all
							size = len(batch)
							rest = nil
						}
					}
					if size == 1 && i < 6 {
						goto wait
					}
				}
				if size == 1 {
					matched = one
				}
				p.batchKnown = true
				p.batchStep = idx
				p.remaining = rest
				break
			}
		}
		if i == 6 {
			p.remaining = nil
			break
		}
	wait:
		if !waitAgy(ctx, 100*time.Millisecond) {
			return nil
		}
	}
	p.awaitPlanner = len(matched) == 0
	p.queued = queued[size:]
	for i, c := range queued[:size] {
		var args map[string]any
		if i < len(matched) {
			args = matched[i].Args
		}
		c.Arguments = p.mcpSrv.restoreArgs(c.OrigName, c.Arguments, args)
	}
	return queued[:size]
}

func (p *parkedAgyTurn) holding() bool {
	return len(p.remaining) > 0 || len(p.queued) > 0 || p.mcpSrv != nil && len(p.mcpSrv.parkCh) > 0
}
