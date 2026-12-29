package agybridge

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// Each terminal remembers the logs that predate it and the owners of new
// files. A concurrent turn can be writing a large log in the same home.
type agyLogs struct {
	before map[string]bool
	mu     sync.Mutex
	seen   map[[2]string]*logScan
}

type logScan struct {
	owner    string
	size     int64
	checked  int64
	expState string // "", "failed", "ready"
}

func logDir(home string) string {
	return filepath.Join(home, ".gemini", "antigravity-cli", "log")
}

func snapshotAgyLogs(home string) *agyLogs {
	s := &agyLogs{before: make(map[string]bool)}
	files, _ := os.ReadDir(logDir(home))
	for _, f := range files {
		if strings.HasSuffix(f.Name(), ".log") {
			s.before[f.Name()] = true
		}
	}
	return s
}

var logWorkspace = regexp.MustCompile(`workspaceDirs=\[([^\]\n]+)\]`)

func logOwner(head string, base string) string {
	if m := logWorkspace.FindStringSubmatch(head); m != nil {
		return filepath.Base(strings.ReplaceAll(m[1], "\\", "/"))
	}
	// Older builds print just the cwd at startup.
	for line := range strings.SplitSeq(head, "\n") {
		line = strings.TrimSpace(line)
		if line == base || strings.HasPrefix(line, "cwd=") && filepath.Base(line[4:]) == base {
			return base
		}
	}
	return ""
}

func logRange(path string, from, to int64) string {
	if from >= to {
		return ""
	}
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	b, _ := io.ReadAll(io.NewSectionReader(f, from, to-from))
	return string(b)
}

// Remember incomplete headers only until more bytes are written.
func (s *agyLogs) each(home, work string, visit func(string, string, *logScan)) {
	if s == nil {
		s = &agyLogs{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen == nil {
		s.seen = make(map[[2]string]*logScan)
	}
	dir := logDir(home)
	files, _ := os.ReadDir(dir)
	base := filepath.Base(work)
	for _, f := range files {
		name := f.Name()
		if !strings.HasSuffix(name, ".log") || s.before[name] || !f.Type().IsRegular() {
			continue
		}
		key := [2]string{work, name}
		e := s.seen[key]
		if e != nil && e.owner != "" && e.owner != base {
			continue
		}
		info, err := f.Info()
		if err != nil {
			continue
		}
		size := info.Size()
		if e == nil || size < e.size {
			e = &logScan{size: -1}
			s.seen[key] = e
		}
		path := filepath.Join(dir, name)
		if work != "" && e.owner == "" {
			if size == e.size {
				continue
			}
			head := min(size, 64<<10)
			e.owner = logOwner(logRange(path, 0, head), base)
			if e.owner == "" && size > head {
				const maxTailScan = 256 << 10
				start := max(int64(0), e.size-1024)
				if e.size < 0 || size-start > maxTailScan {
					start = max(head-1024, size-maxTailScan)
				}
				e.owner = logOwner(logRange(path, start, size), base)
			}
		} else if work == "" {
			e.owner = base
		}
		e.size = size
		if e.owner == base {
			visit(name, path, e)
		}
	}
}

var (
	agyExperimentsReadyLineRe  = regexp.MustCompile(`(?m)^[IWEF](?:\d{4}\s+\d{2}:\d{2}:\d{2}\.\d+\s+\d+\s+[^\]\n]+\]\s*|\s+)Experiments refreshed after login\b`)
	agyExperimentsFailedLineRe = regexp.MustCompile(`(?m)^[IWEF](?:\d{4}\s+\d{2}:\d{2}:\d{2}\.\d+\s+\d+\s+[^\]\n]+\]\s*|\s+)Failed to refresh experiments\b`)
)

func scanAgyExperimentsText(text string) string {
	if agyExperimentsReadyLineRe.MatchString(text) {
		return "ready"
	}
	if agyExperimentsFailedLineRe.MatchString(text) {
		return "failed"
	}
	return ""
}

// agyExperimentsState returns agy's experiment-fetch outcome in work's log:
// "ready" once agy logged "Experiments refreshed after login" (even after an earlier failure),
// "failed" when it logged "Failed to refresh experiments" without recovering, or "" while pending
// (matching agy-tui 0.1.106 experimentsState).
// Advances e.checked only past complete newline-terminated lines so split writes of arbitrarily
// long log lines can never lose a match across polling ticks.
func agyExperimentsState(home, work string, logs *agyLogs) string {
	state := ""
	logs.each(home, work, func(_, path string, e *logScan) {
		if e.expState == "ready" {
			state = "ready"
			return
		}
		if e.checked < e.size {
			text := logRange(path, e.checked, e.size)
			if nl := strings.LastIndexByte(text, '\n'); nl >= 0 {
				e.checked += int64(nl + 1)
			}
			switch scanAgyExperimentsText(text) {
			case "ready":
				e.expState = "ready"
			case "failed":
				e.expState = "failed"
			}
		}
		if e.expState == "ready" {
			state = "ready"
		} else if e.expState == "failed" && state != "ready" {
			state = "failed"
		}
	})
	return state
}

func agyExperimentsReady(home, work string, logs *agyLogs) bool {
	return agyExperimentsState(home, work, logs) != ""
}

func snapshotAgyLogOffsets(home, work string, logs *agyLogs) map[string]int64 {
	offsets := make(map[string]int64)
	logs.each(home, work, func(name, _ string, e *logScan) { offsets[name] = e.size })
	return offsets
}

func readAgyLogDelta(home, work string, logs *agyLogs, offsets map[string]int64) string {
	var out strings.Builder
	logs.each(home, work, func(name, path string, e *logScan) {
		start := offsets[name]
		if start > e.size {
			start = 0
		}
		text := logRange(path, max(start, e.size-256<<10), e.size)
		if text != "" {
			if out.Len() > 0 {
				out.WriteByte('\n')
			}
			out.WriteString(text)
		}
	})
	return out.String()
}

func readAgyTurnLogs(home, work string, logs *agyLogs) string {
	return readAgyLogDelta(home, work, logs, nil)
}

func detectAgyLogRefusal(home, work string, logs *agyLogs) *agyScreenError {
	text := readAgyTurnLogs(home, work, logs)
	if se := detectAgyStartupRefusal(text); se != nil {
		return guardAgyAuthFailure(se, home, text, "")
	}
	return nil
}

func detectAgyTurnLogRateLimit(home, work string, logs *agyLogs, offsets map[string]int64) *agyScreenError {
	return detectAgyRetryRateLimit(readAgyLogDelta(home, work, logs, offsets), false)
}

// agyConversationResumed inspects this terminal's log for whether agy accepted or ignored
// `--conversation <convID>` (matching Magpie seed.mjs resumed).
func agyConversationResumed(home, work, convID string, logs *agyLogs) (known bool, resumed bool) {
	if convID == "" {
		return false, false
	}
	text := readAgyTurnLogs(home, work, logs)
	if !strings.Contains(text, convID) {
		return false, false
	}
	if strings.Contains(text, "Conversation "+convID+" not found") {
		return true, false
	}
	if strings.Contains(text, "Resuming conversation "+convID) {
		return true, true
	}
	return false, false
}

// waitAgyConversationResumed briefly polls the terminal log after startup so a slightly
// delayed "Conversation <id> not found" / "Resuming conversation <id>" line is observed
// before pasting an incremental prompt. Returns immediately when already logged.
func waitAgyConversationResumed(ctx context.Context, home, work, convID string, logs *agyLogs, exited <-chan error, timeout time.Duration) (known bool, resumed bool) {
	if convID == "" {
		return false, false
	}
	if known, resumed = agyConversationResumed(home, work, convID, logs); known {
		return true, resumed
	}
	if timeout <= 0 {
		return false, false
	}
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return agyConversationResumed(home, work, convID, logs)
		case <-exited:
			return agyConversationResumed(home, work, convID, logs)
		case <-ticker.C:
			if known, resumed = agyConversationResumed(home, work, convID, logs); known {
				return true, resumed
			}
		}
	}
	return agyConversationResumed(home, work, convID, logs)
}
