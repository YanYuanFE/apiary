package agybridge

import (
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
)

// Each terminal remembers the logs that predate it and the owners of new
// files. A concurrent turn can be writing a large log in the same home.
type agyLogs struct {
	before map[string]bool
	mu     sync.Mutex
	seen   map[[2]string]*logScan
}

type logScan struct {
	owner   string
	size    int64
	checked int64
	ready   bool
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

func agyExperimentsReady(home, work string, logs *agyLogs) bool {
	ready := false
	logs.each(home, work, func(_, path string, e *logScan) {
		if !e.ready && e.checked < e.size {
			text := logRange(path, max(0, e.checked-64), e.size)
			e.ready = strings.Contains(text, "Experiments refreshed after login") || strings.Contains(text, "Failed to refresh experiments")
			e.checked = e.size
		}
		ready = ready || e.ready
	})
	return ready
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
