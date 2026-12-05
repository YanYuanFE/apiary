package claudebridge

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	roomReserveMiB         = 256
	roomPerProcMiB         = 128
	roomFallbackProcesses  = 6 // matches a 1024 MiB Hive Pod: (1024 - 256) / 128 = 6
	rssMinBudgetBytes      = 384 << 20
	rssMaxBudgetBytes      = 2 << 30
	rssFallbackBudgetBytes = 512 << 20
	cgroupUnlimitedFloor   = int64(1) << 60
)

// ErrProcessRoomFull indicates all live process slots in the container room are occupied
// by active turns or recently parked (<1m) tool sessions that cannot yet be evicted.
var ErrProcessRoomFull = errors.New("claude interactive TUI process room full")

// AutoProcessRoom computes the safe live `claude` process ceiling and per-process private memory
// recycle threshold from a container memory limit (modeled after Magpie's claude_room/claude_rss).
func AutoProcessRoom(limitBytes int64) (maxProcesses int, rssBudgetBytes int64) {
	if limitBytes <= 0 {
		return roomFallbackProcesses, rssFallbackBudgetBytes
	}
	limitMiB := int(limitBytes >> 20)
	procs := (limitMiB - roomReserveMiB) / roomPerProcMiB
	minProcs := 2
	if limitMiB > 0 && limitMiB < 512 {
		minProcs = 1
	}
	if procs < minProcs {
		procs = minProcs
	}
	rssBudget := limitBytes / 2
	if rssBudget < rssMinBudgetBytes {
		rssBudget = rssMinBudgetBytes
	}
	if rssBudget > rssMaxBudgetBytes {
		rssBudget = rssMaxBudgetBytes
	}
	return procs, rssBudget
}

// DefaultProcessRoom resolves the container's cgroup/meminfo ceiling, honoring optional APIARY_MAX_PROCESSES.
func DefaultProcessRoom() (maxProcesses int, rssBudgetBytes int64) {
	procs, rssBudget := AutoProcessRoom(ContainerMemoryLimitBytes())
	if raw := strings.TrimSpace(os.Getenv("APIARY_MAX_PROCESSES")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 1 {
			procs = n
		}
	}
	return procs, rssBudget
}

// ContainerMemoryLimitBytes returns the effective memory ceiling in bytes by taking the
// smallest positive limit across /proc/meminfo MemTotal, cgroup v2 memory.max/memory.high,
// and cgroup v1 memory.limit_in_bytes. Returns 0 on non-Linux hosts or when unrestricted.
func ContainerMemoryLimitBytes() int64 {
	var best int64
	takeMin := func(v int64) {
		if v <= 0 || v >= cgroupUnlimitedFloor {
			return
		}
		if best == 0 || v < best {
			best = v
		}
	}

	takeMin(readProcMemTotalBytes("/proc/meminfo"))
	for _, p := range cgroupMemoryCandidatePaths("/proc/self/cgroup", "/sys/fs/cgroup") {
		takeMin(readCgroupBytesFile(p))
	}
	return best
}

func readProcMemTotalBytes(path string) int64 {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "MemTotal:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) >= 2 {
			if kb, err := strconv.ParseInt(fields[1], 10, 64); err == nil && kb > 0 {
				return kb * 1024
			}
		}
	}
	return 0
}

func cgroupMemoryCandidatePaths(selfCgroupPath, cgroupRoot string) []string {
	seen := make(map[string]struct{})
	var paths []string
	addFile := func(p string) {
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			paths = append(paths, p)
		}
	}
	addV2Dir := func(dir string) {
		addFile(filepath.Join(dir, "memory.max"))
		addFile(filepath.Join(dir, "memory.high"))
	}

	addV2Dir(cgroupRoot)
	addFile(filepath.Join(cgroupRoot, "memory", "memory.limit_in_bytes"))

	if raw, err := os.ReadFile(selfCgroupPath); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
			if len(parts) != 3 {
				continue
			}
			rel := strings.TrimPrefix(parts[2], "/")
			if parts[0] == "0" && parts[1] == "" && rel != "" {
				cur := cgroupRoot
				for _, seg := range strings.Split(rel, "/") {
					if seg == "" {
						continue
					}
					cur = filepath.Join(cur, seg)
					addV2Dir(cur)
				}
			}
			if slices.Contains(strings.Split(parts[1], ","), "memory") && rel != "" {
				cur := filepath.Join(cgroupRoot, "memory")
				for _, seg := range strings.Split(rel, "/") {
					if seg == "" {
						continue
					}
					cur = filepath.Join(cur, seg)
					addFile(filepath.Join(cur, "memory.limit_in_bytes"))
				}
			}
		}
	}
	return paths
}

func readCgroupBytesFile(path string) int64 {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	s := strings.TrimSpace(string(b))
	if s == "" || s == "max" {
		return 0
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 || v >= cgroupUnlimitedFloor {
		return 0
	}
	return v
}

// ProcessRSSBytes returns the private anonymous resident memory (`RssAnon` in /proc/<pid>/status)
// of pid in bytes, excluding ~285 MiB of shared read-only `claude` binary file pages (`RssFile`)
// so small containers never false-positive recycle healthy sessions. Falls back to statm if RssAnon is absent.
func ProcessRSSBytes(pid int) (int64, bool) {
	if pid <= 0 {
		return 0, false
	}
	if statusBytes, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid)); err == nil {
		for _, line := range strings.Split(string(statusBytes), "\n") {
			if strings.HasPrefix(line, "RssAnon:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					if kb, perr := strconv.ParseInt(fields[1], 10, 64); perr == nil && kb > 0 {
						return kb * 1024, true
					}
				}
			}
		}
	}
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/statm", pid))
	if err != nil {
		return 0, false
	}
	fields := strings.Fields(string(b))
	if len(fields) < 2 {
		return 0, false
	}
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || pages <= 0 {
		return 0, false
	}
	return pages * int64(os.Getpagesize()), true
}
