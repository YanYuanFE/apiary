package main

import (
	"bufio"
	"context"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

var serverBootTime = time.Now()

type hostMetrics struct {
	Hostname           string  `json:"hostname"`
	OSName             string  `json:"os_name"`
	Arch               string  `json:"arch"`
	CPUCores           int     `json:"cpu_cores"`
	Load1m             float64 `json:"load_1m"`
	Load5m             float64 `json:"load_5m"`
	Load15m            float64 `json:"load_15m"`
	MemTotalBytes      uint64  `json:"mem_total_bytes"`
	MemAvailBytes      uint64  `json:"mem_avail_bytes"`
	MemUsedPct         float64 `json:"mem_used_pct"`
	EstimatedExtraPods int     `json:"estimated_extra_pods"`
	DiskTotalBytes     uint64  `json:"disk_total_bytes"`
	DiskFreeBytes      uint64  `json:"disk_free_bytes"`
	DiskUsedPct        float64 `json:"disk_used_pct"`
	DBSizeBytes        int64   `json:"db_size_bytes"`
	UptimeSeconds      int64   `json:"uptime_seconds"`
}

type cachedBinaryVersions struct {
	mu        sync.Mutex
	fetchedAt time.Time
	dockerVer string
	mihomoVer string
}

var binVerCache cachedBinaryVersions

func probeBinaryVersions(ctx context.Context, dockerBin, mihomoBin string) (dockerVer, mihomoVer string) {
	binVerCache.mu.Lock()
	if time.Since(binVerCache.fetchedAt) < 60*time.Second {
		d, m := binVerCache.dockerVer, binVerCache.mihomoVer
		binVerCache.mu.Unlock()
		return d, m
	}
	binVerCache.mu.Unlock()

	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	if dockerBin == "" {
		dockerBin = "docker"
	}
	if out, err := exec.CommandContext(cctx, dockerBin, "--version").Output(); err == nil {
		line := strings.TrimSpace(strings.SplitN(string(out), "\n", 2)[0])
		dockerVer = strings.TrimPrefix(line, "Docker version ")
		if comma := strings.Index(dockerVer, ","); comma > 0 {
			dockerVer = "v" + strings.TrimSpace(dockerVer[:comma])
		}
	}

	mBin := strings.TrimSpace(mihomoBin)
	if mBin == "" {
		if p, err := exec.LookPath("mihomo"); err == nil {
			mBin = p
		}
	}
	if mBin != "" {
		if out, err := exec.CommandContext(cctx, mBin, "-v").Output(); err == nil {
			fields := strings.Fields(strings.SplitN(string(out), "\n", 2)[0])
			for _, f := range fields {
				if strings.HasPrefix(f, "v") && len(f) > 2 {
					mihomoVer = f
					break
				}
			}
			if mihomoVer == "" && len(fields) > 0 {
				mihomoVer = strings.Join(fields[:min(3, len(fields))], " ")
			}
		}
	}

	binVerCache.mu.Lock()
	binVerCache.fetchedAt = time.Now()
	binVerCache.dockerVer = dockerVer
	binVerCache.mihomoVer = mihomoVer
	binVerCache.mu.Unlock()
	return dockerVer, mihomoVer
}

func collectHostMetrics(dataDir, dbPath string) hostMetrics {
	hm := hostMetrics{
		OSName:        runtime.GOOS,
		Arch:          runtime.GOARCH,
		CPUCores:      runtime.NumCPU(),
		UptimeSeconds: int64(time.Since(serverBootTime).Seconds()),
	}
	if h, err := os.Hostname(); err == nil {
		hm.Hostname = h
	}
	// Pretty OS name on Linux (/etc/os-release)
	if f, err := os.Open("/etc/os-release"); err == nil {
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			line := sc.Text()
			if after, ok := strings.CutPrefix(line, "PRETTY_NAME="); ok {
				hm.OSName = strings.Trim(after, `"`)
				break
			}
		}
		_ = f.Close()
	}

	// Load average on Linux (/proc/loadavg)
	if b, err := os.ReadFile("/proc/loadavg"); err == nil {
		parts := strings.Fields(string(b))
		if len(parts) >= 3 {
			hm.Load1m, _ = strconv.ParseFloat(parts[0], 64)
			hm.Load5m, _ = strconv.ParseFloat(parts[1], 64)
			hm.Load15m, _ = strconv.ParseFloat(parts[2], 64)
		}
	}

	// Memory usage on Linux (/proc/meminfo)
	if f, err := os.Open("/proc/meminfo"); err == nil {
		var totalKB, availKB uint64
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			fields := strings.Fields(sc.Text())
			if len(fields) < 2 {
				continue
			}
			val, _ := strconv.ParseUint(fields[1], 10, 64)
			switch fields[0] {
			case "MemTotal:":
				totalKB = val
			case "MemAvailable:":
				availKB = val
			}
		}
		_ = f.Close()
		if totalKB > 0 {
			hm.MemTotalBytes = totalKB * 1024
			hm.MemAvailBytes = availKB * 1024
			used := totalKB - min(totalKB, availKB)
			hm.MemUsedPct = float64(used) * 100.0 / float64(totalKB)
			// Reserve 1 GiB safety headroom for host OS + daemons; ~640 MiB per active isolated Claude pod.
			const safetyBytes = 1024 * 1024 * 1024
			const perPodBytes = 640 * 1024 * 1024
			if hm.MemAvailBytes > safetyBytes {
				hm.EstimatedExtraPods = int((hm.MemAvailBytes - safetyBytes) / perPodBytes)
			}
		}
	}

	// Disk usage via Statfs on dataDir
	var st syscall.Statfs_t
	if err := syscall.Statfs(dataDir, &st); err == nil && st.Blocks > 0 {
		bsize := uint64(st.Bsize)
		hm.DiskTotalBytes = st.Blocks * bsize
		hm.DiskFreeBytes = st.Bavail * bsize
		used := hm.DiskTotalBytes - min(hm.DiskTotalBytes, hm.DiskFreeBytes)
		hm.DiskUsedPct = float64(used) * 100.0 / float64(hm.DiskTotalBytes)
	}

	// SQLite DB + WAL size
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		if fi, err := os.Stat(p); err == nil {
			hm.DBSizeBytes += fi.Size()
		}
	}
	return hm
}
