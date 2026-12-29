package agybridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// DeviceIdentity holds the per-account persistent OS/device identity bound to
// an Antigravity (agy) Hive account. All fields are value types so structs
// embedding DeviceIdentity (such as localWorkerSpec) remain comparable with ==.
type DeviceIdentity struct {
	Hostname      string
	ContainerUUID string
	Timezone      string
	Lang          string
}

// Active reports whether any per-account device identity field is configured.
func (d DeviceIdentity) Active() bool {
	return strings.TrimSpace(d.Hostname) != "" ||
		strings.TrimSpace(d.ContainerUUID) != "" ||
		strings.TrimSpace(d.Timezone) != "" ||
		strings.TrimSpace(d.Lang) != ""
}

// MachineID returns a deterministic 32-character lowercase hex Linux machine-id
// derived from ContainerUUID (stripping hyphens for valid UUIDs, or SHA-256
// prefix otherwise). Returns "" when ContainerUUID is empty.
func (d DeviceIdentity) MachineID() string {
	raw := strings.TrimSpace(d.ContainerUUID)
	if raw == "" {
		return ""
	}
	if parsed, err := uuid.Parse(raw); err == nil {
		return hex.EncodeToString(parsed[:])
	}
	sum := sha256.Sum256([]byte("apiary:agy-machine-id:v1:" + raw))
	return hex.EncodeToString(sum[:16])
}

// InstallationUUID returns ContainerUUID in canonical lowercase UUID form when
// valid, or "" otherwise.
func (d DeviceIdentity) InstallationUUID() string {
	raw := strings.TrimSpace(d.ContainerUUID)
	if raw == "" {
		return ""
	}
	if parsed, err := uuid.Parse(raw); err == nil {
		return strings.ToLower(parsed.String())
	}
	return ""
}

const agyMachineIDFilename = ".apiary-machine-id"

func absHomePath(dir string) string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return ""
	}
	if abs, err := filepath.Abs(dir); err == nil {
		return abs
	}
	return dir
}

// writeFileIfAbsentAtomic creates path with content atomically if it does not
// already exist, ensuring concurrent readers never observe a 0-byte file.
func writeFileIfAbsentAtomic(path string, content []byte, perm os.FileMode) error {
	if _, err := os.Stat(path); err == nil {
		return nil
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".apiary-seed-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err = f.Write(content); err == nil {
		err = f.Chmod(perm)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Link(tmp, path); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return nil
}

// EnsureDeviceIdentity prepares per-account XDG directories, writes the
// persistent Linux machine-id file (<baseHomeDir>/.apiary-machine-id), and
// atomically seeds <baseHomeDir>/.gemini/antigravity-cli/installation_id ONLY
// when that file does not already exist (so existing accounts keep their
// established installation_id unchanged). Always returns an absolute path.
func EnsureDeviceIdentity(baseHomeDir string, id DeviceIdentity) (machineIDPath string, err error) {
	baseHomeDir = absHomePath(baseHomeDir)
	if baseHomeDir == "" {
		return "", nil
	}
	// Pre-create XDG base directories inside baseHomeDir so prepareIsolatedTurnHome
	// symlinks them consistently into ephemeral per-turn homes.
	for _, sub := range []string{
		".config",
		filepath.Join(".local", "share"),
		filepath.Join(".local", "state"),
		".cache",
	} {
		_ = os.MkdirAll(filepath.Join(baseHomeDir, sub), 0o700)
	}

	if installUUID := id.InstallationUUID(); installUUID != "" {
		installPath := filepath.Join(baseHomeDir, ".gemini", "antigravity-cli", "installation_id")
		if seedErr := writeFileIfAbsentAtomic(installPath, []byte(installUUID), 0o600); seedErr != nil {
			log.Printf("agybridge: seed installation_id under %s failed: %v", baseHomeDir, seedErr)
		}
	}

	mid := id.MachineID()
	if mid == "" {
		return "", nil
	}
	machineIDPath = filepath.Join(baseHomeDir, agyMachineIDFilename)
	want := mid + "\n"
	if cur, rerr := os.ReadFile(machineIDPath); rerr == nil && string(cur) == want {
		return machineIDPath, nil
	}
	if mkErr := os.MkdirAll(baseHomeDir, 0o700); mkErr != nil {
		return "", mkErr
	}
	f, werr := os.CreateTemp(baseHomeDir, ".apiary-machine-id-*.tmp")
	if werr != nil {
		return "", werr
	}
	tmp := f.Name()
	if _, werr = f.WriteString(want); werr == nil {
		werr = f.Chmod(0o600)
	}
	if cerr := f.Close(); werr == nil {
		werr = cerr
	}
	if werr != nil {
		_ = os.Remove(tmp)
		return "", werr
	}
	if rerr := os.Rename(tmp, machineIDPath); rerr != nil {
		_ = os.Remove(tmp)
		return "", rerr
	}
	return machineIDPath, nil
}

func runningInsideContainer() bool {
	return fileExists("/.dockerenv") || fileExists("/run/.containerenv")
}

func probeBwrapUsable(bwrapPath string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	probeBin := "/bin/true"
	if !fileExists(probeBin) {
		if p, err := exec.LookPath("true"); err == nil {
			probeBin = p
		}
	}
	args := []string{
		"--bind", "/", "/",
		"--dev-bind", "/dev", "/dev",
		"--proc", "/proc",
		"--unshare-user", "--unshare-pid", "--unshare-uts",
		"--hostname", "apiary-probe",
		"--die-with-parent",
		"--", probeBin,
	}
	cmd := exec.CommandContext(ctx, bwrapPath, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail != "" {
			return errors.New(err.Error() + ": " + detail)
		}
		return err
	}
	return nil
}

var (
	bwrapLookupOnce sync.Once
	bwrapBinaryPath string
	bwrapWarnOnce   sync.Once
)

func resolveBwrapBinary() string {
	bwrapLookupOnce.Do(func() {
		if runtime.GOOS != "linux" {
			return
		}
		envVal := strings.TrimSpace(os.Getenv("APIARY_BWRAP_BIN"))
		switch strings.ToLower(envVal) {
		case "off", "none", "0", "false":
			return
		}
		if runningInsideContainer() {
			return
		}
		var cand string
		if envVal != "" {
			if fileExists(envVal) {
				cand = envVal
			}
		} else if p, err := exec.LookPath("bwrap"); err == nil {
			cand = p
		}
		if cand == "" {
			return
		}
		if err := probeBwrapUsable(cand); err != nil {
			log.Printf("agybridge: bwrap (%s) self-check failed, falling back to direct execution: %v", cand, err)
			return
		}
		bwrapBinaryPath = cand
	})
	return bwrapBinaryPath
}

// distinctMachineIDTargets returns the host machine-id paths to bind-mount,
// deduplicating symlinked targets (e.g. when /var/lib/dbus/machine-id symlinks
// to /etc/machine-id) so bwrap never double-mounts onto the same file.
func distinctMachineIDTargets(candidates ...string) []string {
	var infos []os.FileInfo
	var out []string
	for _, path := range candidates {
		st, err := os.Stat(path)
		if err != nil || st.IsDir() {
			continue
		}
		dup := false
		for _, prev := range infos {
			if os.SameFile(prev, st) {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		infos = append(infos, st)
		out = append(out, path)
	}
	return out
}

// buildBwrapArgs constructs the bubblewrap argv wrapping agyBin + agyArgs with
// per-account machine-id bind mounts, UTS hostname, and PID namespace isolation
// while preserving host loopback networking for MCP & egressd.
func buildBwrapArgs(machineIDPath, hostname string, machineIDTargets []string, agyBin string, agyArgs []string) []string {
	args := []string{
		"--bind", "/", "/",
		"--dev-bind", "/dev", "/dev",
		"--proc", "/proc",
	}
	if machineIDPath != "" {
		for _, target := range machineIDTargets {
			args = append(args, "--ro-bind", machineIDPath, target)
		}
	}
	args = append(args, "--unshare-user", "--unshare-pid")
	if h := strings.TrimSpace(hostname); h != "" {
		args = append(args, "--unshare-uts", "--hostname", h)
	}
	args = append(args, "--die-with-parent", "--", agyBin)
	args = append(args, agyArgs...)
	return args
}

func fileExists(path string) bool {
	st, err := os.Stat(path)
	return err == nil && !st.IsDir()
}

// agyCommand builds an *exec.Cmd running agyBin with args. When running on
// Linux with a non-empty DeviceIdentity and a usable bubblewrap binary, the
// process is launched inside an unprivileged user/PID/UTS/mount sandbox with
// its own persistent /etc/machine-id and hostname. Otherwise it executes agyBin
// directly.
func agyCommand(ctx context.Context, agyBin, baseHomeDir string, id DeviceIdentity, args ...string) *exec.Cmd {
	machineIDPath, err := EnsureDeviceIdentity(baseHomeDir, id)
	if err != nil {
		log.Printf("agybridge: EnsureDeviceIdentity(%s) failed: %v", baseHomeDir, err)
	}
	hostname := strings.TrimSpace(id.Hostname)
	if !id.Active() || (machineIDPath == "" && hostname == "") {
		return exec.CommandContext(ctx, agyBin, args...)
	}
	bwrap := resolveBwrapBinary()
	if bwrap == "" {
		if runtime.GOOS == "linux" && !runningInsideContainer() {
			bwrapWarnOnce.Do(func() {
				log.Printf("agybridge: bwrap unavailable; running agy without per-account machine-id/hostname namespace isolation")
			})
		}
		return exec.CommandContext(ctx, agyBin, args...)
	}
	targets := distinctMachineIDTargets("/etc/machine-id", "/var/lib/dbus/machine-id")
	bwrapArgs := buildBwrapArgs(machineIDPath, hostname, targets, agyBin, args)
	return exec.CommandContext(ctx, bwrap, bwrapArgs...)
}
