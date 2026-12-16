package hive

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
)

// DockerConfig configures the isolated Rootless Docker engine used by Apiary.
type DockerConfig struct {
	Executable   string // path to docker binary
	Socket       string // e.g. unix:///run/user/1000/apiary-docker/docker.sock
	ClientConfig string // private empty DOCKER_CONFIG dir so host proxy env never leaks
	HiveImage    string // e.g. apiary-hive:latest
	RuntimesDir  string // host parent dir mounted :ro into /runtimes
	DataDir      string // host root dir for per-hive volumes and sockets
}

// PodSpec captures all immutable container launch parameters for one Hive Pod.
type PodSpec struct {
	AccountID    string
	Provider     provider.ProviderName
	Identity     *identity.Identity
	FrameSock    string // host path to apiary-netd frame unix socket (<frameDir>/<id>/frame.sock)
	WorkerSock   string // host path to per-hive control unix socket (<dataDir>/workers/<id>/worker.sock)
	VolumeDir    string // host persistent credentials dir mounted into container
	ClaudeBin    string // container path to staged official claude binary (legacy alias for RuntimeBin)
	RuntimeBin   string // container path to staged provider CLI binary (e.g. /runtimes/grok/1.0.92/grok or /runtimes/agy/1.5.22/agy)
	MaxActive    int    // active turn concurrency limit inside worker
	MaxParked    int    // parked MCP tool callback slot limit inside worker
	MemoryLimitM int64  // default 1024 MiB
	CPUs         string // default "1.5"
	PidsLimit    int64  // default 256
}

// PodLimitsForConcurrency returns safe cgroup memory (MiB) and PIDs limits for a per-account concurrency target
// (0 = unlimited, capped to 20 concurrent processes inside one container).
func PodLimitsForConcurrency(maxActive int) (memLimitM int64, pidsLimit int64) {
	effective := maxActive
	if effective <= 0 || effective > 20 {
		effective = 20
	}
	memLimitM = int64(max(1024, 256+effective*160))
	pidsLimit = int64(max(512, effective*64))
	return memLimitM, pidsLimit
}

// Orchestrator manages Hive Pod lifecycles on the host Rootless Docker engine.
type Orchestrator struct {
	cfg             DockerConfig
	runner          func(ctx context.Context, args []string) ([]byte, error)
	runningMu       sync.Mutex
	runningCached   map[string]bool
	runningCachedAt time.Time
}

func NewOrchestrator(cfg DockerConfig) *Orchestrator {
	if cfg.Executable == "" {
		cfg.Executable = "docker"
	}
	cfg.Socket = normalizeDockerHost(cfg.Socket)
	if cfg.HiveImage == "" {
		cfg.HiveImage = "apiary-hive:latest"
	}
	o := &Orchestrator{cfg: cfg}
	o.runner = o.execDocker
	return o
}

func normalizeDockerHost(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	// Docker CLI treats a bare filesystem path passed to --host as
	// "tcp://localhost:2375/<path>" unless prefixed with "unix://".
	if strings.HasPrefix(s, "/") {
		return "unix://" + s
	}
	return s
}

// ContainerName returns the deterministic container name for an account.
func ContainerName(accountID string) string {
	return "apiary-hive-" + accountID
}

// BuildRunArgs constructs strict, least-privilege Rootless Docker arguments:
//   - --network=none (no host network interface)
//   - --cap-drop=ALL + --cap-add=NET_ADMIN + --device=/dev/net/tun (dropped by apiary-init before exec worker)
//   - parent runtimes directory mounted :ro for zero-rebuild binary hot-switching
func (o *Orchestrator) BuildRunArgs(spec PodSpec) ([]string, error) {
	if spec.AccountID == "" || spec.Identity == nil {
		return nil, errors.New("account_id and identity are required")
	}
	if err := spec.Identity.Validate(); err != nil {
		return nil, fmt.Errorf("invalid identity: %w", err)
	}
	if spec.FrameSock == "" || spec.WorkerSock == "" || spec.VolumeDir == "" {
		return nil, errors.New("frame_sock, worker_sock, and volume_dir are required")
	}
	memM := spec.MemoryLimitM
	if memM <= 0 {
		memM = 1024
	}
	cpus := spec.CPUs
	if cpus == "" {
		cpus = "1.5"
	}
	pids := spec.PidsLimit
	if pids <= 0 {
		pids = 256
	}

	homeDir := "/home/" + spec.Identity.LinuxUser
	args := []string{
		"run", "-d",
		"--name", ContainerName(spec.AccountID),
		"--restart", "unless-stopped",
		"--network", "none",
		"--dns", "192.168.64.1",
		"--hostname", spec.Identity.Hostname,
		"--cap-drop", "ALL",
		"--cap-add", "NET_ADMIN",
		"--cap-add", "SETUID",
		"--cap-add", "SETGID",
		"--cap-add", "CHOWN",
		"--cap-add", "FOWNER",
		"--cap-add", "DAC_OVERRIDE",
		"--device", "/dev/net/tun:/dev/net/tun",
		"--memory", fmt.Sprintf("%dm", memM),
		"--cpus", cpus,
		"--pids-limit", strconv.FormatInt(pids, 10),
		"--label", "apiary.managed=true",
		"--label", "apiary.account_id=" + spec.AccountID,
		"--label", "apiary.provider=" + string(spec.Provider),
		"--label", "apiary.generation=" + strconv.Itoa(spec.Identity.Generation),
		"-e", "container_uuid=" + spec.Identity.ContainerUUID,
		"-e", "TZ=" + spec.Identity.Timezone,
		"-e", "LANG=" + spec.Identity.Lang,
		"-e", "HOME=" + homeDir,
		"-e", "APIARY_LINUX_USER=" + spec.Identity.LinuxUser,
		"-e", "APIARY_LINUX_UID=" + strconv.Itoa(spec.Identity.LinuxUID),
		"-e", "APIARY_GUEST_MAC=" + spec.Identity.GuestMAC,
		"-e", "APIARY_FRAME_SOCK=/run/apiary-frame/" + filepath.Base(spec.FrameSock),
		"-e", "APIARY_WORKER_SOCK=/run/apiary/worker.sock",
		"-e", "APIARY_PROVIDER=" + string(spec.Provider),
		"-v", filepath.Dir(spec.FrameSock) + ":/run/apiary-frame",
		"-v", filepath.Dir(spec.WorkerSock) + ":/run/apiary",
	}
	switch spec.Provider {
	case provider.ProviderCodex:
		args = append(args,
			"-e", "APIARY_VOLUME_DIR="+homeDir+"/.codex",
			"-e", "CODEX_HOME="+homeDir+"/.codex",
			"-v", spec.VolumeDir+":"+homeDir+"/.codex",
		)
	case provider.ProviderGrok:
		args = append(args,
			"-e", "APIARY_VOLUME_DIR="+homeDir+"/.grok",
			"-e", "GROK_HOME="+homeDir+"/.grok",
			"-v", spec.VolumeDir+":"+homeDir+"/.grok",
		)
	case provider.ProviderAgy:
		args = append(args,
			"-e", "APIARY_VOLUME_DIR="+homeDir+"/.agy-home",
			"-e", "AGY_CLI_DISABLE_AUTO_UPDATE=true",
			"-v", spec.VolumeDir+":"+homeDir+"/.agy-home",
		)
	default:
		args = append(args,
			"-e", "APIARY_VOLUME_DIR="+homeDir+"/.claude",
			"-e", "CLAUDE_CONFIG_DIR="+homeDir+"/.claude",
			"-v", spec.VolumeDir+":"+homeDir+"/.claude",
		)
	}
	rtBin := spec.RuntimeBin
	if rtBin == "" {
		rtBin = spec.ClaudeBin
	}
	if rtBin != "" {
		switch spec.Provider {
		case provider.ProviderGrok:
			args = append(args, "-e", "APIARY_GROK_BIN="+rtBin)
		case provider.ProviderAgy:
			args = append(args, "-e", "APIARY_AGY_BIN="+rtBin)
		default:
			args = append(args, "-e", "APIARY_CLAUDE_BIN="+rtBin)
		}
	}
	if spec.MaxActive != 0 {
		args = append(args, "-e", "APIARY_MAX_ACTIVE="+strconv.Itoa(spec.MaxActive))
	}
	if spec.MaxParked > 0 {
		args = append(args, "-e", "APIARY_MAX_PARKED="+strconv.Itoa(spec.MaxParked))
	}
	if o.cfg.RuntimesDir != "" {
		args = append(args, "-v", o.cfg.RuntimesDir+":/runtimes:ro")
	}
	args = append(args, o.cfg.HiveImage)
	return args, nil
}

func (o *Orchestrator) StartPod(ctx context.Context, spec PodSpec) error {
	args, err := o.BuildRunArgs(spec)
	if err != nil {
		return err
	}
	// Remove any stopped previous container with the same name first.
	_, _ = o.runner(ctx, []string{"rm", "-f", ContainerName(spec.AccountID)})
	out, err := o.runner(ctx, args)
	o.invalidateRunningCache()
	if err != nil {
		return fmt.Errorf("docker run hive %s: %w (%s)", spec.AccountID, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// UpdatePodResources hot-updates a running container's cgroup memory and PIDs limits via `docker update`
// without restarting the container or interrupting active PTY sessions.
func (o *Orchestrator) UpdatePodResources(ctx context.Context, accountID string, memLimitM, pidsLimit int64) error {
	if memLimitM <= 0 {
		memLimitM = 1024
	}
	if pidsLimit <= 0 {
		pidsLimit = 512
	}
	memFlag := fmt.Sprintf("%dm", memLimitM)
	out, err := o.runner(ctx, []string{
		"update",
		"--memory", memFlag,
		"--memory-swap", memFlag,
		"--pids-limit", strconv.FormatInt(pidsLimit, 10),
		ContainerName(accountID),
	})
	if err != nil {
		return fmt.Errorf("docker update hive %s: %w (%s)", accountID, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (o *Orchestrator) StopPod(ctx context.Context, accountID string) error {
	out, err := o.runner(ctx, []string{"stop", "-t", "10", ContainerName(accountID)})
	o.invalidateRunningCache()
	if err != nil {
		return fmt.Errorf("docker stop hive %s: %w (%s)", accountID, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (o *Orchestrator) RemovePod(ctx context.Context, accountID string) error {
	out, err := o.runner(ctx, []string{"rm", "-f", ContainerName(accountID)})
	o.invalidateRunningCache()
	if err != nil {
		lowerOut := strings.ToLower(string(out))
		if strings.Contains(lowerOut, "no such container") {
			return nil
		}
		return fmt.Errorf("docker rm hive %s: %w (%s)", accountID, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (o *Orchestrator) invalidateRunningCache() {
	o.runningMu.Lock()
	o.runningCached = nil
	o.runningCachedAt = time.Time{}
	o.runningMu.Unlock()
}

// IsPodRunning checks Docker directly before operations that may start or stop a pod.
func (o *Orchestrator) IsPodRunning(ctx context.Context, accountID string) (bool, error) {
	out, err := o.runner(ctx, []string{
		"ps", "--filter", "label=apiary.managed=true",
		"--filter", "label=apiary.account_id=" + accountID,
		"--format", "{{.ID}}",
	})
	if err != nil {
		return false, fmt.Errorf("inspect running hive %s: %w", accountID, err)
	}
	return strings.TrimSpace(string(out)) != "", nil
}

// RunningAccountIDs returns the set of account IDs whose managed Hive containers are currently running,
// cached briefly for 2.5s to prevent `docker ps` subprocess storms under bursty UI refreshes.
func (o *Orchestrator) RunningAccountIDs(ctx context.Context) map[string]bool {
	now := time.Now()
	o.runningMu.Lock()
	if o.runningCached != nil && now.Sub(o.runningCachedAt) < 2500*time.Millisecond {
		cp := make(map[string]bool, len(o.runningCached))
		for k, v := range o.runningCached {
			cp[k] = v
		}
		o.runningMu.Unlock()
		return cp
	}
	o.runningMu.Unlock()

	running := make(map[string]bool)
	out, err := o.runner(ctx, []string{
		"ps",
		"--filter", "label=apiary.managed=true",
		"--filter", "status=running",
		"--format", `{{.Label "apiary.account_id"}}`,
	})
	if err != nil {
		return running
	}
	for _, line := range strings.Split(string(out), "\n") {
		if id := strings.TrimSpace(line); id != "" {
			running[id] = true
		}
	}

	o.runningMu.Lock()
	cp := make(map[string]bool, len(running))
	for k, v := range running {
		cp[k] = v
	}
	o.runningCached = cp
	o.runningCachedAt = time.Now()
	o.runningMu.Unlock()
	return running
}

func (o *Orchestrator) execDocker(ctx context.Context, args []string) ([]byte, error) {
	prefix := make([]string, 0, 4+len(args))
	if o.cfg.ClientConfig != "" {
		prefix = append(prefix, "--config", o.cfg.ClientConfig)
	}
	if host := normalizeDockerHost(o.cfg.Socket); host != "" {
		prefix = append(prefix, "--host", host)
	}
	prefix = append(prefix, args...)
	cmd := exec.CommandContext(ctx, o.cfg.Executable, prefix...)
	// Strip host Docker/proxy env variables so they never leak into Rootless containers.
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		switch strings.ToUpper(name) {
		case "DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY":
			continue
		}
		cmd.Env = append(cmd.Env, entry)
	}
	return cmd.CombinedOutput()
}
