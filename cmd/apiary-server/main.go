package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	apiary "github.com/apiary-dev/apiary"
	"github.com/apiary-dev/apiary/internal/agybridge"
	"github.com/apiary-dev/apiary/internal/authpool"
	"github.com/apiary-dev/apiary/internal/claudebridge"
	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/crypto"
	"github.com/apiary-dev/apiary/internal/egress"
	"github.com/apiary-dev/apiary/internal/gateway"
	"github.com/apiary-dev/apiary/internal/grokbridge"
	"github.com/apiary-dev/apiary/internal/guard"
	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/netstack"
	"github.com/apiary-dev/apiary/internal/provider"
	apruntime "github.com/apiary-dev/apiary/internal/runtime"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
)

var (
	validResourceIDRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)
	validGroupIDRe    = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9:._-]{0,127}$`)
)

func isValidResourceID(id string) bool {
	return validResourceIDRe.MatchString(id)
}

func isValidGroupID(groupID string) bool {
	return groupID == "" || validGroupIDRe.MatchString(groupID)
}

func main() {
	if len(os.Args) >= 2 && os.Args[1] == "--agy-tool-gate" {
		agybridge.RunToolGateArgs(os.Args[2:], os.Stdin, os.Stdout)
		return
	}
	listenFlag := flag.String("listen", "", "override listen address (overrides APIARY_LISTEN_ADDR)")
	instanceFlag := flag.String("instance", "", "override instance ID (overrides APIARY_INSTANCE_ID)")
	egressdFlag := flag.String("egressd-sock", "", "override egressd unix socket path (overrides APIARY_EGRESSD_SOCK)")
	flag.Parse()

	strategy, strategyErr := scheduler.ParseStrategy(os.Getenv("APIARY_ROUTING_STRATEGY"))
	if strategyErr != nil {
		log.Fatal(strategyErr)
	}
	listenAddr := envOr("APIARY_LISTEN_ADDR", "127.0.0.1:8080")
	if v := strings.TrimSpace(*listenFlag); v != "" {
		listenAddr = v
	}
	dataDir := envOr("APIARY_DATA_DIR", "./data")
	netdSock := envOr("APIARY_NETD_SOCK", filepath.Join(dataDir, "netd.sock"))
	masterKey := strings.TrimSpace(os.Getenv("APIARY_MASTER_KEY"))
	if masterKey == "" {
		log.Fatal("APIARY_MASTER_KEY is required (set a random 32+ byte secret)")
	}
	dbPath := filepath.Join(dataDir, "apiary.db")

	st, err := store.Open(context.Background(), dbPath)
	if err != nil {
		log.Fatalf("open store %s: %v", dbPath, err)
	}
	defer func() { _ = st.Close() }()

	box, err := crypto.NewBox(masterKey)
	if err != nil {
		log.Fatalf("init crypto box: %v", err)
	}
	netdClient := netstack.NewClient(netdSock)
	claudeBin := strings.TrimSpace(os.Getenv("APIARY_CLAUDE_BIN"))
	cliLoginMgr := authpool.NewCLILoginManager(claudeBin)
	runtimesDir := resolveRuntimesDir(dataDir, claudeBin)
	runtimeMgr := apruntime.NewManager(runtimesDir, "")

	bgCtx, bgCancel := context.WithCancel(context.Background())
	defer bgCancel()

	egressMgr := egress.NewManager(st, box, filepath.Join(dataDir, "mihomo"), os.Getenv("APIARY_MIHOMO_BIN"), func(shardID, reason string) {
		// Fail-Closed: when a Mihomo shard goes down, close all gates bound to nodes in that shard.
		nodes, err := st.ListEgressNodes(context.Background())
		if err != nil {
			return
		}
		shardNodes := make(map[string]bool)
		for _, n := range nodes {
			if n.ShardID == shardID {
				shardNodes[n.ID] = true
			}
		}
		accs, err := st.ListHiveAccounts(context.Background(), "")
		if err != nil {
			return
		}
		for _, a := range accs {
			if shardNodes[a.EgressNodeID] {
				_ = netdClient.CloseGate(context.Background(), a.ID, reason)
			}
		}
	})
	defer egressMgr.StopAll()
	egressdSock := strings.TrimSpace(os.Getenv("APIARY_EGRESSD_SOCK"))
	if v := strings.TrimSpace(*egressdFlag); v != "" {
		egressdSock = v
	}
	if egressdSock != "" {
		egressMgr.SetRemoteDaemon(egressdSock)
	}
	if err := egressMgr.SyncShards(bgCtx); err != nil {
		log.Printf("initial egress shard sync warning: %v", err)
	}
	egressMgr.StartProbeLoop(bgCtx, 5*time.Minute)

	orch := hive.NewOrchestrator(hive.DockerConfig{
		Executable:   envOr("APIARY_DOCKER_BIN", "docker"),
		Socket:       strings.TrimSpace(os.Getenv("APIARY_DOCKER_SOCKET")),
		ClientConfig: filepath.Join(dataDir, "docker-empty-cfg"),
		HiveImage:    envOr("APIARY_HIVE_IMAGE", "apiary-hive:local"),
		RuntimesDir:  runtimesDir,
		DataDir:      dataDir,
	})

	// Per-account operation mutex shared across pod start/stop, netd recovery, egress switch, and credential updates
	// so ~/.claude volumes and container lifecycles are always accessed with strict mutual exclusion.
	var accountOpLocks sync.Map
	var agyLoginSessions sync.Map     // accountID -> *agybridge.LoginSession
	var agyTelemetryCancels sync.Map  // accountID -> context.CancelFunc
	var grokLoginCancels sync.Map     // accountID -> context.CancelFunc
	type siwcPendingSession struct {
		session   *codexbridge.SIWCLoginSession
		createdAt string
		cancel    context.CancelFunc
	}
	var siwcLoginSessions sync.Map // accountID -> *siwcPendingSession
	loadTracker := gateway.NewPodLoadTracker()
	cooldownTracker := newAccountCooldownTracker()
	var startNonContainerWorker func(ctx context.Context, accountID string, alreadyLocked bool)
	markHiveAuthReadyInternal := func(ctx context.Context, accountID, actor, detail string, alreadyLocked bool) {
		acc, err := st.GetHiveAccount(ctx, accountID)
		if err != nil || acc == nil {
			return
		}
		if acc.Status == hive.StatusNeedAuth || acc.Status == hive.StatusAuthExpired || acc.Status == hive.StatusProvisioning {
			if err := st.TransitionHiveStatus(ctx, accountID, hive.StatusProbeEgress, actor, detail); err != nil {
				log.Printf("transition %s -> PROBE_EGRESS warning: %v", accountID, err)
			}
		}
		if err := st.TransitionHiveStatus(ctx, accountID, hive.StatusReady, actor, detail); err != nil {
			log.Printf("transition %s -> READY warning: %v", accountID, err)
		}
		// Reauthorization with fresh credentials must clear stale rate-limit / 403 cooldowns
		// while preserving non-alert meta:* metadata (e.g. plan_type).
		cooldownTracker.ClearAccount(accountID)
		if err := st.ClearAccountCooldown(ctx, accountID); err != nil {
			log.Printf("clear cooldown for %s after auth warning: %v", accountID, err)
		}
		loadTracker.Signal()
		if !provider.UsesContainer(acc.Provider) && startNonContainerWorker != nil {
			startNonContainerWorker(ctx, accountID, alreadyLocked)
		}
	}
	markHiveAuthReady := func(ctx context.Context, accountID, actor, detail string) {
		markHiveAuthReadyInternal(ctx, accountID, actor, detail, false)
	}
	markHiveAuthReadyLocked := func(ctx context.Context, accountID, actor, detail string) {
		markHiveAuthReadyInternal(ctx, accountID, actor, detail, true)
	}
	wipeHiveCredentials := func(prov provider.ProviderName, volDir string) {
		if strings.TrimSpace(volDir) == "" {
			return
		}
		switch prov {
		case provider.ProviderCodex:
			_ = os.Remove(codexbridge.AuthFilePath(volDir))
			_ = os.Remove(filepath.Join(volDir, "auth.json"))
		case provider.ProviderGrok:
			_ = os.Remove(filepath.Join(volDir, "auth.json"))
		case provider.ProviderAgy:
			_ = agybridge.ClearCredentials(volDir)
		default:
			_ = os.Remove(filepath.Join(volDir, ".credentials.json"))
			_ = os.Remove(filepath.Join(volDir, ".claude.json"))
			provider.PurgeVolumeMemo(volDir)
		}
	}
	lockAccountOp := func(accountID string) func() {
		v, _ := accountOpLocks.LoadOrStore(accountID, &sync.Mutex{})
		mu := v.(*sync.Mutex)
		mu.Lock()
		return mu.Unlock
	}

	hasRequiredEgress := func(acc store.HiveAccount) bool {
		return strings.TrimSpace(acc.EgressNodeID) != "" || !provider.RequiresEgressProxy(acc.Provider)
	}

	resolveAgyDeviceIdentity := func(ctx context.Context, acc store.HiveAccount) (agybridge.DeviceIdentity, error) {
		id, err := st.GetLatestHiveIdentity(ctx, acc.ID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return agybridge.DeviceIdentity{}, nil
			}
			return agybridge.DeviceIdentity{}, errors.New("读取实例身份失败: " + err.Error())
		}
		if id == nil {
			return agybridge.DeviceIdentity{}, nil
		}
		out := agybridge.DeviceIdentity{
			Hostname:      strings.TrimSpace(id.Hostname),
			ContainerUUID: strings.TrimSpace(id.ContainerUUID),
			Timezone:      strings.TrimSpace(id.Timezone),
			Lang:          strings.TrimSpace(id.Lang),
		}
		if strings.TrimSpace(acc.EgressNodeID) != "" {
			if egNode, nerr := st.GetEgressNode(ctx, acc.EgressNodeID); nerr == nil && egNode != nil {
				if tz := strings.TrimSpace(egNode.Timezone); tz != "" {
					out.Timezone = tz
				}
				if lang := strings.TrimSpace(egNode.Lang); lang != "" {
					out.Lang = lang
				}
			}
		}
		return out, nil
	}

	ensureHiveNetworkLocked := func(ctx context.Context, acc *store.HiveAccount) (*identity.Identity, *netstack.HiveNetworkStatus, error) {
		if acc.EgressNodeID == "" && provider.RequiresEgressProxy(acc.Provider) {
			return nil, nil, errors.New("请先为该实例绑定出口代理节点")
		}
		id, err := st.GetLatestHiveIdentity(ctx, acc.ID)
		if err != nil {
			return nil, nil, errors.New("读取实例身份失败: " + err.Error())
		}
		proxyURL := netstack.DirectProxySentinel
		if acc.EgressNodeID != "" {
			if egNode, nerr := st.GetEgressNode(ctx, acc.EgressNodeID); nerr == nil && egNode != nil {
				if strings.TrimSpace(egNode.Timezone) != "" {
					id.Timezone = strings.TrimSpace(egNode.Timezone)
				}
				if strings.TrimSpace(egNode.Lang) != "" {
					id.Lang = strings.TrimSpace(egNode.Lang)
				}
			}
			resolved, rerr := egressMgr.ResolveProxyURL(ctx, acc.EgressNodeID)
			if rerr != nil {
				return nil, nil, errors.New("解析出口代理失败: " + rerr.Error())
			}
			proxyURL = resolved
		}
		netStatus, err := netdClient.CreateHive(ctx, netstack.HiveNetworkConfig{
			AccountID:  acc.ID,
			GuestMAC:   id.GuestMAC,
			GatewayMAC: id.GatewayMAC,
			ProxyURL:   proxyURL,
		})
		if err != nil {
			return nil, nil, errors.New("创建帧级隔离网络失败: " + err.Error())
		}
		if err := netdClient.OpenGate(ctx, acc.ID); err != nil {
			return nil, nil, errors.New("开启网络隔离门控失败: " + err.Error())
		}
		return id, netStatus, nil
	}

	instanceID := envOr("APIARY_INSTANCE_ID", fmt.Sprintf("pid-%d", os.Getpid()))
	if v := strings.TrimSpace(*instanceFlag); v != "" {
		instanceID = v
	}
	localWorkerSockDir := envOr("APIARY_LOCAL_WORKERS_DIR", filepath.Join(dataDir, "run", instanceID))
	_ = os.RemoveAll(localWorkerSockDir)
	_ = os.MkdirAll(localWorkerSockDir, 0o770)
	defer func() { _ = os.RemoveAll(localWorkerSockDir) }()

	localWorkers := newLocalWorkerManager()
	defer localWorkers.CloseAll()

	localWorkerSockPath := func(accountID string) string {
		return filepath.Join(localWorkerSockDir, accountID+".sock")
	}
	resolveWorkerSock := func(accountID string) string {
		if p := localWorkers.SocketPath(accountID); p != "" {
			return p
		}
		return claudebridge.WorkerSocketPath(dataDir, accountID)
	}

	resolveHostToolBin := func(tool, pinnedVer, envVar string) string {
		if pinnedVer != "" {
			if staged, err := runtimeMgr.ListStagedTool(tool, ""); err == nil {
				for _, s := range staged {
					if s.Version == pinnedVer {
						return s.BinaryPath
					}
				}
			}
		}
		if v := strings.TrimSpace(os.Getenv(envVar)); v != "" {
			return v
		}
		if staged, err := runtimeMgr.ListStagedTool(tool, ""); err == nil && len(staged) > 0 {
			for _, s := range staged {
				if s.Active {
					return s.BinaryPath
				}
			}
			return staged[0].BinaryPath
		}
		if p, err := exec.LookPath(tool); err == nil {
			return p
		}
		return ""
	}

	allRunningAccountIDs := func(ctx context.Context) map[string]bool {
		merged := orch.RunningAccountIDs(ctx)
		if merged == nil {
			merged = make(map[string]bool)
		}
		for id := range localWorkers.RunningAccountIDs() {
			merged[id] = true
		}
		return merged
	}

	isAccountWorkerRunning := func(ctx context.Context, accountID string) (bool, error) {
		acc, err := st.GetHiveAccount(ctx, accountID)
		if err != nil {
			return false, err
		}
		if !provider.UsesContainer(acc.Provider) {
			return localWorkers.IsRunning(accountID), nil
		}
		return orch.IsPodRunning(ctx, accountID)
	}

	stopAccountWorker := func(ctx context.Context, accountID, reason string) error {
		if err := localWorkers.Stop(accountID); err != nil {
			return err
		}
		usesContainer := true
		if acc, err := st.GetHiveAccount(ctx, accountID); err == nil && acc != nil {
			usesContainer = provider.UsesContainer(acc.Provider)
		}
		if !usesContainer {
			// Best-effort cleanup of any legacy container from before the in-process migration;
			// never fail if Docker is unavailable on this host.
			if running, err := orch.IsPodRunning(ctx, accountID); err == nil && running {
				_ = orch.StopPod(ctx, accountID)
				_ = netdClient.CloseGate(ctx, accountID, reason)
			}
			return nil
		}
		running, err := orch.IsPodRunning(ctx, accountID)
		if err != nil {
			return err
		}
		if running {
			if serr := orch.StopPod(ctx, accountID); serr != nil {
				return serr
			}
			_ = netdClient.CloseGate(ctx, accountID, reason)
		}
		return nil
	}

	ensureHivePodRunningLocked := func(ctx context.Context, accountID string) (string, string, string, error) {
		if cliLoginMgr.HasActiveSession(accountID) {
			return "", "", "", errors.New("实例正在授权，请先完成或取消登录")
		}
		acc, err := st.GetHiveAccount(ctx, accountID)
		if err != nil {
			return "", "", "", err
		}
		volDir := acc.VolumePath
		if volDir == "" {
			volDir = filepath.Join(dataDir, "volumes", accountID)
		}
		if acc.Provider == provider.ProviderCodex {
			if err := recoverSubscription(ctx, st, accountID, volDir); err != nil {
				return "", "", "", err
			}
		}
		workerSock := claudebridge.WorkerSocketPath(dataDir, accountID)
		if !provider.UsesContainer(acc.Provider) {
			workerSock = localWorkerSockPath(accountID)
		}
		_ = os.MkdirAll(volDir, 0o770)
		_ = os.MkdirAll(filepath.Dir(workerSock), 0o770)

		// Non-Claude providers (codex, grok, agy) run directly in-process (Magpie-style),
		// without Docker containers or netd virtual networks.
		if !provider.UsesContainer(acc.Provider) {
			// Best-effort stop of any legacy container from before the in-process migration
			// so it cannot hold the same worker.sock or volume.
			if running, rerr := orch.IsPodRunning(ctx, accountID); rerr == nil && running {
				_ = orch.StopPod(ctx, accountID)
				_ = netdClient.CloseGate(ctx, accountID, "migrated to in-process worker")
			}
			var proxyURL string
			if strings.TrimSpace(acc.EgressNodeID) != "" {
				resolved, rerr := egressMgr.ResolveProxyURL(ctx, acc.EgressNodeID)
				if rerr != nil {
					return "", "", "", errors.New("解析出口节点代理失败: " + rerr.Error())
				}
				proxyURL = resolved
			}
			hostBin := ""
			switch acc.Provider {
			case provider.ProviderGrok:
				hostBin = resolveHostToolBin("grok", acc.RuntimeVersion, "APIARY_GROK_BIN")
			case provider.ProviderAgy:
				hostBin = resolveHostToolBin("agy", acc.RuntimeVersion, "APIARY_AGY_BIN")
			}
			var installationID string
			var agyIdentity agybridge.DeviceIdentity
			switch acc.Provider {
			case provider.ProviderCodex, provider.ProviderGrok:
				id, ierr := st.GetLatestHiveIdentity(ctx, accountID)
				if ierr != nil {
					if !errors.Is(ierr, sql.ErrNoRows) {
						return "", "", "", errors.New("读取实例身份失败: " + ierr.Error())
					}
				} else if id != nil {
					installationID = strings.TrimSpace(id.ContainerUUID)
				}
			case provider.ProviderAgy:
				resolvedID, ierr := resolveAgyDeviceIdentity(ctx, *acc)
				if ierr != nil {
					return "", "", "", ierr
				}
				agyIdentity = resolvedID
			}
			if err := localWorkers.Start(localWorkerSpec{
				AccountID:      accountID,
				InstallationID: installationID,
				AgyIdentity:    agyIdentity,
				Provider:       acc.Provider,
				VolumeDir:      volDir,
				SockPath:       workerSock,
				ProxyURL:       proxyURL,
				RuntimeBin:     hostBin,
			}); err != nil {
				return "", "", "", err
			}
			return "local:" + accountID, "", workerSock, nil
		}

		// Claude Code uses strict per-account Docker container + netd frame-level isolation.
		id, netStatus, err := ensureHiveNetworkLocked(ctx, acc)
		if err != nil {
			return "", "", "", err
		}
		containerRuntimeBin := ""
		if acc.RuntimeVersion != "" {
			containerRuntimeBin = apruntime.ContainerToolBinaryPath("claude", acc.RuntimeVersion)
		} else {
			containerRuntimeBin, err = runtimeMgr.AutoClaude(ctx, claudeBin)
			if err != nil {
				_ = netdClient.CloseGate(ctx, accountID, "no compatible Claude runtime")
				return "", "", "", err
			}
		}
		memLimitM, pidsLimit := hive.PodLimitsForConcurrency(acc.MaxActiveConcurrency)
		if err := orch.StartPod(ctx, hive.PodSpec{
			AccountID:    accountID,
			Provider:     acc.Provider,
			Identity:     id,
			FrameSock:    netStatus.FrameSock,
			WorkerSock:   workerSock,
			VolumeDir:    volDir,
			ClaudeBin:    containerRuntimeBin,
			RuntimeBin:   containerRuntimeBin,
			MaxActive:    -1, // host Gateway enforces live hot-reloadable per-account concurrency; container enforces cgroup process room
			MaxParked:    max(acc.MaxParkedSlots, 16),
			MemoryLimitM: memLimitM,
			PidsLimit:    pidsLimit,
		}); err != nil {
			_ = netdClient.CloseGate(ctx, accountID, "pod start failed")
			return "", "", "", err
		}
		return hive.ContainerName(accountID), netStatus.FrameSock, workerSock, nil
	}

	ensureHivePodRunning := func(ctx context.Context, accountID string) (string, string, string, error) {
		unlock := lockAccountOp(accountID)
		defer unlock()
		return ensureHivePodRunningLocked(ctx, accountID)
	}
	startNonContainerWorker = func(ctx context.Context, accountID string, alreadyLocked bool) {
		var err error
		if alreadyLocked {
			_, _, _, err = ensureHivePodRunningLocked(ctx, accountID)
		} else {
			_, _, _, err = ensureHivePodRunning(ctx, accountID)
		}
		if err != nil {
			log.Printf("start in-process worker %s after auth failed: %v", accountID, err)
		}
	}

	// The caller holds the account lock for the probe and any teardown.
	startProbeWorker := func(ctx context.Context, accountID string) (string, bool, error) {
		running, err := isAccountWorkerRunning(ctx, accountID)
		if err != nil {
			return "", false, err
		}
		if running {
			return resolveWorkerSock(accountID), false, nil
		}
		_, _, socket, err := ensureHivePodRunningLocked(ctx, accountID)
		return socket, err == nil, err
	}
	stopTemporaryWorker := func(ctx context.Context, accountID string) {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		acc, err := st.GetHiveAccount(cleanupCtx, accountID)
		if err != nil || acc.Status == hive.StatusReady {
			return
		}
		if err := stopAccountWorker(cleanupCtx, accountID, "temporary probe complete"); err != nil {
			log.Printf("stop temporary hive %s: %v", accountID, err)
		}
	}

	trafficMeter := gateway.NewTrafficMeter()
	eventBus := newThrottledSSEHub(2 * time.Second)

	// Reconcile both containerized (claude_code) AND in-process (codex/grok/agy) workers.
	reconcileHives := func(parentCtx context.Context) {
		ctx, cancel := context.WithTimeout(parentCtx, 60*time.Second)
		defer cancel()
		accs, err := st.ListHiveAccounts(ctx, "")
		if err != nil {
			return
		}
		running := allRunningAccountIDs(ctx)
		netMap, netErr := netdClient.ListHives(ctx)
		restoredAny := false
		for _, a := range accs {
			if a.Email == "" {
				vol := a.VolumePath
				if vol == "" {
					vol = filepath.Join(dataDir, "volumes", a.ID)
				}
				switch a.Provider {
				case provider.ProviderClaudeCode:
					if vm := provider.DiscoverClaudeVolume(vol); vm.Email != "" {
						_ = st.UpdateHiveEmailIfEmpty(ctx, a.ID, vm.Email)
					}
				case provider.ProviderAgy:
					if em := agybridge.ExtractEmailFromHome(vol); em != "" {
						_ = st.UpdateHiveEmailIfEmpty(ctx, a.ID, em)
					}
				}
			}
			if a.Status == hive.StatusReady {
				alertCode := extractMetaFromFamilyLimits(a.FamilyLimitsJSON, "meta:alert_code")
				alertMsg := extractMetaFromFamilyLimits(a.FamilyLimitsJSON, "meta:alert_message")
				if alertCode != "" && gateway.ShouldAutoPauseForbidden(alertCode, alertMsg, "") && hasActiveRestrictionHold(a.FamilyLimitsJSON, time.Now()) {
					cooldownTracker.ClearAccount(a.ID)
					detail, _ := json.Marshal(map[string]string{"reason": alertCode})
					if terr := st.TransitionHiveStatus(ctx, a.ID, hive.StatusPaused, "reconcile", string(detail)); terr == nil {
						a.Status = hive.StatusPaused
						restoredAny = true
					}
				}
			}
			if a.Status == hive.StatusPaused && running[a.ID] {
				unlock := lockAccountOp(a.ID)
				cur, err := st.GetHiveAccount(ctx, a.ID)
				act, prk := loadTracker.Counts(a.ID)
				if err == nil && cur.Status == hive.StatusPaused && act == 0 && prk == 0 {
					stopTemporaryWorker(ctx, a.ID)
				}
				unlock()
			}
			if a.Status != hive.StatusReady || !hasRequiredEgress(a) {
				continue
			}
			if !running[a.ID] {
				unlock := lockAccountOp(a.ID)
				current, err := st.GetHiveAccount(ctx, a.ID)
				if err == nil && current.Status == hive.StatusReady {
					if _, started, err := startProbeWorker(ctx, a.ID); err != nil {
						log.Printf("auto-reconcile hive %s failed: %v", a.ID, err)
					} else if started {
						if provider.UsesContainer(a.Provider) {
							log.Printf("auto-reconcile started container %s", hive.ContainerName(a.ID))
						} else {
							log.Printf("auto-reconcile started in-process worker %s (%s)", a.ID, a.Provider)
						}
						restoredAny = true
					}
				}
				unlock()
				continue
			}
			if !provider.UsesContainer(a.Provider) || netErr != nil {
				continue
			}
			ns, exists := netMap[a.ID]
			if !exists || !ns.GateOpen {
				unlock := lockAccountOp(a.ID)
				curAcc, gerr := st.GetHiveAccount(ctx, a.ID)
				if gerr == nil && curAcc.Status == hive.StatusReady && hasRequiredEgress(*curAcc) {
					if _, _, nerr := ensureHiveNetworkLocked(ctx, curAcc); nerr != nil {
						log.Printf("auto-reconcile netd network for running hive %s failed: %v", a.ID, nerr)
					} else {
						log.Printf("auto-reconcile restored netd virtual network & gate for running hive %s", a.ID)
						restoredAny = true
					}
				}
				unlock()
			}
		}
		if restoredAny {
			loadTracker.Signal()
			eventBus.Broadcast("refresh")
		}
	}

	var initialReconcileDone atomic.Bool
	go func() {
		reconcileHives(bgCtx)
		initialReconcileDone.Store(true)
	}()
	go func() {
		_, _ = codexbridge.RefreshLatestCodexVersion(bgCtx)
	}()

	// Periodic cooldown recovery, netd/container reconciliation, and log pruning loop.
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		var ticks int
		var usage usagePoller
		for {
			select {
			case <-bgCtx.Done():
				return
			case <-ticker.C:
				ticks++
				if ticks%720 == 0 {
					go func() {
						_, _ = codexbridge.RefreshLatestCodexVersion(bgCtx)
					}()
				}
				reconcileHives(bgCtx)
				if n, err := st.RecoverExpiredCooldowns(bgCtx); err == nil && n > 0 {
					loadTracker.Signal()
					eventBus.Broadcast("refresh")
				}
				// Periodically refresh real-time quota usage for READY non-container hives
				// (first run at ~30s after startup, then every 10 minutes) so 5h/7d percentages
				// and per-pool exhaustion stay accurate even when upstream headers omit them.
				if ticks%20 == 1 {
					go func() {
						rctx, rcancel := context.WithTimeout(bgCtx, 2*time.Minute)
						defer rcancel()
						accs, aerr := st.ListHiveAccounts(rctx, "")
						if aerr != nil {
							return
						}
						updated := usage.poll(rctx, accs, func(a store.HiveAccount) bool {
							if a.Provider == provider.ProviderAgy && a.Status == hive.StatusAuthExpired {
								unlock := lockAccountOp(a.ID)
								defer unlock()
								current, err := st.GetHiveAccount(rctx, a.ID)
								if err != nil || current.Status != hive.StatusAuthExpired || !hasRequiredEgress(*current) {
									return false
								}
								_, started, err := startProbeWorker(rctx, a.ID)
								if err != nil {
									return false
								}
								if started {
									defer stopTemporaryWorker(rctx, a.ID)
								}
								a = *current
							}
							return refreshWorkerUsageWithSocket(rctx, dataDir, resolveWorkerSock(a.ID), st, cooldownTracker, a)
						})
						if updated {
							eventBus.Broadcast("refresh")
						}
					}()
				}
				if ticks%120 == 0 {
					_, _ = st.PruneOldLogs(bgCtx, 30*24*time.Hour)
				}
			}
		}
	}()

	initialGuardCfg := guard.Config{
		SemanticAPIURL:     os.Getenv("APIARY_SEMANTIC_API_URL"),
		SemanticAPIKey:     os.Getenv("APIARY_SEMANTIC_API_KEY"),
		SemanticModel:      envOr("APIARY_SEMANTIC_MODEL", "deepseek-chat"),
		SemanticShadowMode: strings.EqualFold(os.Getenv("APIARY_SEMANTIC_SHADOW"), "true"),
	}
	if encCfg, ok, err := st.GetSetting(bgCtx, "guard.semantic"); err == nil && ok && encCfg != "" {
		if rawJSON, derr := box.Open(encCfg); derr == nil {
			var saved persistedGuardConfig
			if json.Unmarshal(rawJSON, &saved) == nil {
				initialGuardCfg.SemanticMode = saved.Mode
				initialGuardCfg.SemanticAPIURL = saved.APIURL
				initialGuardCfg.SemanticAPIKey = saved.APIKey
				if saved.Model != "" {
					initialGuardCfg.SemanticModel = saved.Model
				}
			}
		}
	}
	g := guard.New(initialGuardCfg)

	safeAccountSubdir := func(rootDir, accountID, candidate string) (string, bool) {
		if !isValidResourceID(accountID) {
			return "", false
		}
		absRoot, err := filepath.Abs(rootDir)
		if err != nil {
			return "", false
		}
		target := candidate
		if strings.TrimSpace(target) == "" {
			target = filepath.Join(absRoot, accountID)
		}
		absTarget, err := filepath.Abs(target)
		if err != nil {
			return "", false
		}
		if filepath.Dir(absTarget) != absRoot || filepath.Base(absTarget) != accountID {
			return "", false
		}
		if fi, lerr := os.Lstat(absTarget); lerr == nil && fi.Mode()&os.ModeSymlink != 0 {
			return "", false
		}
		return absTarget, true
	}

	resolveVolumeDir := func(a store.HiveAccount) string {
		canonical := filepath.Join(dataDir, "volumes", a.ID)
		if a.VolumePath != "" {
			if safe, ok := safeAccountSubdir(filepath.Join(dataDir, "volumes"), a.ID, a.VolumePath); ok {
				return safe
			}
		}
		return canonical
	}

	mux := http.NewServeMux()
	probes := &qualityService{
		ctx:        bgCtx,
		store:      st,
		load:       loadTracker,
		lock:       lockAccountOp,
		start:      startProbeWorker,
		stop:       stopTemporaryWorker,
		running:    localWorkers.IsRunning,
		socketPath: resolveWorkerSock,
	}
	probes.register(mux)
	defer func() { bgCancel(); probes.wg.Wait() }()
	var draining atomic.Bool
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if draining.Load() {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status":   "draining",
				"service":  "apiary-server",
				"instance": instanceID,
				"ready":    false,
				"time":     time.Now().UTC().Format(time.RFC3339),
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":   "ok",
			"service":  "apiary-server",
			"instance": instanceID,
			"ready":    initialReconcileDone.Load(),
			"time":     time.Now().UTC().Format(time.RFC3339),
		})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if draining.Load() || !initialReconcileDone.Load() {
			status := "starting"
			if draining.Load() {
				status = "draining"
			}
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status":   status,
				"service":  "apiary-server",
				"instance": instanceID,
				"ready":    false,
				"time":     time.Now().UTC().Format(time.RFC3339),
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":   "ready",
			"service":  "apiary-server",
			"instance": instanceID,
			"ready":    true,
			"time":     time.Now().UTC().Format(time.RFC3339),
		})
	})

	// Replace a cached token manager only under the operation lock and load
	// fence. A new subscription must never inherit the previous probes or holds.
	installCodex := func(ctx context.Context, id, dir string, next *codexbridge.Credentials, save func() error) error {
		if err := recoverSubscription(ctx, st, id, dir); err != nil {
			return err
		}
		prev, _ := codexbridge.LoadCredentials(dir)
		same := prev != nil && sameSubscription(prev, next)
		if err := localWorkers.Stop(id); err != nil {
			return err
		}
		ctx = context.WithoutCancel(ctx)
		if !same {
			probes.mu.Lock()
			probes.cancelLocked(id)
			probes.mu.Unlock()
			if err := replaceSubscription(ctx, st, id, dir, save); err != nil {
				return err
			}
		} else if err := save(); err != nil {
			return err
		}
		if next.Email != "" || !same {
			return st.SetHiveEmail(ctx, id, next.Email)
		}
		return nil
	}
	cancelAgyTelemetry := func(accountID string) {
		if prev, ok := agyTelemetryCancels.LoadAndDelete(accountID); ok {
			if prevCancel, ok := prev.(context.CancelFunc); ok {
				prevCancel()
			}
		}
	}

	// Best-effort cloud telemetry opt-out after installing a new Agy credential.
	// Runs asynchronously so login/import never blocks on network latency.
	scheduleAgyTelemetryDisable := func(acc store.HiveAccount) {
		volDir := resolveVolumeDir(acc)
		agyBin := resolveHostToolBin("agy", acc.RuntimeVersion, "APIARY_AGY_BIN")
		if agyBin == "" || volDir == "" {
			return
		}
		tCtx, cancel := context.WithTimeout(bgCtx, 45*time.Second)
		if prev, loaded := agyTelemetryCancels.Swap(acc.ID, cancel); loaded {
			if prevCancel, ok := prev.(context.CancelFunc); ok {
				prevCancel()
			}
		}
		go func() {
			defer func() {
				agyTelemetryCancels.CompareAndDelete(acc.ID, cancel)
				cancel()
			}()
			var proxyURL string
			if strings.TrimSpace(acc.EgressNodeID) != "" {
				resolved, rerr := egressMgr.ResolveProxyURL(tCtx, acc.EgressNodeID)
				if rerr != nil {
					log.Printf("agy telemetry auto-disable skipped for %s: resolve proxy: %v", acc.ID, rerr)
					return
				}
				proxyURL = resolved
			}
			agyDevID, idErr := resolveAgyDeviceIdentity(tCtx, acc)
			if idErr != nil {
				log.Printf("agy telemetry auto-disable skipped for %s: resolve identity: %v", acc.ID, idErr)
				return
			}
			changed, derr := agybridge.DisableAccountTelemetryWithIdentity(tCtx, agyBin, volDir, proxyURL, agyDevID)
			if derr != nil {
				log.Printf("agy telemetry auto-disable failed for %s: %v", acc.ID, derr)
				return
			}
			if changed {
				log.Printf("agy telemetry auto-disabled for %s", acc.ID)
			} else {
				log.Printf("agy telemetry already disabled or unavailable for %s", acc.ID)
			}
		}()
	}

	// The caller holds the account operation lock and has fenced live requests.
	installAgyCredential := func(w http.ResponseWriter, ctx context.Context, acc store.HiveAccount, raw []byte) bool {
		email := agybridge.CredentialEmail(raw)
		if email != "" {
			dup, err := st.FindDuplicateHiveByEmail(ctx, provider.ProviderAgy, email, acc.ID)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return false
			}
			if dup != nil {
				writeJSON(w, http.StatusConflict, map[string]any{
					"error":               fmt.Sprintf("该账号（%s）已存在于实例 %s 中，请在原实例重新授权", email, dup.ID),
					"code":                "duplicate_account",
					"existing_account_id": dup.ID,
				})
				return false
			}
		}
		if err := localWorkers.Stop(acc.ID); err != nil {
			writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error()})
			return false
		}
		if err := agybridge.ImportOAuthToken(resolveVolumeDir(acc), raw); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return false
		}
		if err := st.SetHiveEmail(context.WithoutCancel(ctx), acc.ID, email); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return false
		}
		scheduleAgyTelemetryDisable(acc)
		return true
	}

	isServableStatus := func(st hive.Status) bool {
		switch st {
		case hive.StatusReady, hive.StatusCooldown, hive.StatusResting, hive.StatusDraining:
			return true
		default:
			return false
		}
	}

	// buildModelCatalog lists models for one group: groupID "" means ungrouped hives only, unless
	// allGroups is set (admin catalog). Gated-model knowledge is scoped to the same group.
	buildModelCatalog := func(ctx context.Context, prov provider.ProviderName, groupID string, allGroups, servedOnly bool) ([]provider.ModelOption, error) {
		base := provider.BuiltinModels(prov)
		allAccs, err := st.ListHiveAccounts(ctx, prov)
		if err != nil {
			return nil, err
		}
		seen := make(map[string]int, len(base)+8)
		out := make([]provider.ModelOption, 0, len(base)+8)
		for _, m := range base {
			seen[m.ID] = len(out)
			out = append(out, m)
		}
		type acctEntitlement struct {
			allowed []string
			extra   []string
			denied  []string
		}
		var activeEnts []acctEntitlement
		var knownGated []string
		seenGated := make(map[string]bool)
		wantGroup := strings.TrimSpace(groupID)
		for _, a := range allAccs {
			if !allGroups && a.GroupID != wantGroup {
				continue
			}
			var extraIDs, denied []string
			if a.Provider == provider.ProviderClaudeCode {
				vm := provider.DiscoverClaudeVolume(resolveVolumeDir(a))
				denied = vm.DeniedModels
				for _, xm := range vm.ExtraModels {
					extraIDs = append(extraIDs, xm.ID)
					if !seenGated[xm.ID] {
						seenGated[xm.ID] = true
						knownGated = append(knownGated, xm.ID)
					}
					if _, ok := seen[xm.ID]; !ok {
						seen[xm.ID] = len(out)
						out = append(out, xm)
					}
				}
			}
			for _, id := range a.AllowedModels {
				if !provider.IsLiteralModelID(id) {
					continue
				}
				if _, ok := seen[id]; !ok {
					seen[id] = len(out)
					out = append(out, provider.ModelOption{
						ID:     id,
						Name:   id,
						Family: provider.ModelFamily(id),
					})
				}
			}
			if isServableStatus(a.Status) && hasRequiredEgress(a) {
				activeEnts = append(activeEnts, acctEntitlement{
					allowed: a.AllowedModels,
					extra:   extraIDs,
					denied:  denied,
				})
			}
		}
		if !servedOnly {
			return out, nil
		}
		if len(activeEnts) == 0 {
			return []provider.ModelOption{}, nil
		}
		filtered := make([]provider.ModelOption, 0, len(out))
		for _, m := range out {
			for _, ent := range activeEnts {
				serves := false
				if prov == provider.ProviderClaudeCode {
					serves = provider.AccountServesClaudeModel(ent.allowed, ent.extra, ent.denied, knownGated, m.ID)
				} else {
					serves = provider.AccountServesModel(ent.allowed, ent.denied, m.ID)
				}
				if serves {
					if m.Provider == "" {
						m.Provider = prov
					}
					filtered = append(filtered, m)
					break
				}
			}
		}
		return filtered, nil
	}

	workerFwd, purgeForwardClient := gateway.NewManagedUnixWorkerForwarderWithResolver(resolveWorkerSock)

	pauseAccountAsync := func(ctx context.Context, accountID, reason, stopMsg string) {
		cooldownTracker.ClearAccount(accountID)
		detail, _ := json.Marshal(map[string]string{"reason": reason})
		_ = st.TransitionHiveStatus(ctx, accountID, hive.StatusPaused, "gateway", string(detail))
		if act, prk := loadTracker.Counts(accountID); act == 0 && prk == 0 {
			go func(id, msg string) {
				sctx, cancel := context.WithTimeout(bgCtx, 15*time.Second)
				defer cancel()
				unlock := lockAccountOp(id)
				defer unlock()
				cur, gerr := st.GetHiveAccount(sctx, id)
				a, p := loadTracker.Counts(id)
				if gerr == nil && cur != nil && cur.Status == hive.StatusPaused && a == 0 && p == 0 {
					_ = stopAccountWorker(sctx, id, msg)
				}
			}(accountID, stopMsg)
		}
	}

	// Data Plane (/v1/messages, /v1/chat/completions, /v1/responses, /v1/models)
	gw := &gateway.Gateway{
		Store:          st,
		Guard:          g,
		Strategy:       strategy,
		LoadTracker:    loadTracker,
		Traffic:        trafficMeter,
		Forward:        workerFwd,
		OnPurgeAccount: purgeForwardClient,
		ModelsFunc: func(ctx context.Context) ([]provider.ModelOption, error) {
			var all []provider.ModelOption
			for _, p := range provider.WorkerProviders() {
				ms, err := buildModelCatalog(ctx, p, "", false, true)
				if err == nil {
					all = append(all, ms...)
				}
			}
			return all, nil
		},
		ModelsForGroupFunc: func(ctx context.Context, groupID string) ([]provider.ModelOption, error) {
			var all []provider.ModelOption
			for _, p := range provider.WorkerProviders() {
				ms, err := buildModelCatalog(ctx, p, groupID, false, true)
				if err == nil {
					all = append(all, ms...)
				}
			}
			return all, nil
		},
		SeatsFunc: func(ctx context.Context) ([]scheduler.Seat, error) {
			accs, err := st.ListHiveAccounts(ctx, "")
			if err != nil {
				return nil, err
			}
			netMap, netReachable := netdClient.ListHivesCached(ctx)
			volSnaps := make([]provider.ClaudeVolumeModels, len(accs))
			// Gated-model knowledge is scoped per group so one contributor group's catalog never
			// changes routing in another group.
			knownGatedByGroup := make(map[string][]string)
			seenGated := make(map[string]map[string]bool)
			for i, a := range accs {
				if a.Provider == provider.ProviderClaudeCode {
					vm := provider.DiscoverClaudeVolume(resolveVolumeDir(a))
					volSnaps[i] = vm
					for _, xm := range vm.ExtraModels {
						if seenGated[a.GroupID] == nil {
							seenGated[a.GroupID] = make(map[string]bool)
						}
						if !seenGated[a.GroupID][xm.ID] {
							seenGated[a.GroupID][xm.ID] = true
							knownGatedByGroup[a.GroupID] = append(knownGatedByGroup[a.GroupID], xm.ID)
						}
					}
				}
			}
			seats := make([]scheduler.Seat, 0, len(accs))
			for i, a := range accs {
				act, prk := loadTracker.Counts(a.ID)
				var extraIDs, deniedModels []string
				if a.Provider == provider.ProviderClaudeCode {
					vm := volSnaps[i]
					deniedModels = vm.DeniedModels
					if len(vm.ExtraModels) > 0 {
						extraIDs = make([]string, 0, len(vm.ExtraModels))
						for _, xm := range vm.ExtraModels {
							extraIDs = append(extraIDs, xm.ID)
						}
					}
				}
				netGateDown := provider.UsesContainer(a.Provider) && (!netReachable || !netMap[a.ID].GateOpen)
				seat := a.RoutingSeat()
				seat.NoEgress = seat.NoEgress || netGateDown
				seat.ActiveConcurrency = act
				seat.ParkedSlots = prk
				seat.ExtraModels = extraIDs
				seat.DeniedModels = deniedModels
				seat.KnownGatedModels = knownGatedByGroup[a.GroupID]
				seats = append(seats, seat)
			}
			return seats, nil
		},
		OnCodexSignInRejected: func(ctx context.Context, id, mark string) {
			v := signInRejection{account: id, dir: filepath.Join(dataDir, "volumes", id), provider: provider.ProviderCodex, mark: mark}
			if v.expire(ctx, st, cooldownTracker, "gateway", `{"reason":"upstream_401"}`) {
				eventBus.Broadcast("refresh")
			}
		},
		OnUpstreamStatusDetail: func(ctx context.Context, accountID, model string, statusCode int, errCode string, retryAfter time.Duration) {
			var (
				accLoaded bool
				cachedAcc *store.HiveAccount
			)
			resolveAccount := func() *store.HiveAccount {
				if !accLoaded {
					accLoaded = true
					if acc, err := st.GetHiveAccount(ctx, accountID); err == nil {
						cachedAcc = acc
					}
				}
				return cachedAcc
			}
			resolvePool := func() string {
				pool := provider.ModelFamily(model)
				if acc := resolveAccount(); acc != nil {
					pool = accountModelPool(*acc, model)
				}
				return pool
			}
			switch {
			case statusCode >= 200 && statusCode < 300:
				pool := resolvePool()
				cooldownTracker.RecordSuccess(accountID, pool)
				if cleared, err := st.ClearFamilyCooldown(ctx, accountID, pool); err == nil && cleared {
					loadTracker.Signal()
					eventBus.Broadcast("refresh")
				}
			case statusCode == http.StatusUnauthorized:
				// Match Magpie claude_auth.go: ignore stale 401 if credentials were refreshed/re-authed
				// within the last 15 seconds while this request was in flight.
				if acc, gerr := st.GetHiveAccount(ctx, accountID); gerr == nil && acc != nil {
					if acc.Provider == provider.ProviderGrok && errCode == "sign_in_unrenewed" {
						return
					}
					if credentialsRecentlyUpdated(acc.Provider, resolveVolumeDir(*acc), 15*time.Second) {
						return
					}
				}
				cooldownTracker.ClearAccount(accountID)
				_ = st.TransitionHiveStatus(ctx, accountID, hive.StatusAuthExpired, "gateway", `{"reason":"upstream_401"}`)
				eventBus.Broadcast("refresh")
			case errCode == "agy_credits_low":
				// Antigravity AI credits exhaustion affects every model pool on the account (Magpie 99c51dc80).
				_ = st.RecordAccountCooldown(ctx, accountID, creditExhaustedCooldown)
				eventBus.Broadcast("refresh")
			case errCode == "agy_model_unserved":
				// Magpie provider.ModelUnserved (agy-tui 0.1.100): rest only this model on this account
				// for 24h so other models in the same pool continue serving cleanly.
				if norm := provider.NormalizeModelID(model); norm != "" {
					_ = st.RecordFamilyCooldown(ctx, accountID, "unserved:"+norm, 24*time.Hour)
					eventBus.Broadcast("refresh")
				}
			case statusCode == http.StatusTooManyRequests && provider.IsFreeUsageExhausted(errCode):
				// Free-tier Grok account hit its rolling 24h cap (no active paid subscription).
				// Block pool probes immediately via quota:<pool> and auto-pause the account;
				// idle workers are stopped asynchronously (or by reconcileHives once in-flight turns finish).
				pool := resolvePool()
				_ = st.RecordFamilyCooldown(ctx, accountID, "quota:"+pool, creditExhaustedCooldown)
				pauseAccountAsync(ctx, accountID, "grok_free_usage_exhausted", "auto-paused: grok free usage exhausted")
				eventBus.Broadcast("refresh")
			case statusCode == http.StatusForbidden:
				// Fallback when OnUpstreamForbidden is not invoked directly: apply plain 403
				// backoff instead of permanently banning and killing the worker.
				pool := resolvePool()
				if dur, ok := cooldownTracker.RecordFailureWithWait(accountID, pool, statusCode, retryAfter, time.Now()); ok {
					_ = st.RecordFamilyCooldown(ctx, accountID, pool, dur)
					eventBus.Broadcast("refresh")
				}
			default:
				pool := resolvePool()
				waitHint := retryAfter
				if statusCode == http.StatusPaymentRequired {
					if acc := resolveAccount(); acc != nil && acc.Provider == provider.ProviderCodex {
						if waitHint < codexCreditExhaustedCooldown {
							waitHint = codexCreditExhaustedCooldown
						}
					}
				}
				if dur, ok := cooldownTracker.RecordFailureWithWait(accountID, pool, statusCode, waitHint, time.Now()); ok {
					// Record 402 Payment Required and explicit quota-exhausted 429s under quota:<pool>
					// so they populate Seat.ExhaustedPools and are NOT speculatively probed every 30s.
					key := pool
					if statusCode == http.StatusPaymentRequired {
						key = "quota:" + pool
					} else if statusCode == http.StatusTooManyRequests && provider.QuotaFailureStatus(errCode) != 0 {
						key = "quota:" + pool
						if dur < quotaExhaustedCooldown {
							dur = quotaExhaustedCooldown
						}
					}
					_ = st.RecordFamilyCooldown(ctx, accountID, key, dur)
					eventBus.Broadcast("refresh")
				}
			}
		},
		OnUpstreamForbidden: func(ctx context.Context, accountID, model string, class gateway.ForbiddenClass) {
			pool := provider.ModelFamily(model)
			if acc, err := st.GetHiveAccount(ctx, accountID); err == nil && acc != nil {
				pool = accountModelPool(*acc, model)
			}
			switch class {
			case gateway.ForbiddenVerify:
				// Magpie verifyRest (30m): account-wide non-probeable hold under hold:verify so
				// usage_poller/mergeAgyWindows never wipes it and it never gets hammered every 30s.
				_ = st.RecordFamilyCooldown(ctx, accountID, "hold:verify", verifyRequiredCooldown)
				eventBus.Broadcast("refresh")
			case gateway.ForbiddenNotEligible:
				// Ineligible account (e.g. agy_not_eligible / location check): hold 24h without
				// auto-pausing so it stops waking up every 2h while still recovering if eligibility changes.
				_ = st.RecordFamilyCooldown(ctx, accountID, "hold:not_eligible", notEligibleAccountCooldown)
				eventBus.Broadcast("refresh")
			case gateway.ForbiddenRestricted:
				// Magpie restrictedRest (2h): account-wide non-probeable hold under hold:restricted
				// (blocks all pools on a ToS-suspended account; auto-recovers on expiry or manual Clear Cooldown).
				_ = st.RecordFamilyCooldown(ctx, accountID, "hold:restricted", restrictedAccountCooldown)
				eventBus.Broadcast("refresh")
			default:
				// Plain 403: short exponential backoff; undone via OnUnforbid if a sibling account
				// refuses the same request alike.
				if dur, ok := cooldownTracker.RecordFailure(accountID, pool, http.StatusForbidden, time.Now()); ok {
					_ = st.RecordFamilyCooldown(ctx, accountID, pool, dur)
					eventBus.Broadcast("refresh")
				}
			}
		},
		OnUnforbid: func(ctx context.Context, accountID, model string) {
			pool := provider.ModelFamily(model)
			if acc, err := st.GetHiveAccount(ctx, accountID); err == nil && acc != nil {
				pool = accountModelPool(*acc, model)
			}
			cooldownTracker.UndoFailure(accountID, pool)
			if cleared, err := st.ClearFamilyCooldown(ctx, accountID, pool); err == nil && cleared {
				loadTracker.Signal()
				eventBus.Broadcast("refresh")
			}
		},
		OnAccountAlert: func(ctx context.Context, accountID, alertCode, alertMessage string) {
			if changed, err := st.SetAccountAlertChanged(ctx, accountID, alertCode, alertMessage); err == nil && changed {
				eventBus.Broadcast("refresh")
			}
			// Auto-pause permanently disabled or ineligible accounts (e.g. Google ToS violation,
			// #3501 license invalid, deactivated workspace, agy_not_eligible location/account check)
			// so the UI does not keep displaying them as enabled and workers stop retrying them.
			if alertCode != "" && gateway.ShouldAutoPauseForbidden(alertCode, alertMessage, "") {
				pauseAccountAsync(ctx, accountID, alertCode, "auto-paused: "+alertCode)
				eventBus.Broadcast("refresh")
			}
		},
		OnQuotaUpdate: func(ctx context.Context, accountID string, rep *provider.UsageReport) {
			if rep == nil {
				return
			}
			var prov provider.ProviderName
			if acc, err := st.GetHiveAccount(ctx, accountID); err == nil && acc != nil {
				prov = acc.Provider
			}
			_ = st.MergeHiveQuotaReport(ctx, accountID, prov, rep)
			eventBus.Broadcast("refresh")
		},
	}
	gw.Register(mux)

	// Admin API
	mux.HandleFunc("/api/v1/overview", func(w http.ResponseWriter, r *http.Request) {
		stats, err := st.Overview(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		accs, err := st.ListHiveAccounts(r.Context(), "")
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		now := time.Now()
		hivesTotal := len(accs)
		var hivesReady, hivesAvailable, hivesCooldown, maxConcurrency, maxParked int
		for _, a := range accs {
			if a.Status == hive.StatusReady {
				hivesReady++
			}
			var cdUntil time.Time
			if a.CooldownUntil != "" {
				cdUntil, _ = time.Parse(time.RFC3339, a.CooldownUntil)
			}
			inFamCooldown := false
			if a.FamilyLimitsJSON != "" && a.FamilyLimitsJSON != "{}" {
				var rawFam map[string]string
				if json.Unmarshal([]byte(a.FamilyLimitsJSON), &rawFam) == nil {
					for _, ts := range rawFam {
						if t, terr := time.Parse(time.RFC3339, ts); terr == nil && t.After(now) {
							inFamCooldown = true
							break
						}
					}
				}
			}
			inGlobalCooldown := a.Status == hive.StatusCooldown || cdUntil.After(now)
			if inGlobalCooldown || inFamCooldown {
				hivesCooldown++
			}
			quotaExhausted := a.Quota5hUsedPct >= 100 || a.Quota7dUsedPct >= 100
			if a.Status == hive.StatusReady && hasRequiredEgress(a) && !inGlobalCooldown && !inFamCooldown && !quotaExhausted {
				hivesAvailable++
				act, _ := loadTracker.Counts(a.ID)
				if a.MaxActiveConcurrency > 0 {
					maxConcurrency += a.MaxActiveConcurrency
				} else {
					maxConcurrency += max(20, act)
				}
				maxParked += max(a.MaxParkedSlots, 16)
			}
		}
		totalActive, totalParked := loadTracker.Totals()
		snap := trafficMeter.Snapshot(now)
		writeJSON(w, http.StatusOK, map[string]any{
			"node_mode":         "single-host-high-density",
			"hives_total":       hivesTotal,
			"hives_ready":       hivesReady,
			"hives_available":   hivesAvailable,
			"hives_cooldown":    hivesCooldown,
			"active_concurrent": totalActive,
			"max_concurrency":   maxConcurrency,
			"queued_requests":   loadTracker.QueuedCount(),
			"parked_slots":      totalParked,
			"max_parked_slots":  maxParked,
			"rpm":               snap.RPM,
			"tpm_total":         snap.TPMTotal,
			"tpm_uncached":      snap.TPMUncached,
			"guard_blocks_24h":  stats.GuardBlocks24h,
			"netd_connected":    netdClient.Healthy(r.Context()),
		})
	})

	mux.HandleFunc("/api/v1/models/catalog", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		claudeModels, _ := buildModelCatalog(r.Context(), provider.ProviderClaudeCode, "", true, false)
		codexModels := codexbridge.SharedCodexModels()
		if accs, err := st.ListHiveAccounts(r.Context(), provider.ProviderCodex); err == nil {
			if stored := storedCodexModelOptions(accs); len(stored) > 0 {
				codexModels = codexbridge.MergeCodexModelLists(codexModels, stored)
			}
		}
		if codexModels == nil {
			codexModels = []provider.ModelOption{}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"providers": []map[string]any{
				{"id": string(provider.ProviderClaudeCode), "name": "Claude Code（Anthropic Pro / Max 订阅）", "supported": true},
				{"id": string(provider.ProviderCodex), "name": "OpenAI Codex（ChatGPT Plus / Pro 订阅）", "supported": true},
				{"id": string(provider.ProviderGrok), "name": "Grok Build（SuperGrok / X Premium+ 订阅）", "supported": true},
				{"id": string(provider.ProviderAgy), "name": "Antigravity TUI（Google agy 交互订阅）", "supported": true},
			},
			"models": map[string]any{
				string(provider.ProviderClaudeCode): claudeModels,
				string(provider.ProviderCodex):      codexModels,
				string(provider.ProviderGrok):       provider.BuiltinModels(provider.ProviderGrok),
				string(provider.ProviderAgy):        provider.BuiltinModels(provider.ProviderAgy),
			},
		})
	})

	mux.HandleFunc("/api/v1/hives", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			prov := provider.ProviderName(strings.TrimSpace(r.URL.Query().Get("provider")))
			groupID := strings.TrimSpace(r.URL.Query().Get("group_id"))
			items, err := st.ListHiveAccountsByGroup(r.Context(), prov, groupID)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			runningMap := allRunningAccountIDs(r.Context())
			type hiveListItem struct {
				store.HiveAccount
				ContainerRunning bool     `json:"container_running"`
				ActiveRequests   int      `json:"active_requests"`
				ParkedRequests   int      `json:"parked_requests"`
				DiscoveredModels []string `json:"discovered_models"`
				AuthMode         string   `json:"auth_mode,omitempty"`
				PlanType         string   `json:"plan_type,omitempty"`
				AlertCode        string   `json:"alert_code,omitempty"`
				AlertMessage     string   `json:"alert_message,omitempty"`
			}
			respItems := make([]hiveListItem, 0, len(items))
			for _, it := range items {
				act, prk := loadTracker.Counts(it.ID)
				discovered := []string{}
				planType := ""
				authMode := ""
				volDir := resolveVolumeDir(it)
				if it.Provider == provider.ProviderClaudeCode {
					vm := provider.DiscoverClaudeVolume(volDir)
					if it.Email == "" && vm.Email != "" {
						it.Email = vm.Email
					}
					planType = strings.TrimSpace(vm.PlanType)
					authMode = authpool.VolumeAuthMode(volDir)
					if len(vm.ExtraModels) > 0 {
						discovered = make([]string, 0, len(vm.ExtraModels))
						for _, xm := range vm.ExtraModels {
							discovered = append(discovered, xm.ID)
						}
					}
				} else if it.Provider == provider.ProviderCodex {
					if creds, cerr := codexbridge.LoadCredentials(volDir); cerr == nil && creds != nil {
						if it.Email == "" && creds.Email != "" {
							it.Email = creds.Email
						}
						planType = strings.TrimSpace(creds.Plan)
						authMode = strings.TrimSpace(creds.AuthMode)
					}
					if livePlan := extractMetaFromFamilyLimits(it.FamilyLimitsJSON, "meta:plan_type"); livePlan != "" {
						planType = livePlan
					}
				} else if it.Provider == provider.ProviderAgy && it.Email == "" {
					if em := agybridge.ExtractEmailFromHome(volDir); em != "" {
						it.Email = em
					}
				}
				respItems = append(respItems, hiveListItem{
					HiveAccount:      it,
					ContainerRunning: runningMap[it.ID],
					ActiveRequests:   act,
					ParkedRequests:   prk,
					DiscoveredModels: discovered,
					AuthMode:         authMode,
					PlanType:         planType,
					AlertCode:        extractMetaFromFamilyLimits(it.FamilyLimitsJSON, "meta:alert_code"),
					AlertMessage:     extractMetaFromFamilyLimits(it.FamilyLimitsJSON, "meta:alert_message"),
				})
			}
			writeJSON(w, http.StatusOK, map[string]any{"items": respItems})
		case http.MethodPost:
			var req struct {
				ID                   string                `json:"id"`
				Provider             provider.ProviderName `json:"provider"`
				GroupID              string                `json:"group_id"`
				Label                string                `json:"label"`
				Email                string                `json:"email"`
				EgressNodeID         string                `json:"egress_node_id"`
				Timezone             string                `json:"tz"`
				Lang                 string                `json:"lang"`
				MaxActiveConcurrency *int                  `json:"max_active_concurrency"`
				AllowedModels        []string              `json:"allowed_models"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			if req.Provider == "" {
				req.Provider = provider.ProviderClaudeCode
			}
			if !slices.Contains(provider.WorkerProviders(), req.Provider) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "不支持的订阅平台: " + string(req.Provider)})
				return
			}
			req.ID = strings.TrimSpace(req.ID)
			if req.ID == "" {
				var rnd [4]byte
				_, _ = rand.Read(rnd[:])
				pfx := string(req.Provider)
				if req.Provider == provider.ProviderClaudeCode {
					pfx = "claude"
				}
				req.ID = pfx + "-" + hex.EncodeToString(rnd[:])
			}
			if !isValidResourceID(req.ID) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid hive id: must match ^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$"})
				return
			}
			if em := strings.TrimSpace(req.Email); strings.Contains(em, "@") {
				if dup, derr := st.FindDuplicateHiveByEmail(r.Context(), req.Provider, em, req.ID); derr == nil && dup != nil {
					writeJSON(w, http.StatusConflict, map[string]any{
						"error":               fmt.Sprintf("该账号（%s）已存在于实例 %s 中，请勿重复接入；如需更新登录态请对原实例重新授权", em, dup.ID),
						"code":                "duplicate_account",
						"existing_account_id": dup.ID,
					})
					return
				}
			}
			if strings.TrimSpace(req.Label) == "" {
				req.Label = req.ID
			}
			req.GroupID = strings.TrimSpace(req.GroupID)
			if !isValidGroupID(req.GroupID) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid group_id"})
				return
			}
			if req.MaxActiveConcurrency != nil && (*req.MaxActiveConcurrency < 0 || *req.MaxActiveConcurrency > 20) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "max_active_concurrency 需在 0（不限）至 20 之间"})
				return
			}
			if req.EgressNodeID != "" && !isValidResourceID(req.EgressNodeID) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid egress_node_id"})
				return
			}
			normalizedModels, err := provider.NormalizeModelList(req.AllowedModels)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			if req.EgressNodeID != "" && (strings.TrimSpace(req.Timezone) == "" || strings.TrimSpace(req.Lang) == "") {
				if egNode, nerr := st.GetEgressNode(r.Context(), req.EgressNodeID); nerr == nil && egNode != nil {
					if strings.TrimSpace(req.Timezone) == "" {
						req.Timezone = egNode.Timezone
					}
					if strings.TrimSpace(req.Lang) == "" {
						req.Lang = egNode.Lang
					}
				}
			}
			id, err := identity.Generate(1, req.Timezone, req.Lang)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			acc := store.HiveAccount{
				ID:            req.ID,
				Provider:      req.Provider,
				GroupID:       req.GroupID,
				Label:         req.Label,
				Email:         req.Email,
				Status:        hive.StatusNeedAuth,
				EgressNodeID:  req.EgressNodeID,
				AllowedModels: normalizedModels,
			}
			if req.MaxActiveConcurrency != nil {
				if *req.MaxActiveConcurrency == 0 {
					acc.MaxActiveConcurrency = store.UnlimitedConcurrencySentinel
				} else {
					acc.MaxActiveConcurrency = *req.MaxActiveConcurrency
				}
			}
			if err := st.CreateHiveAccount(r.Context(), acc, id, "admin"); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			if acc.MaxActiveConcurrency == store.UnlimitedConcurrencySentinel {
				acc.MaxActiveConcurrency = 0
			} else if acc.MaxActiveConcurrency <= 0 {
				acc.MaxActiveConcurrency = 2
			}
			writeJSON(w, http.StatusCreated, map[string]any{"account": acc, "identity": id})
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/api/v1/hives/", func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, "/api/v1/hives/")
		parts := strings.Split(strings.Trim(rest, "/"), "/")
		if len(parts) == 0 || !isValidResourceID(parts[0]) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid hive account id"})
			return
		}
		accountID := parts[0]
		if len(parts) == 1 && r.Method == http.MethodGet {
			acc, err := st.GetHiveAccount(r.Context(), accountID)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
					return
				}
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			runningMap := allRunningAccountIDs(r.Context())
			act, prk := loadTracker.Counts(accountID)
			volDir := resolveVolumeDir(*acc)
			discovered := []string{}
			planType := ""
			if acc.Provider == provider.ProviderClaudeCode {
				vm := provider.DiscoverClaudeVolume(volDir)
				if acc.Email == "" && vm.Email != "" {
					acc.Email = vm.Email
				}
				planType = strings.TrimSpace(vm.PlanType)
				for _, xm := range vm.ExtraModels {
					discovered = append(discovered, xm.ID)
				}
			} else if acc.Provider == provider.ProviderCodex {
				if creds, cerr := codexbridge.LoadCredentials(volDir); cerr == nil && creds != nil {
					if acc.Email == "" && creds.Email != "" {
						acc.Email = creds.Email
					}
					planType = strings.TrimSpace(creds.Plan)
				}
				if livePlan := extractMetaFromFamilyLimits(acc.FamilyLimitsJSON, "meta:plan_type"); livePlan != "" {
					planType = livePlan
				}
			} else if acc.Provider == provider.ProviderAgy && acc.Email == "" {
				if em := agybridge.ExtractEmailFromHome(volDir); em != "" {
					acc.Email = em
				}
			}
			authMode := authpool.VolumeAuthMode(volDir)
			if acc.Provider == provider.ProviderCodex {
				if creds, cerr := codexbridge.LoadCredentials(volDir); cerr == nil && creds != nil {
					authMode = strings.TrimSpace(creds.AuthMode)
				}
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"account":           acc,
				"container_running": runningMap[accountID],
				"active_requests":   act,
				"parked_requests":   prk,
				"discovered_models": discovered,
				"auth_mode":         authMode,
				"plan_type":         planType,
				"alert_code":        extractMetaFromFamilyLimits(acc.FamilyLimitsJSON, "meta:alert_code"),
				"alert_message":     extractMetaFromFamilyLimits(acc.FamilyLimitsJSON, "meta:alert_message"),
			})
			return
		}
		if len(parts) == 1 && r.Method == http.MethodDelete {
			force := r.URL.Query().Get("force") == "true" || r.URL.Query().Get("force") == "1"
			cliLoginMgr.Cancel(accountID)

			unlock := lockAccountOp(accountID)
			defer unlock()
			// Cancel again under lockAccountOp in case /auth/start finished spawning claude while we waited for the lock!
			cliLoginMgr.Cancel(accountID)
			cancelAgyTelemetry(accountID)

			targetAcc, err := st.GetHiveAccount(r.Context(), accountID)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
					return
				}
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}

			unfence, act, prk, fencedOK := loadTracker.TryFenceAccount(accountID, force)
			if !fencedOK {
				writeJSON(w, http.StatusConflict, map[string]any{
					"error":           "该实例仍有进行中的请求或等待工具回调的会话，请等待排空或勾选强制删除",
					"active_requests": act,
					"parked_requests": prk,
				})
				return
			}
			defer unfence()

			cleanCtx, cleanCancel := context.WithTimeout(context.WithoutCancel(r.Context()), 25*time.Second)
			defer cleanCancel()

			if prev, ok := siwcLoginSessions.LoadAndDelete(accountID); ok {
				if ps, ok := prev.(*siwcPendingSession); ok {
					ps.cancel()
				}
			}
			var revokeSIWCCreds *codexbridge.Credentials
			var revokeSIWCClient *http.Client
			if targetAcc.Provider == provider.ProviderCodex {
				if creds, cerr := codexbridge.LoadCredentials(resolveVolumeDir(*targetAcc)); cerr == nil && creds != nil && creds.IsSIWC() {
					revokeSIWCCreds = creds
					cli := newDirectHTTPClient(15 * time.Second)
					if strings.TrimSpace(targetAcc.EgressNodeID) != "" {
						if resolved, perr := egressMgr.ResolveProxyURL(cleanCtx, targetAcc.EgressNodeID); perr == nil && strings.TrimSpace(resolved) != "" {
							if c, cerr := buildProxyHTTPClient(resolved); cerr == nil && c != nil {
								c.Timeout = 15 * time.Second
								cli = c
							} else {
								cli = nil
							}
						} else {
							// Fail-closed: never revoke over host IP when an egress node is bound.
							cli = nil
						}
					}
					revokeSIWCClient = cli
				}
			}

			if err := localWorkers.Stop(accountID); err != nil {
				writeJSON(w, http.StatusConflict, map[string]any{"error": "停止本地 Worker 失败（仍有活跃请求或连接未退出）: " + err.Error()})
				return
			}
			if provider.UsesContainer(targetAcc.Provider) {
				_ = netdClient.CloseGate(cleanCtx, accountID, "deleting hive account")
				if err := orch.RemovePod(cleanCtx, accountID); err != nil {
					writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "移除隔离容器失败: " + err.Error()})
					return
				}
				_ = netdClient.DestroyHive(cleanCtx, accountID)
			} else {
				// Best-effort cleanup of any legacy container; never block non-Claude deletion if Docker is unavailable.
				_ = orch.RemovePod(cleanCtx, accountID)
				_ = netdClient.DestroyHive(cleanCtx, accountID)
			}

			deletedAcc, err := st.DeleteHiveAccount(cleanCtx, accountID, "admin")
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}

			volumesRoot := filepath.Join(dataDir, "volumes")
			if canonicalVol, ok := safeAccountSubdir(volumesRoot, accountID, ""); ok {
				_ = os.RemoveAll(canonicalVol)
				provider.PurgeVolumeMemo(canonicalVol)
			}
			if deletedAcc.VolumePath != "" {
				if customVol, ok := safeAccountSubdir(volumesRoot, accountID, deletedAcc.VolumePath); ok {
					_ = os.RemoveAll(customVol)
					provider.PurgeVolumeMemo(customVol)
				}
			}
			if cleanWorkerDir, ok := safeAccountSubdir(filepath.Join(dataDir, "workers"), accountID, ""); ok {
				_ = os.RemoveAll(cleanWorkerDir)
			}
			gw.PurgeAccount(accountID)
			if revokeSIWCCreds != nil && revokeSIWCClient != nil {
				go func(creds *codexbridge.Credentials, cli *http.Client) {
					defer cli.CloseIdleConnections()
					rctx, rcancel := context.WithTimeout(bgCtx, 15*time.Second)
					defer rcancel()
					_ = codexbridge.RevokeSIWC(rctx, codexbridge.Config{HTTPClient: cli}, creds)
				}(revokeSIWCCreds, revokeSIWCClient)
			}
			eventBus.Broadcast("refresh")
			writeJSON(w, http.StatusOK, map[string]any{"id": accountID, "deleted": true})
			return
		}
		if len(parts) == 3 && parts[1] == "auth" && r.Method == http.MethodPost {
			if parts[2] == "cancel" {
				cliLoginMgr.Cancel(accountID)
				writeJSON(w, http.StatusOK, map[string]any{"account_id": accountID, "canceled": true})
				return
			}
			unlock := lockAccountOp(accountID)
			defer unlock()

			acc, err := st.GetHiveAccount(r.Context(), accountID)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
					return
				}
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			if acc.Status == hive.StatusReady {
				writeJSON(w, http.StatusConflict, map[string]any{"error": "实例正在就绪运行中，请先点击「暂停调度」后再重新授权或导入凭据"})
				return
			}
			if parts[2] != "complete" && cliLoginMgr.HasActiveSession(accountID) {
				writeJSON(w, http.StatusConflict, map[string]any{"error": "实例正在授权，请先完成或取消登录"})
				return
			}
			unfence, _, _, fenced := loadTracker.TryFenceAccount(accountID, false)
			if !fenced {
				writeJSON(w, http.StatusConflict, map[string]any{"error": "实例仍有未完成的请求或等待工具回调的会话，请等待排空完成后再操作凭据"})
				return
			}
			defer unfence()
			// Ensure any running worker (container or in-process) has exited before touching credentials!
			if err := stopAccountWorker(r.Context(), accountID, "stopping pod for exclusive credential update"); err != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "无法确认运行实例已停止: " + err.Error()})
				return
			}
			volDir := acc.VolumePath
			if volDir == "" {
				volDir = filepath.Join(dataDir, "volumes", accountID)
			}
			switch parts[2] {
			case "clear-cooldown":
				cooldownTracker.ClearAccount(accountID)
				if err := st.ClearAccountCooldown(r.Context(), accountID); err != nil {
					writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
					return
				}
				loadTracker.Signal()
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{
					"id":      accountID,
					"cleared": true,
				})
				return
			case "start":
				var startReq struct {
					Mode string `json:"mode"`
				}
				if r.Body != nil && r.ContentLength != 0 {
					_ = json.NewDecoder(r.Body).Decode(&startReq)
				}
				if acc.EgressNodeID == "" {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "为防止暴露宿主机真实 IP，登录授权前请先为该实例绑定出口代理节点"})
					return
				}
				proxyURL, err := egressMgr.ResolveProxyURL(r.Context(), acc.EgressNodeID)
				if err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析绑定出口代理失败: " + err.Error()})
					return
				}
				var authTZ, authLang string
				if egNode, nerr := st.GetEgressNode(r.Context(), acc.EgressNodeID); nerr == nil && egNode != nil {
					authTZ = egNode.Timezone
					authLang = egNode.Lang
				}
				if authTZ == "" || authLang == "" {
					if curID, ierr := st.GetLatestHiveIdentity(r.Context(), accountID); ierr == nil && curID != nil {
						if authTZ == "" {
							authTZ = curID.Timezone
						}
						if authLang == "" {
							authLang = curID.Lang
						}
					}
				}
				sess, err := cliLoginMgr.StartWithMode(r.Context(), accountID, volDir, proxyURL, authTZ, authLang, startReq.Mode)
				if err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				writeJSON(w, http.StatusOK, map[string]any{
					"account_id": accountID,
					"mode":       sess.Mode,
					"auth_url":   sess.AuthURL,
				})
				return
			case "complete":
				var req struct {
					Code string `json:"code"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				if err := cliLoginMgr.Complete(r.Context(), accountID, req.Code); err != nil {
					status := http.StatusBadRequest
					if errors.Is(err, authpool.ErrLoginSessionEnded) {
						status = http.StatusGone
					}
					writeJSON(w, status, map[string]any{"error": err.Error()})
					return
				}
				if authpool.VolumeAuthMode(volDir) == authpool.AuthModeSetupToken {
					_ = st.UpdateHiveQuotaSnapshot(r.Context(), accountID, 0, 0, "", "")
					_ = st.SetHiveEmail(r.Context(), accountID, authpool.SetupTokenLabel(authpool.ReadVolumeSetupToken(volDir)))
				}
				provider.PurgeVolumeMemo(volDir)
				if vm := provider.DiscoverClaudeVolume(volDir); vm.Email != "" {
					if dup, derr := st.FindDuplicateHiveByEmail(r.Context(), acc.Provider, vm.Email, accountID); derr == nil && dup != nil {
						wipeHiveCredentials(acc.Provider, volDir)
						writeJSON(w, http.StatusConflict, map[string]any{
							"error":               fmt.Sprintf("该账号（%s）已存在于实例 %s 中，请勿重复接入；如需更新登录态请对原实例重新授权", vm.Email, dup.ID),
							"code":                "duplicate_account",
							"existing_account_id": dup.ID,
						})
						return
					}
					_ = st.SetHiveEmail(r.Context(), accountID, vm.Email)
				}
				nextStatus := acc.Status
				if acc.Status == hive.StatusNeedAuth || acc.Status == hive.StatusAuthExpired || acc.Status == hive.StatusProvisioning {
					if err := st.TransitionHiveStatus(r.Context(), accountID, hive.StatusProbeEgress, "admin", `{"via":"claude_auth_login"}`); err != nil {
						writeJSON(w, http.StatusConflict, map[string]any{"error": "credentials saved but status transition failed: " + err.Error()})
						return
					}
					nextStatus = hive.StatusProbeEgress
				}
				cooldownTracker.ClearAccount(accountID)
				_ = st.ClearAccountCooldown(r.Context(), accountID)
				loadTracker.Signal()
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{
					"id":        accountID,
					"status":    nextStatus,
					"auth_mode": authpool.VolumeAuthMode(volDir),
				})
				return
			case "import":
				var req struct {
					CredentialsJSON string `json:"credentials_json"`
					SetupToken      string `json:"setup_token"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				if strings.TrimSpace(req.SetupToken) != "" {
					tokLabel, ierr := authpool.ImportSetupToken(volDir, req.SetupToken)
					if ierr != nil {
						writeJSON(w, http.StatusBadRequest, map[string]any{"error": ierr.Error()})
						return
					}
					_ = st.UpdateHiveQuotaSnapshot(r.Context(), accountID, 0, 0, "", "")
					_ = st.SetHiveEmail(r.Context(), accountID, tokLabel)
				} else {
					if err := authpool.ImportCredentials(volDir, []byte(req.CredentialsJSON)); err != nil {
						writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
						return
					}
					provider.PurgeVolumeMemo(volDir)
					vm := provider.DiscoverClaudeVolume(volDir)
					if vm.Email != "" {
						if dup, derr := st.FindDuplicateHiveByEmail(r.Context(), acc.Provider, vm.Email, accountID); derr == nil && dup != nil {
							wipeHiveCredentials(acc.Provider, volDir)
							writeJSON(w, http.StatusConflict, map[string]any{
								"error":               fmt.Sprintf("该账号（%s）已存在于实例 %s 中，请勿重复接入；如需更新登录态请对原实例重新授权", vm.Email, dup.ID),
								"code":                "duplicate_account",
								"existing_account_id": dup.ID,
							})
							return
						}
					}
					_ = st.SetHiveEmail(r.Context(), accountID, vm.Email)
				}
				provider.PurgeVolumeMemo(volDir)
				nextStatus := acc.Status
				if acc.Status == hive.StatusNeedAuth || acc.Status == hive.StatusAuthExpired || acc.Status == hive.StatusProvisioning {
					if err := st.TransitionHiveStatus(r.Context(), accountID, hive.StatusProbeEgress, "admin", `{"via":"credentials_import"}`); err != nil {
						writeJSON(w, http.StatusConflict, map[string]any{"error": "credentials saved but status transition failed: " + err.Error()})
						return
					}
					nextStatus = hive.StatusProbeEgress
				}
				cooldownTracker.ClearAccount(accountID)
				_ = st.ClearAccountCooldown(r.Context(), accountID)
				loadTracker.Signal()
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{
					"id":        accountID,
					"status":    nextStatus,
					"auth_mode": authpool.VolumeAuthMode(volDir),
				})
				return
			}
		}
		if len(parts) == 2 && parts[1] == "usage" && (r.Method == http.MethodGet || r.Method == http.MethodPost) {
			unlock := lockAccountOp(accountID)
			defer unlock()
			acc, err := st.GetHiveAccount(r.Context(), accountID)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
					return
				}
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			volDir := resolveVolumeDir(*acc)
			if authpool.VolumeAuthMode(volDir) == authpool.AuthModeSetupToken {
				writeJSON(w, http.StatusOK, claudebridge.UsageReport{
					UsageScope: "inference_only",
					Windows:    []claudebridge.UsageWindow{},
				})
				return
			}
			workerSock, started, err := startProbeWorker(r.Context(), accountID)
			if err != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "连接用量查询容器失败: " + err.Error()})
				return
			}
			if started {
				defer stopTemporaryWorker(r.Context(), accountID)
			}
			wClient, werr := waitForWorkerUnixClient(r.Context(), workerSock, 50*time.Second)
			if werr != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "连接隔离容器 worker 失败: " + werr.Error()})
				return
			}
			uReq, _ := http.NewRequestWithContext(r.Context(), http.MethodGet, "http://worker/_internal/usage", nil)
			uResp, uerr := wClient.Do(uReq)
			if uerr != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "查询容器内 /usage 失败: " + uerr.Error()})
				return
			}
			defer uResp.Body.Close()
			uBody, _ := io.ReadAll(io.LimitReader(uResp.Body, 1<<20))
			if uResp.StatusCode != http.StatusOK {
				if uResp.StatusCode == http.StatusUnauthorized && workerRejection(*acc, volDir, uResp.Header).expire(r.Context(), st, cooldownTracker, "usage_probe", `{"reason":"usage_401"}`) {
					eventBus.Broadcast("refresh")
				} else if uResp.StatusCode == http.StatusForbidden || uResp.StatusCode == http.StatusPaymentRequired {
					var errEnv struct {
						Error struct {
							Code    string `json:"code"`
							Message string `json:"message"`
						} `json:"error"`
						Detail struct {
							Code    string `json:"code"`
							Message string `json:"message"`
						} `json:"detail"`
					}
					_ = json.Unmarshal(uBody, &errEnv)
					errCode := strings.TrimSpace(errEnv.Error.Code)
					if errCode == "" {
						errCode = strings.TrimSpace(errEnv.Detail.Code)
					}
					errMsg := strings.TrimSpace(errEnv.Error.Message)
					if errMsg == "" {
						errMsg = strings.TrimSpace(errEnv.Detail.Message)
					}
					cls := gateway.ClassifyForbidden(errCode, errMsg, string(uBody))
					if cls == gateway.ForbiddenVerify || cls == gateway.ForbiddenRestricted || cls == gateway.ForbiddenNotEligible {
						alertCode := errCode
						if alertCode == "" {
							switch cls {
							case gateway.ForbiddenVerify:
								alertCode = "agy_verification_required"
							case gateway.ForbiddenNotEligible:
								alertCode = "agy_not_eligible"
							default:
								alertCode = "account_restricted"
							}
						}
						_ = st.SetAccountAlert(r.Context(), accountID, alertCode, errMsg)
						switch cls {
						case gateway.ForbiddenVerify:
							_ = st.RecordFamilyCooldown(r.Context(), accountID, "hold:verify", verifyRequiredCooldown)
						case gateway.ForbiddenNotEligible:
							_ = st.RecordFamilyCooldown(r.Context(), accountID, "hold:not_eligible", notEligibleAccountCooldown)
							pauseAccountAsync(r.Context(), accountID, alertCode, "auto-paused: "+alertCode)
						default:
							_ = st.RecordFamilyCooldown(r.Context(), accountID, "hold:restricted", restrictedAccountCooldown)
							if gateway.ShouldAutoPauseForbidden(alertCode, errMsg, string(uBody)) {
								pauseAccountAsync(r.Context(), accountID, alertCode, "auto-paused: "+alertCode)
							}
						}
						eventBus.Broadcast("refresh")
					}
				}
				var errPayload struct {
					Error struct {
						Message string `json:"message"`
					} `json:"error"`
				}
				_ = json.Unmarshal(uBody, &errPayload)
				msg := strings.TrimSpace(errPayload.Error.Message)
				if msg == "" {
					msg = strings.TrimSpace(string(uBody))
				}
				writeJSON(w, uResp.StatusCode, map[string]any{"error": msg})
				return
			}
			var rep provider.UsageReport
			if err := json.Unmarshal(uBody, &rep); err != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "解析 /usage 结果失败: " + err.Error()})
				return
			}
			if rep.UsageScope == "full" || (rep.UsageScope != "inference_only" && len(rep.Windows) > 0) {
				if merr := st.MergeHiveQuotaReport(r.Context(), accountID, acc.Provider, &rep); merr == nil {
					if hasRequiredEgress(*acc) && restoreAgyUsage(r.Context(), st, *acc, &rep) {
						loadTracker.Signal()
					}
					if persisted, gerr := st.GetHiveAccount(r.Context(), accountID); gerr == nil && persisted != nil {
						rep.Quota5hUsedPct = persisted.Quota5hUsedPct
						rep.Quota7dUsedPct = persisted.Quota7dUsedPct
						rep.Reset5hAt = persisted.Reset5hAt
						rep.Reset7dAt = persisted.Reset7dAt
					}
					eventBus.Broadcast("refresh")
				}
			}
			writeJSON(w, http.StatusOK, rep)
			return
		}
		if len(parts) == 2 && parts[1] == "test" && r.Method == http.MethodPost {
			unlock := lockAccountOp(accountID)
			defer unlock()
			acc, err := st.GetHiveAccount(r.Context(), accountID)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
					return
				}
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			if acc.EgressNodeID == "" && provider.RequiresEgressProxy(acc.Provider) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "请先为实例绑定出口代理节点后再执行连通测试"})
				return
			}
			var testReq struct {
				Model string `json:"model"`
			}
			if r.Body != nil && r.ContentLength != 0 {
				_ = json.NewDecoder(r.Body).Decode(&testReq)
			}
			testModel := strings.TrimSpace(testReq.Model)
			if testModel == "" {
				switch acc.Provider {
				case provider.ProviderCodex:
					testModel = "gpt-5.4-mini"
				case provider.ProviderGrok:
					testModel = "grok-4-fast"
				case provider.ProviderAgy:
					testModel = "gemini-3.8-flash"
				default:
					testModel = "claude-haiku-4-5-20251001"
				}
			}
			workerSock, startedWorker, err := startProbeWorker(r.Context(), accountID)
			if err != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "连接测活容器失败: " + err.Error()})
				return
			}
			if startedWorker {
				defer stopTemporaryWorker(r.Context(), accountID)
			}
			wClient, werr := waitForWorkerUnixClient(r.Context(), workerSock, 60*time.Second)
			if werr != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "连接隔离容器 worker 失败: " + werr.Error()})
				return
			}
			var testPath string
			var payload []byte
			switch acc.Provider.NativeProtocol() {
			case provider.ProtocolResponses:
				testPath = "/v1/responses"
				payload, _ = json.Marshal(map[string]any{
					"model":             testModel,
					"max_output_tokens": 16,
					"stream":            false,
					"input":             "Reply OK",
				})
			case provider.ProtocolChat:
				testPath = "/v1/chat/completions"
				payload, _ = json.Marshal(map[string]any{
					"model":      testModel,
					"max_tokens": 16,
					"stream":     false,
					"messages": []map[string]any{
						{"role": "user", "content": "Reply OK"},
					},
				})
			default:
				testPath = "/v1/messages"
				payload, _ = json.Marshal(map[string]any{
					"model":      testModel,
					"max_tokens": 8,
					"stream":     false,
					"messages": []map[string]any{
						{"role": "user", "content": "Reply OK"},
					},
				})
			}
			started := time.Now()
			tReq, _ := http.NewRequestWithContext(r.Context(), http.MethodPost, "http://worker"+testPath, bytes.NewReader(payload))
			tReq.Header.Set("Content-Type", "application/json")
			if acc.Provider == provider.ProviderClaudeCode {
				tReq.Header.Set("X-Apiary-Run-Mode", string(claudebridge.ModePrintFallback))
			}
			tResp, terr := wClient.Do(tReq)
			latencyMs := time.Since(started).Milliseconds()
			if terr != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "容器内模型调用超时或中断: " + terr.Error(), "latency_ms": latencyMs})
				return
			}
			defer tResp.Body.Close()
			tBody, _ := io.ReadAll(io.LimitReader(tResp.Body, 1<<20))
			if tResp.StatusCode < 200 || tResp.StatusCode >= 300 {
				var errPayload struct {
					Error struct {
						Message string `json:"message"`
					} `json:"error"`
				}
				_ = json.Unmarshal(tBody, &errPayload)
				msg := strings.TrimSpace(errPayload.Error.Message)
				if msg == "" {
					msg = strings.TrimSpace(string(tBody))
				}
				if tResp.StatusCode == http.StatusUnauthorized {
					workerRejection(*acc, resolveVolumeDir(*acc), tResp.Header).expire(r.Context(), st, cooldownTracker, "admin", `{"via":"test_401"}`)
				} else if tResp.StatusCode == http.StatusForbidden {
					if gateway.ClassifyForbidden("", msg, string(tBody)) == gateway.ForbiddenRestricted {
						_ = st.TransitionHiveStatus(r.Context(), accountID, hive.StatusBanned, "admin", `{"via":"test_403_restricted"}`)
					}
				}
				eventBus.Broadcast("refresh")
				writeJSON(w, tResp.StatusCode, map[string]any{"error": msg, "latency_ms": latencyMs})
				return
			}
			volDir := resolveVolumeDir(*acc)
			provider.PurgeVolumeMemo(volDir)
			vm := provider.DiscoverClaudeVolume(volDir)
			email := acc.Email
			if vm.Email != "" {
				email = vm.Email
				_ = st.SetHiveEmail(r.Context(), accountID, email)
			}
			if curAcc, gerr := st.GetHiveAccount(r.Context(), accountID); gerr == nil {
				acc = curAcc
			}
			nextStatus := acc.Status
			if acc.Status == hive.StatusProbeEgress || acc.Status == hive.StatusSleeping || acc.Status == hive.StatusCooldown {
				if terr := st.TransitionHiveStatus(r.Context(), accountID, hive.StatusReady, "admin", `{"via":"test_ok"}`); terr == nil {
					nextStatus = hive.StatusReady
					loadTracker.Signal()
				}
			}
			var extraIDs []string
			for _, xm := range vm.ExtraModels {
				extraIDs = append(extraIDs, xm.ID)
			}
			models, _ := buildModelCatalog(r.Context(), provider.ProviderClaudeCode, acc.GroupID, false, false)
			modelIDs := make([]string, 0, len(models))
			for _, m := range models {
				if provider.AccountServesClaudeModel(acc.AllowedModels, extraIDs, vm.DeniedModels, extraIDs, m.ID) {
					modelIDs = append(modelIDs, m.ID)
				}
			}
			eventBus.Broadcast("refresh")
			writeJSON(w, http.StatusOK, map[string]any{
				"ok":         true,
				"id":         accountID,
				"status":     nextStatus,
				"latency_ms": latencyMs,
				"email":      email,
				"auth_mode":  authpool.VolumeAuthMode(volDir),
				"models":     modelIDs,
			})
			return
		}
		if len(parts) == 2 && parts[1] == "models" && r.Method == http.MethodGet {
			acc, err := st.GetHiveAccount(r.Context(), accountID)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
					return
				}
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			if acc.Provider == provider.ProviderClaudeCode {
				base := provider.BuiltinModels(provider.ProviderClaudeCode)
				seen := make(map[string]bool, len(base))
				out := make([]provider.ModelOption, 0, len(base)+4)
				for _, m := range base {
					seen[m.ID] = true
					out = append(out, m)
				}
				vm := provider.DiscoverClaudeVolume(resolveVolumeDir(*acc))
				for _, xm := range vm.ExtraModels {
					if !seen[xm.ID] {
						seen[xm.ID] = true
						out = append(out, xm)
					}
				}
				writeJSON(w, http.StatusOK, map[string]any{
					"id":       accountID,
					"provider": acc.Provider,
					"source":   "live",
					"models":   out,
				})
				return
			}
			if acc.Status == hive.StatusNeedAuth {
				writeJSON(w, http.StatusOK, map[string]any{
					"id":       accountID,
					"provider": acc.Provider,
					"source":   "fallback",
					"error":    "请先完成账号授权后再从接口拉取模型列表",
					"models":   provider.BuiltinModels(acc.Provider),
				})
				return
			}
			sockPath := resolveWorkerSock(accountID)
			if !localWorkers.IsRunning(accountID) {
				if _, _, s, serr := ensureHivePodRunning(r.Context(), accountID); serr != nil {
					writeJSON(w, http.StatusOK, map[string]any{
						"id":       accountID,
						"provider": acc.Provider,
						"source":   "fallback",
						"error":    serr.Error(),
						"models":   provider.BuiltinModels(acc.Provider),
					})
					return
				} else {
					sockPath = s
				}
			}
			refresh := r.URL.Query().Get("refresh")
			parsed, status, derr := readWorkerModels(r.Context(), sockPath, refresh == "1" || refresh == "true", 10*time.Second, func(h http.Header) {
				if workerRejection(*acc, resolveVolumeDir(*acc), h).expire(r.Context(), st, cooldownTracker, "models_probe", `{"reason":"models_401"}`) {
					eventBus.Broadcast("refresh")
				}
			})
			if status == 0 {
				if acc.Provider == provider.ProviderCodex {
					writeJSON(w, http.StatusBadGateway, map[string]any{
						"id":       accountID,
						"provider": acc.Provider,
						"source":   "error",
						"error":    derr.Error(),
						"models":   []provider.ModelOption{},
					})
					return
				}
				writeJSON(w, http.StatusOK, map[string]any{
					"id":       accountID,
					"provider": acc.Provider,
					"source":   "fallback",
					"error":    derr.Error(),
					"models":   provider.BuiltinModels(acc.Provider),
				})
				return
			}
			if status == http.StatusUnauthorized {
				writeJSON(w, http.StatusUnauthorized, map[string]any{
					"id":       accountID,
					"provider": acc.Provider,
					"source":   "error",
					"error":    parsed.Error,
					"models":   []provider.ModelOption{},
				})
				return
			}
			if status == http.StatusForbidden {
				cls := gateway.ClassifyForbidden(parsed.ErrorCode, parsed.Error, "")
				if cls == gateway.ForbiddenVerify || cls == gateway.ForbiddenRestricted || cls == gateway.ForbiddenNotEligible {
					alertCode := strings.TrimSpace(parsed.ErrorCode)
					if alertCode == "" {
						switch cls {
						case gateway.ForbiddenVerify:
							alertCode = "agy_verification_required"
						case gateway.ForbiddenNotEligible:
							alertCode = "agy_not_eligible"
						default:
							alertCode = "account_restricted"
						}
					}
					_ = st.SetAccountAlert(r.Context(), accountID, alertCode, parsed.Error)
					switch cls {
					case gateway.ForbiddenVerify:
						_ = st.RecordFamilyCooldown(r.Context(), accountID, "hold:verify", verifyRequiredCooldown)
					case gateway.ForbiddenNotEligible:
						_ = st.RecordFamilyCooldown(r.Context(), accountID, "hold:not_eligible", notEligibleAccountCooldown)
						pauseAccountAsync(r.Context(), accountID, alertCode, "auto-paused: "+alertCode)
					default:
						_ = st.RecordFamilyCooldown(r.Context(), accountID, "hold:restricted", restrictedAccountCooldown)
						if gateway.ShouldAutoPauseForbidden(alertCode, parsed.Error, "") {
							pauseAccountAsync(r.Context(), accountID, alertCode, "auto-paused: "+alertCode)
						}
					}
					eventBus.Broadcast("refresh")
				}
				writeJSON(w, http.StatusForbidden, map[string]any{
					"id":         accountID,
					"provider":   acc.Provider,
					"source":     "error",
					"error":      parsed.Error,
					"error_code": parsed.ErrorCode,
					"models":     []provider.ModelOption{},
				})
				return
			}
			if derr != nil || len(parsed.Models) == 0 {
				if acc.Provider == provider.ProviderCodex {
					errMsg := parsed.Error
					if errMsg == "" && derr != nil {
						errMsg = derr.Error()
					}
					writeJSON(w, http.StatusBadGateway, map[string]any{
						"id":       accountID,
						"provider": acc.Provider,
						"source":   "error",
						"error":    errMsg,
						"models":   []provider.ModelOption{},
					})
					return
				}
				writeJSON(w, http.StatusOK, map[string]any{
					"id":       accountID,
					"provider": acc.Provider,
					"source":   "fallback",
					"error":    parsed.Error,
					"models":   provider.BuiltinModels(acc.Provider),
				})
				return
			}
			src := parsed.Source
			if src == "" {
				src = "live"
			}
			writeJSON(w, http.StatusOK, map[string]any{
				"id":       accountID,
				"provider": acc.Provider,
				"source":   src,
				"error":    parsed.Error,
				"models":   parsed.Models,
			})
			return
		}
		if len(parts) == 2 && r.Method == http.MethodPost {
			switch parts[1] {
			case "transition":
				var req struct {
					To    hive.Status `json:"to"`
					Force bool        `json:"force"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				unlock := lockAccountOp(accountID)
				defer unlock()
				acc, err := st.GetHiveAccount(r.Context(), accountID)
				if err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
						return
					}
					writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
					return
				}
				// Validate state-machine legality BEFORE starting/stopping any container!
				if err := hive.ValidateTransition(acc.Status, req.To); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				if req.To == hive.StatusSleeping && !req.Force {
					act, prk := loadTracker.Counts(accountID)
					if act > 0 || prk > 0 {
						writeJSON(w, http.StatusConflict, map[string]any{
							"error": "该实例仍有进行中或等待工具回调的请求，请稍候完成后再休眠",
						})
						return
					}
				}
				if req.To == hive.StatusReady {
					if acc.Provider == provider.ProviderClaudeCode && authpool.VolumeAuthMode(resolveVolumeDir(*acc)) == "" {
						writeJSON(w, http.StatusConflict, map[string]any{"error": "实例必须完成授权后才能启用"})
						return
					}
					if _, started, err := startProbeWorker(r.Context(), accountID); err != nil {
						writeJSON(w, http.StatusBadGateway, map[string]any{"error": "无法启动隔离容器: " + err.Error()})
						return
					} else if started {
						defer stopTemporaryWorker(r.Context(), accountID)
					}
				}
				if err := st.TransitionHiveStatus(r.Context(), accountID, req.To, "admin", "{}"); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				if req.To == hive.StatusSleeping || req.To == hive.StatusBanned {
					_ = stopAccountWorker(r.Context(), accountID, "transitioned to "+string(req.To))
				} else if req.To == hive.StatusPaused {
					if act, prk := loadTracker.Counts(accountID); act == 0 && prk == 0 {
						_ = stopAccountWorker(r.Context(), accountID, "paused hive account")
					}
				}
				if req.To == hive.StatusReady {
					if acc.Status == hive.StatusPaused {
						prevAlert := extractMetaFromFamilyLimits(acc.FamilyLimitsJSON, "meta:alert_code")
						prevMsg := extractMetaFromFamilyLimits(acc.FamilyLimitsJSON, "meta:alert_message")
						if prevAlert == "grok_free_usage_exhausted" {
							cooldownTracker.ClearAccount(accountID)
							_, _ = st.ClearFamilyCooldown(r.Context(), accountID, provider.ModelPool(acc.Provider, ""))
							_ = st.UpdateHiveQuotaSnapshot(r.Context(), accountID, 0, acc.Quota7dUsedPct, "", acc.Reset7dAt)
						} else if gateway.ShouldAutoPauseForbidden(prevAlert, prevMsg, "") {
							cooldownTracker.ClearAccount(accountID)
							_ = st.ClearAccountCooldown(r.Context(), accountID)
						}
					}
					loadTracker.Signal()
				}
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{"id": accountID, "status": req.To})
				return
			case "group":
				var req struct {
					GroupID string `json:"group_id"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				req.GroupID = strings.TrimSpace(req.GroupID)
				if !isValidGroupID(req.GroupID) {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid group_id"})
					return
				}
				if err := st.UpdateHiveGroup(r.Context(), accountID, req.GroupID, "admin"); err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
						return
					}
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{"id": accountID, "group_id": req.GroupID})
				return
			case "concurrency":
				var req struct {
					MaxActiveConcurrency int `json:"max_active_concurrency"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				if req.MaxActiveConcurrency < 0 || req.MaxActiveConcurrency > 20 {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "单号并发上限需在 0（不限）至 20 之间"})
					return
				}
				if err := st.UpdateHiveConcurrency(r.Context(), accountID, req.MaxActiveConcurrency, "admin"); err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
						return
					}
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				// Zero-downtime cgroup hot-resize via `docker update` (never kills or restarts the live container!).
				if orch.RunningAccountIDs(r.Context())[accountID] {
					memM, pids := hive.PodLimitsForConcurrency(req.MaxActiveConcurrency)
					_ = orch.UpdatePodResources(r.Context(), accountID, memM, pids)
				}
				loadTracker.Signal()
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{
					"id":                     accountID,
					"max_active_concurrency": req.MaxActiveConcurrency,
				})
				return
			case "models":
				var req struct {
					AllowedModels []string `json:"allowed_models"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				normalized, err := st.UpdateHiveAllowedModels(r.Context(), accountID, req.AllowedModels, "admin")
				if err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
						return
					}
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				loadTracker.Signal()
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{
					"id":             accountID,
					"allowed_models": normalized,
				})
				return
			case "clear-cooldown":
				cooldownTracker.ClearAccount(accountID)
				if err := st.ClearAccountCooldown(r.Context(), accountID); err != nil {
					writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
					return
				}
				loadTracker.Signal()
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{
					"id":      accountID,
					"cleared": true,
				})
				return
			case "start":
				name, frameSock, workerSock, err := ensureHivePodRunning(r.Context(), accountID)
				if err != nil {
					if errors.Is(err, sql.ErrNoRows) {
						writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
						return
					}
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				writeJSON(w, http.StatusOK, map[string]any{
					"id":          accountID,
					"container":   name,
					"frame_sock":  frameSock,
					"worker_sock": workerSock,
				})
				return
			case "stop":
				unlock := lockAccountOp(accountID)
				defer unlock()
				if err := stopAccountWorker(r.Context(), accountID, "stopped by admin"); err != nil {
					writeJSON(w, http.StatusConflict, map[string]any{"error": "停止实例失败（仍有活跃请求未排空）: " + err.Error()})
					return
				}
				writeJSON(w, http.StatusOK, map[string]any{"id": accountID, "stopped": true})
				return
			case "egress":
				var req struct {
					EgressNodeID string `json:"egress_node_id"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				if req.EgressNodeID != "" && !isValidResourceID(req.EgressNodeID) {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid egress_node_id"})
					return
				}
				unlock := lockAccountOp(accountID)
				defer unlock()
				prevAcc, err := st.GetHiveAccount(r.Context(), accountID)
				if err != nil {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive account not found"})
					return
				}
				// Pre-validate the target egress proxy before mutating DB or restarting workers so a broken
				// node never leaves an old worker silently serving traffic over its previous egress.
				if req.EgressNodeID != "" {
					if _, rerr := egressMgr.ResolveProxyURL(r.Context(), req.EgressNodeID); rerr != nil {
						writeJSON(w, http.StatusBadRequest, map[string]any{"error": "解析出口代理失败: " + rerr.Error()})
						return
					}
				}
				if err := st.UpdateHiveEgress(r.Context(), accountID, req.EgressNodeID, "admin"); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				gw.ClearProxyBackoff(accountID)
				restarted := false
				var switchErr error
				if req.EgressNodeID == "" {
					if !provider.RequiresEgressProxy(prevAcc.Provider) {
						if allRunningAccountIDs(r.Context())[accountID] {
							if _, _, _, err := ensureHivePodRunningLocked(r.Context(), accountID); err != nil {
								switchErr = err
							} else {
								restarted = true
							}
						}
					} else {
						// For Claude Code, unbinding egress immediately stops container and closes gate.
						switchErr = stopAccountWorker(r.Context(), accountID, "egress node unbound")
					}
				} else if allRunningAccountIDs(r.Context())[accountID] {
					if _, _, _, err := ensureHivePodRunningLocked(r.Context(), accountID); err != nil {
						switchErr = err
					} else {
						restarted = true
					}
				}
				if switchErr != nil {
					_ = st.UpdateHiveEgress(r.Context(), accountID, prevAcc.EgressNodeID, "admin_rollback")
					eventBus.Broadcast("refresh")
					writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "切换出口并重启实例失败，已保留原代理绑定: " + switchErr.Error()})
					return
				}
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{"id": accountID, "egress_node_id": req.EgressNodeID, "restarted": restarted})
				return
			case "device-auth":
				acc, err := st.GetHiveAccount(r.Context(), accountID)
				if err != nil {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive not found"})
					return
				}
				var proxyURL string
				httpCli := &http.Client{Timeout: 30 * time.Second}
				if strings.TrimSpace(acc.EgressNodeID) != "" {
					resolved, perr := egressMgr.ResolveProxyURL(r.Context(), acc.EgressNodeID)
					if perr != nil || strings.TrimSpace(resolved) == "" {
						msg := "解析已绑定出口代理失败，已终止授权（Fail-Closed）"
						if perr != nil {
							msg += ": " + perr.Error()
						}
						writeJSON(w, http.StatusBadGateway, map[string]any{"error": msg})
						return
					}
					parsedProxy, uerr := url.Parse(resolved)
					if uerr != nil {
						writeJSON(w, http.StatusBadGateway, map[string]any{"error": "出口代理地址无效: " + uerr.Error()})
						return
					}
					proxyURL = resolved
					httpCli = &http.Client{
						Timeout:   30 * time.Second,
						Transport: &http.Transport{Proxy: http.ProxyURL(parsedProxy)},
					}
				} else if provider.RequiresEgressProxy(acc.Provider) {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "请先为该实例绑定出口代理节点，禁止通过宿主机直连发起授权"})
					return
				}
				volDir := resolveVolumeDir(*acc)
				_ = os.MkdirAll(volDir, 0o700)
				switch acc.Provider {
				case provider.ProviderCodex:
					var authReq struct {
						Mode string `json:"mode"`
					}
					if r.Body != nil {
						_ = json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&authReq)
					}
					reqMode := strings.TrimSpace(authReq.Mode)
					prevCreds, _ := codexbridge.LoadCredentials(volDir)
					useSIWC := strings.EqualFold(reqMode, codexbridge.AuthModeSIWC) ||
						(reqMode == "" && prevCreds != nil && prevCreds.IsSIWC())
					if useSIWC {
						sess, err := codexbridge.StartSIWCAuth(codexbridge.Config{}, prevCreds)
						if err != nil {
							writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
							return
						}
						if prev, ok := siwcLoginSessions.LoadAndDelete(accountID); ok {
							if ps, ok := prev.(*siwcPendingSession); ok {
								ps.cancel()
							}
						}
						loginCtx, loginCancel := context.WithTimeout(bgCtx, 15*time.Minute)
						pending := &siwcPendingSession{
							session:   sess,
							createdAt: acc.CreatedAt,
							cancel:    loginCancel,
						}
						if prev, loaded := siwcLoginSessions.Swap(accountID, pending); loaded {
							if ps, ok := prev.(*siwcPendingSession); ok {
								ps.cancel()
							}
						}
						go func() {
							defer loginCancel()
							<-loginCtx.Done()
							siwcLoginSessions.CompareAndDelete(accountID, pending)
						}()
						writeJSON(w, http.StatusOK, map[string]any{
							"provider":          provider.ProviderCodex,
							"auth_mode":         codexbridge.AuthModeSIWC,
							"callback_required": true,
							"verification_url":  sess.AuthURL,
						})
						return
					}
					if prev, ok := siwcLoginSessions.LoadAndDelete(accountID); ok {
						if ps, ok := prev.(*siwcPendingSession); ok {
							ps.cancel()
						}
					}
					codexAuthCli, cerr := codexbridge.NewHTTPClientWithTimeout(proxyURL, 30*time.Second)
					if cerr != nil {
						writeJSON(w, http.StatusBadGateway, map[string]any{"error": "出口代理地址无效: " + cerr.Error()})
						return
					}
					var authInstallID string
					if curID, ierr := st.GetLatestHiveIdentity(r.Context(), accountID); ierr == nil && curID != nil {
						authInstallID = strings.TrimSpace(curID.ContainerUUID)
					}
					cfg := codexbridge.Config{
						AccountID:      accountID,
						InstallationID: authInstallID,
						VolumeDir:      volDir,
						IssuerURL:      os.Getenv("APIARY_CODEX_ISSUER"),
						ClientKind:     os.Getenv("APIARY_CODEX_CLIENT"),
						HTTPClient:     codexAuthCli,
					}
					ch, err := codexbridge.StartDeviceAuth(r.Context(), cfg)
					if err != nil {
						writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
						return
					}
					go func() {
						pctx, cancel := context.WithTimeout(bgCtx, 15*time.Minute)
						defer cancel()
						// Persist only after acquiring the instance lock below.
						cfg.VolumeDir = ""
						creds, perr := codexbridge.PollDeviceAuth(pctx, cfg, ch)
						if perr != nil {
							log.Printf("codex device-auth %s failed: %v", accountID, perr)
							return
						}
						unlock := lockAccountOp(accountID)
						defer unlock()
						current, err := st.GetHiveAccount(pctx, accountID)
						if err != nil || current.Provider != provider.ProviderCodex || current.CreatedAt != acc.CreatedAt {
							return
						}
						unfence, _, _, ok := loadTracker.TryFenceAccount(accountID, false)
						if !ok {
							_ = st.SetAccountAlert(pctx, accountID, "account_busy", "请等待活跃请求完成后重新授权")
							return
						}
						defer unfence()
						if creds.Email != "" {
							if dup, derr := st.FindDuplicateHiveByEmail(context.Background(), provider.ProviderCodex, creds.Email, accountID); derr == nil && dup != nil {
								_ = st.SetAccountAlert(context.Background(), accountID, "duplicate_account", fmt.Sprintf("该账号（%s）已存在于实例 %s 中，请勿重复接入", creds.Email, dup.ID))
								log.Printf("codex device-auth %s rejected duplicate email %s (existing %s)", accountID, creds.Email, dup.ID)
								eventBus.Broadcast("refresh")
								return
							}
						}
						if err := installCodex(pctx, accountID, volDir, creds, func() error { return codexbridge.SaveCredentials(volDir, creds) }); err != nil {
							log.Printf("install Codex credentials for %s: %v", accountID, err)
							return
						}
						_ = st.SetAccountAlert(context.Background(), accountID, "", "")
						markHiveAuthReadyLocked(context.Background(), accountID, "device-auth", `{"provider":"codex"}`)
						eventBus.Broadcast("refresh")
					}()
					writeJSON(w, http.StatusOK, map[string]any{
						"provider":         provider.ProviderCodex,
						"device_auth_id":   ch.DeviceAuthID,
						"user_code":        ch.UserCode,
						"verification_url": ch.VerificationURL,
						"interval_seconds": ch.IntervalSeconds,
					})
					return
				case provider.ProviderGrok:
					grokBin := strings.TrimSpace(os.Getenv("APIARY_GROK_BIN"))
					if grokBin == "" {
						if staged, serr := runtimeMgr.ListStagedTool("grok", ""); serr == nil && len(staged) > 0 {
							grokBin = staged[0].BinaryPath
							for _, s := range staged {
								if s.Active {
									grokBin = s.BinaryPath
									break
								}
							}
						}
					}
					if grokBin == "" {
						ver, binPath, ierr := grokbridge.InstallNativeCLI(r.Context(), httpCli, runtimeMgr.RootDir(), goruntime.GOOS, goruntime.GOARCH)
						if ierr != nil {
							writeJSON(w, http.StatusBadGateway, map[string]any{"error": "自动下载 Grok Build CLI 失败，请先在「CLI 运行时」页面拉取 grok: " + ierr.Error()})
							return
						}
						_, _ = runtimeMgr.SetActiveTool("grok", ver)
						grokBin = binPath
					}
					var grokInstallID string
					if curID, ierr := st.GetLatestHiveIdentity(r.Context(), accountID); ierr == nil && curID != nil {
						grokInstallID = strings.TrimSpace(curID.ContainerUUID)
					} else if ierr != nil && !errors.Is(ierr, sql.ErrNoRows) {
						writeJSON(w, http.StatusBadGateway, map[string]any{"error": "读取实例身份失败: " + ierr.Error()})
						return
					}
					if prev, ok := grokLoginCancels.LoadAndDelete(accountID); ok {
						if prevCancel, ok := prev.(context.CancelFunc); ok {
							prevCancel()
						}
					}
					loginCtx, loginCancel := context.WithTimeout(bgCtx, 15*time.Minute)
					authURL, waitFn, err := grokbridge.StartCLILoginWithIdentity(loginCtx, grokBin, volDir, proxyURL, accountID, grokInstallID)
					if err != nil {
						loginCancel()
						writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
						return
					}
					if prev, loaded := grokLoginCancels.Swap(accountID, loginCancel); loaded {
						if prevCancel, ok := prev.(context.CancelFunc); ok {
							prevCancel()
						}
					}
					go func() {
						defer func() {
							grokLoginCancels.CompareAndDelete(accountID, loginCancel)
							loginCancel()
						}()
						cred, werr := waitFn()
						if werr != nil {
							log.Printf("grok login %s failed: %v", accountID, werr)
							return
						}
						if cred != nil && cred.Email != "" {
							if dup, derr := st.FindDuplicateHiveByEmail(context.Background(), provider.ProviderGrok, cred.Email, accountID); derr == nil && dup != nil {
								wipeHiveCredentials(provider.ProviderGrok, volDir)
								_ = st.SetAccountAlert(context.Background(), accountID, "duplicate_account", fmt.Sprintf("该账号（%s）已存在于实例 %s 中，请勿重复接入", cred.Email, dup.ID))
								log.Printf("grok login %s rejected duplicate email %s (existing %s)", accountID, cred.Email, dup.ID)
								eventBus.Broadcast("refresh")
								return
							}
							_ = st.UpdateHiveEmailIfEmpty(context.Background(), accountID, cred.Email)
						}
						_ = st.SetAccountAlert(context.Background(), accountID, "", "")
						markHiveAuthReady(context.Background(), accountID, "cli-login", `{"provider":"grok"}`)
						eventBus.Broadcast("refresh")
					}()
					writeJSON(w, http.StatusOK, map[string]any{
						"provider":         provider.ProviderGrok,
						"verification_url": authURL,
					})
					return
				case provider.ProviderAgy:
					agyBin := strings.TrimSpace(os.Getenv("APIARY_AGY_BIN"))
					if agyBin == "" {
						if staged, serr := runtimeMgr.ListStagedTool("agy", ""); serr == nil && len(staged) > 0 {
							agyBin = staged[0].BinaryPath
							for _, s := range staged {
								if s.Active {
									agyBin = s.BinaryPath
									break
								}
							}
						}
					}
					if agyBin == "" {
						if p, lerr := exec.LookPath("agy"); lerr == nil {
							agyBin = p
						}
					}
					if agyBin == "" {
						ver, binPath, ierr := agybridge.InstallNativeCLI(r.Context(), httpCli, runtimeMgr.RootDir(), goruntime.GOOS, goruntime.GOARCH)
						if ierr != nil {
							writeJSON(w, http.StatusBadGateway, map[string]any{"error": "自动下载 Antigravity CLI (agy) 失败，请先在「CLI 运行时」页面一键安装: " + ierr.Error()})
							return
						}
						_, _ = runtimeMgr.SetActiveTool("agy", ver)
						agyBin = binPath
					}
					if prev, ok := agyLoginSessions.LoadAndDelete(accountID); ok {
						if ps, ok := prev.(*agybridge.LoginSession); ok {
							ps.Cancel()
						}
					}
					agyDevID, idErr := resolveAgyDeviceIdentity(r.Context(), *acc)
					if idErr != nil {
						writeJSON(w, http.StatusBadGateway, map[string]any{"error": idErr.Error()})
						return
					}
					loginCtx, loginCancel := context.WithTimeout(bgCtx, 15*time.Minute)
					sess, err := agybridge.StartLoginWithIdentity(loginCtx, agyBin, volDir, proxyURL, agyDevID)
					if err != nil {
						loginCancel()
						writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
						return
					}
					if prev, loaded := agyLoginSessions.Swap(accountID, sess); loaded {
						if ps, ok := prev.(*agybridge.LoginSession); ok {
							ps.Cancel()
						}
					}
					go func() {
						defer loginCancel()
						<-loginCtx.Done()
						if agyLoginSessions.CompareAndDelete(accountID, sess) {
							sess.Cancel()
						}
					}()
					writeJSON(w, http.StatusOK, map[string]any{
						"provider":         provider.ProviderAgy,
						"verification_url": sess.AuthURL,
					})
					return
				default:
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "device-auth 仅适用于 codex / grok / agy 实例"})
					return
				}
			case "device-auth-complete":
				var req struct {
					Code        string `json:"code"`
					CallbackURL string `json:"callback_url"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "请提供授权回调链接或 code"})
					return
				}
				rawCode := strings.TrimSpace(req.CallbackURL)
				if rawCode == "" {
					rawCode = strings.TrimSpace(req.Code)
				}
				if rawCode == "" {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "请提供授权回调链接或 code"})
					return
				}
				unlock := lockAccountOp(accountID)
				defer unlock()
				unfence, _, _, ok := loadTracker.TryFenceAccount(accountID, false)
				if !ok {
					writeJSON(w, http.StatusConflict, map[string]any{"error": "实例仍有进行中的请求或挂起回调，请等待排空后再完成登录"})
					return
				}
				defer unfence()
				accObj, err := st.GetHiveAccount(r.Context(), accountID)
				if err != nil || accObj == nil {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive not found"})
					return
				}
				if accObj.Provider == provider.ProviderCodex {
					v, ok := siwcLoginSessions.Load(accountID)
					if !ok {
						writeJSON(w, http.StatusGone, map[string]any{"error": "当前实例没有等待中的 ChatGPT SIWC 登录会话或已过期，请重新生成授权链接"})
						return
					}
					pending := v.(*siwcPendingSession)
					if pending.createdAt != accObj.CreatedAt {
						siwcLoginSessions.CompareAndDelete(accountID, pending)
						pending.cancel()
						writeJSON(w, http.StatusGone, map[string]any{"error": "当前登录会话已过期，请重新生成授权链接"})
						return
					}
					httpCli := newDirectHTTPClient(30 * time.Second)
					if strings.TrimSpace(accObj.EgressNodeID) != "" {
						resolved, perr := egressMgr.ResolveProxyURL(r.Context(), accObj.EgressNodeID)
						if perr != nil || strings.TrimSpace(resolved) == "" {
							msg := "解析已绑定出口代理失败，已终止授权（Fail-Closed）"
							if perr != nil {
								msg += ": " + perr.Error()
							}
							writeJSON(w, http.StatusBadGateway, map[string]any{"error": msg})
							return
						}
						c, uerr := buildProxyHTTPClient(resolved)
						if uerr != nil || c == nil {
							writeJSON(w, http.StatusBadGateway, map[string]any{"error": fmt.Sprintf("出口代理地址无效: %v", uerr)})
							return
						}
						c.Timeout = 30 * time.Second
						httpCli = c
					}
					creds, cerr := codexbridge.CompleteSIWCAuth(r.Context(), codexbridge.Config{HTTPClient: httpCli}, pending.session, rawCode)
					if cerr != nil {
						httpCli.CloseIdleConnections()
						writeJSON(w, http.StatusBadRequest, map[string]any{"error": cerr.Error()})
						return
					}
					if creds.Email != "" {
						if dup, derr := st.FindDuplicateHiveByEmail(r.Context(), provider.ProviderCodex, creds.Email, accountID); derr == nil && dup != nil {
							go func(cli *http.Client) {
								defer cli.CloseIdleConnections()
								rctx, rcancel := context.WithTimeout(bgCtx, 15*time.Second)
								defer rcancel()
								_ = codexbridge.RevokeSIWC(rctx, codexbridge.Config{HTTPClient: cli}, creds)
							}(httpCli)
							siwcLoginSessions.CompareAndDelete(accountID, pending)
							pending.cancel()
							writeJSON(w, http.StatusConflict, map[string]any{
								"error":               fmt.Sprintf("该账号（%s）已存在于实例 %s 中，请勿重复接入；如需更新登录态请对原实例重新授权", creds.Email, dup.ID),
								"code":                "duplicate_account",
								"existing_account_id": dup.ID,
							})
							return
						}
					}
					httpCli.CloseIdleConnections()
					volDir := resolveVolumeDir(*accObj)
					_ = os.MkdirAll(volDir, 0o700)
					if err := installCodex(r.Context(), accountID, volDir, creds, func() error { return codexbridge.SaveCredentials(volDir, creds) }); err != nil {
						writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
						return
					}
					siwcLoginSessions.CompareAndDelete(accountID, pending)
					pending.cancel()
					_ = st.UpdateHiveQuotaSnapshot(r.Context(), accountID, 0, 0, "", "")
					_ = st.SetAccountAlert(r.Context(), accountID, "", "")
					markHiveAuthReadyLocked(r.Context(), accountID, "siwc-oauth", `{"provider":"codex","auth_mode":"siwc"}`)
					eventBus.Broadcast("refresh")
					writeJSON(w, http.StatusOK, map[string]any{
						"id":        accountID,
						"completed": true,
						"auth_mode": codexbridge.AuthModeSIWC,
						"email":     creds.Email,
					})
					return
				}
				v, ok := agyLoginSessions.LoadAndDelete(accountID)
				if !ok {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "当前实例没有等待中的 agy 登录会话，请先发起 device-auth"})
					return
				}
				sess := v.(*agybridge.LoginSession)
				defer sess.Cancel()
				if err := sess.SubmitCode(r.Context(), rawCode); err != nil {
					writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
					return
				}
				raw, err := sess.Credential()
				if err != nil {
					writeJSON(w, 502, map[string]any{"error": "agy 未写入有效的登录凭据"})
					return
				}
				if accObj.Provider != provider.ProviderAgy {
					writeJSON(w, 404, map[string]any{"error": "agy hive not found"})
					return
				}
				if !installAgyCredential(w, r.Context(), *accObj, raw) {
					return
				}
				sess.PromoteConfig(resolveVolumeDir(*accObj))
				_ = st.SetAccountAlert(r.Context(), accountID, "", "")
				markHiveAuthReadyLocked(r.Context(), accountID, "cli-login", `{"provider":"agy"}`)
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{"id": accountID, "completed": true})
				return
			case "credentials-import":
				unlock := lockAccountOp(accountID)
				defer unlock()
				unfence, _, _, fencedOK := loadTracker.TryFenceAccount(accountID, false)
				if !fencedOK {
					writeJSON(w, http.StatusConflict, map[string]any{"error": "实例仍有进行中的请求或挂起回调，请等待排空后再导入凭据"})
					return
				}
				defer unfence()
				acc, err := st.GetHiveAccount(r.Context(), accountID)
				if err != nil {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "hive not found"})
					return
				}
				rawCreds, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
				if err != nil || len(bytes.TrimSpace(rawCreds)) == 0 {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "凭据内容不能为空"})
					return
				}
				volDir := resolveVolumeDir(*acc)
				_ = os.MkdirAll(volDir, 0o700)
				atomicWrite := func(dest string, data []byte) error {
					tmp := dest + ".tmp"
					if err := os.WriteFile(tmp, data, 0o600); err != nil {
						return err
					}
					return os.Rename(tmp, dest)
				}
				switch acc.Provider {
				case provider.ProviderCodex:
					creds, err := codexbridge.ParseCredentialsJSON(rawCreds)
					if err != nil {
						writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
						return
					}
					checkDupEmail := func(email string) bool {
						if email == "" {
							return true
						}
						dup, derr := st.FindDuplicateHiveByEmail(r.Context(), acc.Provider, email, accountID)
						if derr != nil {
							writeJSON(w, http.StatusInternalServerError, map[string]any{"error": derr.Error()})
							return false
						}
						if dup != nil {
							writeJSON(w, http.StatusConflict, map[string]any{
								"error":               fmt.Sprintf("该账号（%s）已存在于实例 %s 中，请勿重复接入；如需更新登录态请对原实例重新授权", email, dup.ID),
								"code":                "duplicate_account",
								"existing_account_id": dup.ID,
							})
							return false
						}
						return true
					}
					// Check duplicate email BEFORE refreshing so we do not burn
					// OpenAI's single-use refresh token for an already-imported account.
					if !checkDupEmail(creds.Email) {
						return
					}
					saveCreds := func() error { return codexbridge.SaveCredentialJSON(volDir, rawCreds) }
					refreshedOnImport := false
					if (creds.AccessToken == "" || creds.Email == "") && creds.RefreshToken != "" {
						var proxyURL string
						if strings.TrimSpace(acc.EgressNodeID) != "" {
							resolved, perr := egressMgr.ResolveProxyURL(r.Context(), acc.EgressNodeID)
							if perr != nil || strings.TrimSpace(resolved) == "" {
								msg := "解析已绑定出口代理失败，已终止导入（Fail-Closed）"
								if perr != nil {
									msg += ": " + perr.Error()
								}
								writeJSON(w, http.StatusBadGateway, map[string]any{"error": msg})
								return
							}
							proxyURL = resolved
						} else if provider.RequiresEgressProxy(acc.Provider) {
							writeJSON(w, http.StatusBadRequest, map[string]any{"error": "请先为该实例绑定出口代理节点"})
							return
						}
						codexAuthCli, cerr := codexbridge.NewHTTPClientWithTimeout(proxyURL, 30*time.Second)
						if cerr != nil {
							writeJSON(w, http.StatusBadGateway, map[string]any{"error": "出口代理地址无效: " + cerr.Error()})
							return
						}
						var importInstallID string
						if curID, ierr := st.GetLatestHiveIdentity(r.Context(), accountID); ierr == nil && curID != nil {
							importInstallID = strings.TrimSpace(curID.ContainerUUID)
						}
						refreshed, rerr := codexbridge.RefreshCredentials(r.Context(), codexbridge.Config{
							AccountID:      accountID,
							InstallationID: importInstallID,
							IssuerURL:      os.Getenv("APIARY_CODEX_ISSUER"),
							ClientKind:     os.Getenv("APIARY_CODEX_CLIENT"),
							HTTPClient:     codexAuthCli,
						}, creds)
						codexAuthCli.CloseIdleConnections()
						if rerr != nil {
							writeJSON(w, http.StatusBadRequest, map[string]any{"error": "Refresh Token 无效或换票失败: " + rerr.Error()})
							return
						}
						creds = refreshed
						refreshedOnImport = true
						saveCreds = func() error { return codexbridge.SaveCredentials(volDir, creds) }
					}
					if refreshedOnImport && !checkDupEmail(creds.Email) {
						return
					}
					if err := installCodex(r.Context(), accountID, volDir, creds, saveCreds); err != nil {
						writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
						return
					}
				case provider.ProviderGrok:
					cred, err := grokbridge.ParseCredentialJSON(rawCreds)
					if err != nil {
						writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
						return
					}
					if cred.Email != "" {
						if dup, derr := st.FindDuplicateHiveByEmail(r.Context(), acc.Provider, cred.Email, accountID); derr == nil && dup != nil {
							writeJSON(w, http.StatusConflict, map[string]any{
								"error":               fmt.Sprintf("该账号（%s）已存在于实例 %s 中，请勿重复接入；如需更新登录态请对原实例重新授权", cred.Email, dup.ID),
								"code":                "duplicate_account",
								"existing_account_id": dup.ID,
							})
							return
						}
					}
					if err := atomicWrite(filepath.Join(volDir, "auth.json"), rawCreds); err != nil {
						writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
						return
					}
					if cred.Email != "" {
						_ = st.UpdateHiveEmailIfEmpty(r.Context(), accountID, cred.Email)
					}
				case provider.ProviderAgy:
					if !installAgyCredential(w, r.Context(), *acc, rawCreds) {
						return
					}
				default:
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "credentials-import 仅适用于 codex / grok / agy 实例"})
					return
				}
				markHiveAuthReadyLocked(r.Context(), accountID, "admin", `{"reason":"credentials_imported"}`)
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{"id": accountID, "imported": true})
				return
			case "reset-identity":
				cliLoginMgr.Cancel(accountID)
				unlock := lockAccountOp(accountID)
				defer unlock()
				cliLoginMgr.Cancel(accountID)
				cancelAgyTelemetry(accountID)
				unfence, _, _, fencedOK := loadTracker.TryFenceAccount(accountID, false)
				if !fencedOK {
					writeJSON(w, http.StatusConflict, map[string]any{"error": "实例仍有进行中的请求或挂起回调，请等待排空后再换机"})
					return
				}
				defer unfence()
				var req struct {
					NewEgressNodeID string `json:"new_egress_node_id"`
					Timezone        string `json:"tz"`
					Lang            string `json:"lang"`
				}
				_ = json.NewDecoder(r.Body).Decode(&req)
				if req.NewEgressNodeID != "" && !isValidResourceID(req.NewEgressNodeID) {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid new_egress_node_id"})
					return
				}
				if err := localWorkers.Stop(accountID); err != nil {
					writeJSON(w, http.StatusConflict, map[string]any{"error": "停止本地 Worker 失败（仍有活跃请求或连接未退出）: " + err.Error()})
					return
				}
				accBefore, _ := st.GetHiveAccount(r.Context(), accountID)
				newID, err := st.ResetHiveIdentity(r.Context(), accountID, req.NewEgressNodeID, req.Timezone, req.Lang, "admin")
				if err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
				_ = orch.RemovePod(r.Context(), accountID)
				_ = netdClient.DestroyHive(r.Context(), accountID)
				// Archive old volume (credentials + local state) only after containment verification, then recreate a clean empty volume!
				volumesRoot := filepath.Join(dataDir, "volumes")
				volCandidate := ""
				if accBefore != nil {
					volCandidate = accBefore.VolumePath
				}
				volDir, ok := safeAccountSubdir(volumesRoot, accountID, volCandidate)
				if !ok {
					volDir, _ = safeAccountSubdir(volumesRoot, accountID, "")
				}
				var resetSIWCCreds *codexbridge.Credentials
				var resetSIWCClient *http.Client
				if accBefore != nil && accBefore.Provider == provider.ProviderCodex && volDir != "" {
					if creds, cerr := codexbridge.LoadCredentials(volDir); cerr == nil && creds != nil && creds.IsSIWC() {
						resetSIWCCreds = creds
						cli := newDirectHTTPClient(15 * time.Second)
						if strings.TrimSpace(accBefore.EgressNodeID) != "" {
							if resolved, perr := egressMgr.ResolveProxyURL(r.Context(), accBefore.EgressNodeID); perr == nil && strings.TrimSpace(resolved) != "" {
								if c, cerr := buildProxyHTTPClient(resolved); cerr == nil && c != nil {
									c.Timeout = 15 * time.Second
									cli = c
								} else {
									cli = nil
								}
							} else {
								cli = nil
							}
						}
						resetSIWCClient = cli
					}
				}
				if volDir != "" {
					if _, stErr := os.Stat(volDir); stErr == nil {
						archDir := filepath.Join(dataDir, "volumes-archive")
						_ = os.MkdirAll(archDir, 0o700)
						archName := fmt.Sprintf("%s-%s-%06d", accountID, time.Now().UTC().Format("20060102T150405Z"), time.Now().UnixNano()%1_000_000)
						_ = os.Rename(volDir, filepath.Join(archDir, archName))
					}
					_ = os.MkdirAll(volDir, 0o770)
					provider.PurgeVolumeMemo(volDir)
				}
				if prev, ok := siwcLoginSessions.LoadAndDelete(accountID); ok {
					if ps, ok := prev.(*siwcPendingSession); ok {
						ps.cancel()
					}
				}
				if prev, ok := agyLoginSessions.LoadAndDelete(accountID); ok {
					if ps, ok := prev.(*agybridge.LoginSession); ok {
						ps.Cancel()
					}
				}
				if prev, ok := grokLoginCancels.LoadAndDelete(accountID); ok {
					if prevCancel, ok := prev.(context.CancelFunc); ok {
						prevCancel()
					}
				}
				gw.PurgeAccount(accountID)
				if resetSIWCCreds != nil && resetSIWCClient != nil {
					go func(creds *codexbridge.Credentials, cli *http.Client) {
						defer cli.CloseIdleConnections()
						rctx, rcancel := context.WithTimeout(bgCtx, 15*time.Second)
						defer rcancel()
						_ = codexbridge.RevokeSIWC(rctx, codexbridge.Config{HTTPClient: cli}, creds)
					}(resetSIWCCreds, resetSIWCClient)
				}
				eventBus.Broadcast("refresh")
				writeJSON(w, http.StatusOK, map[string]any{"id": accountID, "identity": newID})
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	})

	mux.HandleFunc("/api/v1/egress/nodes", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			items, err := st.ListEgressNodes(r.Context())
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			if items == nil {
				items = []store.EgressNode{}
			}
			writeJSON(w, http.StatusOK, map[string]any{"items": items})
		case http.MethodPost:
			var req struct {
				ID       string `json:"id"`
				Name     string `json:"name"`
				ProxyURI string `json:"proxy_uri"`
				RawYAML  string `json:"raw_yaml"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			if !isValidResourceID(req.ID) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid egress node id: must match ^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$"})
				return
			}
			var (
				spec egress.ProxySpec
				err  error
			)
			if strings.TrimSpace(req.RawYAML) != "" {
				spec, err = egress.ParseClashProxyYAML(req.ID, req.Name, req.RawYAML)
			} else {
				spec, err = egress.ParseProxyURI(req.ID, req.Name, req.ProxyURI)
			}
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			specBytes, _ := json.Marshal(spec)
			enc, err := box.Seal(specBytes)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			node := store.EgressNode{
				ID:              spec.ID,
				Name:            spec.Name,
				ShardID:         egress.AssignShard(spec.ID, 4),
				Protocol:        spec.Protocol,
				EncryptedConfig: enc,
				Status:          "UNPROBED",
			}
			if err := st.UpsertEgressNode(r.Context(), node, "admin"); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			if err := egressMgr.SyncShards(r.Context()); err != nil {
				log.Printf("egress shard sync warning after upsert %s: %v", node.ID, err)
			}
			writeJSON(w, http.StatusCreated, node)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/api/v1/egress/nodes/", func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, "/api/v1/egress/nodes/")
		parts := strings.Split(strings.Trim(rest, "/"), "/")
		loadEgressNode := func(nodeID string) (*store.EgressNode, bool) {
			if !isValidResourceID(nodeID) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid egress node id"})
				return nil, false
			}
			node, err := st.GetEgressNode(r.Context(), nodeID)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "egress node not found"})
					return nil, false
				}
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return nil, false
			}
			return node, true
		}
		if len(parts) == 1 && parts[0] != "" && r.Method == http.MethodGet {
			node, ok := loadEgressNode(parts[0])
			if !ok {
				return
			}
			resp := map[string]any{
				"id":            node.ID,
				"name":          node.Name,
				"protocol":      node.Protocol,
				"mode":          "uri",
				"last_ip":       node.LastIP,
				"country":       node.Country,
				"timezone":      node.Timezone,
				"lang":          node.Lang,
				"latency_ms":    node.LatencyMs,
				"status":        node.Status,
				"last_probe_at": node.LastProbeAt,
			}
			if plain, oerr := box.Open(node.EncryptedConfig); oerr == nil {
				var spec egress.ProxySpec
				if json.Unmarshal(plain, &spec) == nil {
					mode, _, _ := spec.EditableConfig()
					resp["mode"] = mode
					resp["server"] = spec.Server
					resp["port"] = spec.Port
					resp["username"] = spec.Username
					resp["has_auth"] = spec.Username != "" || spec.Password != ""
					resp["masked_uri"] = spec.MaskedURI()
				}
			}
			writeJSON(w, http.StatusOK, resp)
			return
		}
		if len(parts) == 2 && parts[1] == "reveal" && r.Method == http.MethodPost {
			node, ok := loadEgressNode(parts[0])
			if !ok {
				return
			}
			plain, err := box.Open(node.EncryptedConfig)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to decrypt egress config"})
				return
			}
			var spec egress.ProxySpec
			if err := json.Unmarshal(plain, &spec); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "failed to parse egress config"})
				return
			}
			mode, proxyURI, proxyYAML := spec.EditableConfig()
			w.Header().Set("Cache-Control", "no-store")
			writeJSON(w, http.StatusOK, map[string]any{
				"id":         node.ID,
				"protocol":   node.Protocol,
				"mode":       mode,
				"proxy_uri":  proxyURI,
				"proxy_yaml": proxyYAML,
				"masked_uri": spec.MaskedURI(),
			})
			return
		}
		if len(parts) == 1 && parts[0] != "" && r.Method == http.MethodDelete {
			nodeID := parts[0]
			if !isValidResourceID(nodeID) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid egress node id"})
				return
			}
			if err := st.DeleteEgressNode(r.Context(), nodeID, "admin"); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "egress node not found"})
					return
				}
				writeJSON(w, http.StatusConflict, map[string]any{"error": err.Error()})
				return
			}
			_ = egressMgr.SyncShards(r.Context())
			writeJSON(w, http.StatusOK, map[string]any{"deleted": nodeID})
			return
		}
		if len(parts) == 2 && parts[1] == "probe" && r.Method == http.MethodPost {
			nodeID := parts[0]
			if !isValidResourceID(nodeID) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid egress node id"})
				return
			}
			res, err := egressMgr.ProbeNodeByID(r.Context(), nodeID)
			if err != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, map[string]any{"id": nodeID, "probe": res})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})

	mux.HandleFunc("/api/v1/gateway-keys", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			items, err := st.ListGatewayKeys(r.Context())
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			if items == nil {
				items = []store.GatewayKey{}
			}
			writeJSON(w, http.StatusOK, map[string]any{"items": items})
		case http.MethodPost:
			var req struct {
				ID               string   `json:"id"`
				Name             string   `json:"name"`
				BoundGroupID     string   `json:"bound_group_id"`
				AllowedProviders []string `json:"allowed_providers"`
				RPMLimit         int      `json:"rpm_limit"`
				ConcurrencyLimit int      `json:"concurrency_limit"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			req.BoundGroupID = strings.TrimSpace(req.BoundGroupID)
			if !isValidGroupID(req.BoundGroupID) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid bound_group_id"})
				return
			}
			rec, secret, err := st.CreateGatewayKeyWithGroup(r.Context(), req.ID, req.Name, req.AllowedProviders, req.RPMLimit, req.ConcurrencyLimit, req.BoundGroupID)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			eventBus.Broadcast("refresh")
			writeJSON(w, http.StatusCreated, map[string]any{"key": rec, "secret": secret})
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/api/v1/gateway-keys/", func(w http.ResponseWriter, r *http.Request) {
		keyID := strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v1/gateway-keys/"), "/")
		if !isValidResourceID(keyID) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid gateway key id"})
			return
		}
		if r.Method == http.MethodDelete {
			if err := st.RevokeGatewayKey(r.Context(), keyID); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					writeJSON(w, http.StatusNotFound, map[string]any{"error": "gateway key not found"})
					return
				}
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			eventBus.Broadcast("refresh")
			writeJSON(w, http.StatusOK, map[string]any{"id": keyID, "status": "REVOKED"})
			return
		}
		w.WriteHeader(http.StatusMethodNotAllowed)
	})

	mux.HandleFunc("/api/v1/usage/summary", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		summary, err := st.QueryUsageSummary(r.Context(), store.UsageQueryFilter{
			Period:       q.Get("period"),
			Provider:     q.Get("provider"),
			AccountID:    q.Get("account_id"),
			GatewayKeyID: q.Get("gateway_key_id"),
		})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, summary)
	})

	mux.HandleFunc("/api/v1/usage/requests", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		q := r.URL.Query()
		limit, _ := strconv.Atoi(q.Get("limit"))
		offset, _ := strconv.Atoi(q.Get("offset"))
		limit, offset = store.NormalizeRequestLogsPagination(limit, offset)
		onlyErrors := q.Get("only_errors") == "1" || strings.EqualFold(q.Get("only_errors"), "true")
		items, total, err := st.QueryRequestLogs(r.Context(), store.RequestLogsFilter{
			Provider:     q.Get("provider"),
			AccountID:    q.Get("account_id"),
			GatewayKeyID: q.Get("gateway_key_id"),
			Model:        q.Get("model"),
			OnlyErrors:   onlyErrors,
			Limit:        limit,
			Offset:       offset,
		})
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"items":  items,
			"total":  total,
			"limit":  limit,
			"offset": offset,
		})
	})

	mux.HandleFunc("/api/v1/guard/events", func(w http.ResponseWriter, r *http.Request) {
		items, err := st.ListGuardEvents(r.Context(), 100)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		if items == nil {
			items = []store.GuardEvent{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": items})
	})

	mux.HandleFunc("/api/v1/guard/config", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			cfg := g.GetConfig()
			rt := g.RuntimeState()
			resolved, _ := guard.ResolveSemanticEndpoint(cfg.SemanticAPIURL)
			writeJSON(w, http.StatusOK, map[string]any{
				"mode":              cfg.SemanticMode,
				"api_url":           cfg.SemanticAPIURL,
				"resolved_endpoint": resolved,
				"model":             cfg.SemanticModel,
				"has_api_key":       cfg.SemanticAPIKey != "",
				"api_key_masked":    maskAPIKey(cfg.SemanticAPIKey),
				"circuit_open":      rt.CircuitOpen,
				"cache_entries":     rt.CacheEntries,
			})
		case http.MethodPut, http.MethodPost:
			var req struct {
				Mode        string `json:"mode"`
				APIURL      string `json:"api_url"`
				Model       string `json:"model"`
				APIKey      string `json:"api_key"`
				ClearAPIKey bool   `json:"clear_api_key"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			mode := strings.ToLower(strings.TrimSpace(req.Mode))
			if mode != "off" && mode != "shadow" && mode != "block" {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": "mode must be off, shadow, or block"})
				return
			}
			cur := g.GetConfig()
			apiURL := strings.TrimSpace(req.APIURL)
			model := strings.TrimSpace(req.Model)
			apiKey := strings.TrimSpace(req.APIKey)
			if req.ClearAPIKey {
				apiKey = ""
			} else if apiKey == "" {
				apiKey = cur.SemanticAPIKey
			}
			if apiURL != "" {
				if err := validateSemanticAPIURL(apiURL); err != nil {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
					return
				}
			}
			if mode != "off" {
				if apiURL == "" || model == "" || apiKey == "" {
					writeJSON(w, http.StatusBadRequest, map[string]any{"error": "启用 L2 语义裁判时，接口地址、模型名称与 API Key 均不能为空"})
					return
				}
			}

			rawSave, _ := json.Marshal(persistedGuardConfig{
				Mode:   mode,
				APIURL: apiURL,
				APIKey: apiKey,
				Model:  model,
			})
			encSave, err := box.Seal(rawSave)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			if err := st.UpsertSetting(r.Context(), "guard.semantic", encSave, "admin"); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}

			g.UpdateConfig(guard.Config{
				SemanticMode:   mode,
				SemanticAPIURL: apiURL,
				SemanticAPIKey: apiKey,
				SemanticModel:  model,
			})
			eventBus.Broadcast("refresh")

			updated := g.GetConfig()
			rt := g.RuntimeState()
			resolved, _ := guard.ResolveSemanticEndpoint(updated.SemanticAPIURL)
			writeJSON(w, http.StatusOK, map[string]any{
				"mode":              updated.SemanticMode,
				"api_url":           updated.SemanticAPIURL,
				"resolved_endpoint": resolved,
				"model":             updated.SemanticModel,
				"has_api_key":       updated.SemanticAPIKey != "",
				"api_key_masked":    maskAPIKey(updated.SemanticAPIKey),
				"circuit_open":      rt.CircuitOpen,
				"cache_entries":     rt.CacheEntries,
			})
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/api/v1/guard/test", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			APIURL string `json:"api_url"`
			Model  string `json:"model"`
			APIKey string `json:"api_key"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		cur := g.GetConfig()
		apiURL := strings.TrimSpace(req.APIURL)
		if apiURL == "" {
			apiURL = cur.SemanticAPIURL
		}
		model := strings.TrimSpace(req.Model)
		if model == "" {
			model = cur.SemanticModel
		}
		apiKey := strings.TrimSpace(req.APIKey)
		if apiKey == "" {
			apiKey = cur.SemanticAPIKey
		}
		if apiURL == "" || model == "" || apiKey == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "请先填写完整的接口地址、模型名称与 API Key"})
			return
		}
		if err := validateSemanticAPIURL(apiURL); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		verdict, latency, resolvedURL, err := guard.ProbeEndpoint(r.Context(), guard.Config{
			SemanticMode:   "shadow",
			SemanticAPIURL: apiURL,
			SemanticAPIKey: apiKey,
			SemanticModel:  model,
		})
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{
				"error":             err.Error(),
				"latency_ms":        latency,
				"resolved_endpoint": resolvedURL,
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":                true,
			"verdict":           verdict,
			"latency_ms":        latency,
			"resolved_endpoint": resolvedURL,
		})
	})

	mux.HandleFunc("/api/v1/system", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		hm := collectHostMetrics(dataDir, dbPath)
		dockerVer, mihomoVer := probeBinaryVersions(r.Context(), envOr("APIARY_DOCKER_BIN", "docker"), os.Getenv("APIARY_MIHOMO_BIN"))
		runningMap := orch.RunningAccountIDs(r.Context())
		stagedList, _ := runtimeMgr.ListStaged(claudeBin)
		activeRuntime := ""
		for _, rt := range stagedList {
			if rt.Active {
				activeRuntime = rt.Version
				break
			}
		}
		if activeRuntime == "" && len(stagedList) > 0 {
			activeRuntime = stagedList[0].Version
		}
		audits, _ := st.ListAuditLogs(r.Context(), 15)
		if audits == nil {
			audits = []store.AuditEntry{}
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"host":               hm,
			"netd_healthy":       netdClient.Healthy(r.Context()),
			"docker_ok":          dockerVer != "",
			"docker_version":     dockerVer,
			"running_containers": len(runningMap),
			"mihomo_ok":          mihomoVer != "",
			"mihomo_version":     mihomoVer,
			"claude_ok":          len(stagedList) > 0 || claudeBin != "",
			"claude_version":     activeRuntime,
			"staged_runtimes":    len(stagedList),
			"audit_logs":         audits,
		})
	})

	mux.HandleFunc("/api/v1/runtimes", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		toolFilter := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("tool")))
		tools := []struct {
			name      string
			activeBin string
		}{
			{"claude", claudeBin},
			{"grok", strings.TrimSpace(os.Getenv("APIARY_GROK_BIN"))},
			{"agy", strings.TrimSpace(os.Getenv("APIARY_AGY_BIN"))},
		}
		var items []apruntime.StagedBinary
		toolSummaries := make([]map[string]any, 0, len(tools))
		for _, t := range tools {
			list, err := runtimeMgr.ListStagedTool(t.name, t.activeBin)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
				return
			}
			activeVer := ""
			for _, s := range list {
				if s.Active {
					activeVer = s.Version
					break
				}
			}
			hostBin := t.activeBin
			if hostBin == "" && t.name != "claude" {
				if p, lerr := exec.LookPath(t.name); lerr == nil {
					hostBin = p
				}
			}
			toolSummaries = append(toolSummaries, map[string]any{
				"tool":           t.name,
				"staged_count":   len(list),
				"active_version": activeVer,
				"host_bin":       hostBin,
			})
			if toolFilter != "" && t.name != toolFilter {
				continue
			}
			items = append(items, list...)
		}
		if items == nil {
			items = []apruntime.StagedBinary{}
		}
		toolSummaries = append(toolSummaries, map[string]any{
			"tool":           "codex",
			"staged_count":   1,
			"active_version": codexbridge.LatestCodexVersion(),
			"host_bin":       "builtin:http-direct",
		})
		writeJSON(w, http.StatusOK, map[string]any{
			"runtimes_dir":      runtimeMgr.RootDir(),
			"active_claude_bin": claudeBin,
			"default_abi":       apruntime.DetectContainerABI(),
			"tools":             toolSummaries,
			"items":             items,
		})
	})

	mux.HandleFunc("/api/v1/runtimes/check-updates", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		checkCtx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
		defer cancel()

		type updateItem struct {
			Tool           string `json:"tool"`
			CurrentVersion string `json:"current_version"`
			LatestVersion  string `json:"latest_version"`
			HasUpdate      bool   `json:"has_update"`
			Error          string `json:"error,omitempty"`
		}
		toolOrder := []struct {
			name    string
			hostBin string
		}{
			{"claude", claudeBin},
			{"codex", ""},
			{"grok", strings.TrimSpace(os.Getenv("APIARY_GROK_BIN"))},
			{"agy", strings.TrimSpace(os.Getenv("APIARY_AGY_BIN"))},
		}
		results := make([]updateItem, len(toolOrder))
		var wg sync.WaitGroup
		for i, t := range toolOrder {
			wg.Add(1)
			go func(idx int, name, hostBin string) {
				defer wg.Done()
				item := updateItem{Tool: name}
				if name == "codex" {
					item.CurrentVersion = codexbridge.LatestCodexVersion()
				} else if list, err := runtimeMgr.ListStagedTool(name, hostBin); err == nil {
					for _, s := range list {
						if s.Active {
							item.CurrentVersion = s.Version
							break
						}
					}
				}
				var latest string
				var lerr error
				switch name {
				case "claude":
					latest, lerr = runtimeMgr.LatestVersion(checkCtx)
				case "codex":
					latest, lerr = codexbridge.FetchLatestNpmCodexVersion(checkCtx)
				case "grok":
					latest, lerr = grokbridge.LatestNativeVersion(checkCtx, nil)
				case "agy":
					if m, merr := agybridge.FetchManifest(checkCtx, nil, goruntime.GOOS, goruntime.GOARCH); merr != nil {
						lerr = merr
					} else {
						latest = m.Version
					}
				}
				if lerr != nil {
					item.Error = lerr.Error()
				} else {
					item.LatestVersion = latest
					if latest != "" && item.CurrentVersion != "" && item.CurrentVersion != latest {
						item.HasUpdate = true
					}
				}
				results[idx] = item
			}(i, t.name, t.hostBin)
		}
		wg.Wait()
		writeJSON(w, http.StatusOK, map[string]any{
			"checked_at": time.Now().UTC().Format(time.RFC3339),
			"tools":      results,
		})
	})

	mux.HandleFunc("/api/v1/runtimes/stage", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Tool     string `json:"tool"`
			Version  string `json:"version"`
			ABI      string `json:"abi"`
			Activate *bool  `json:"activate"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		tool := strings.ToLower(strings.TrimSpace(req.Tool))
		if tool == "" {
			tool = "claude"
		}
		abi := strings.TrimSpace(req.ABI)
		if abi == "" || strings.EqualFold(abi, "auto") {
			abi = apruntime.DetectContainerABI()
		}
		shouldActivate := req.Activate == nil || *req.Activate

		var staged *apruntime.StagedBinary
		switch tool {
		case "claude":
			ver := strings.TrimSpace(req.Version)
			if ver == "" || strings.EqualFold(ver, "latest") {
				latest, err := runtimeMgr.LatestVersion(r.Context())
				if err != nil {
					writeJSON(w, http.StatusBadGateway, map[string]any{"error": "查询官方最新版本失败: " + err.Error()})
					return
				}
				ver = latest
			}
			s, err := runtimeMgr.StageVersion(r.Context(), ver, abi)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
				return
			}
			staged = s
		case "codex":
			reqVer := strings.TrimSpace(req.Version)
			var ver string
			var err error
			if reqVer == "" || strings.EqualFold(reqVer, "latest") {
				ver, err = codexbridge.RefreshLatestCodexVersion(r.Context())
			} else {
				ver, err = codexbridge.SetLatestCodexVersion(reqVer)
			}
			if err != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "同步 Codex 协议版本失败: " + err.Error()})
				return
			}
			staged = &apruntime.StagedBinary{
				Tool:       "codex",
				Version:    ver,
				ABI:        "http-direct",
				Active:     true,
				ModifiedAt: time.Now().UTC().Format(time.RFC3339),
			}
			eventBus.Broadcast("refresh")
			writeJSON(w, http.StatusCreated, map[string]any{"staged": staged})
			return
		case "grok":
			// Grok runs directly on the host (in-process worker + host CLI login),
			// so always download the native binary matching the host OS/arch.
			ver, binPath, err := grokbridge.InstallNativeCLI(r.Context(), nil, runtimeMgr.RootDir(), goruntime.GOOS, goruntime.GOARCH)
			if err != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "下载 Grok Build 原生二进制失败: " + err.Error()})
				return
			}
			info, _ := os.Stat(binPath)
			var sz int64
			if info != nil {
				sz = info.Size()
			}
			staged = &apruntime.StagedBinary{
				Tool:          "grok",
				Version:       ver,
				ABI:           goruntime.GOOS + "-" + goruntime.GOARCH,
				BinaryPath:    binPath,
				ContainerPath: apruntime.ContainerToolBinaryPath("grok", ver),
				SizeBytes:     sz,
				ModifiedAt:    time.Now().UTC().Format(time.RFC3339),
			}
		case "agy":
			// Download and SHA-512 verify the official Antigravity CLI release directly from Google's
			// updater manifest (matching https://antigravity.google/cli/install.sh).
			ver, binPath, err := agybridge.InstallNativeCLI(r.Context(), nil, runtimeMgr.RootDir(), goruntime.GOOS, goruntime.GOARCH)
			if err != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"error": "下载安装 Antigravity CLI (agy) 失败: " + err.Error()})
				return
			}
			info, _ := os.Stat(binPath)
			var sz int64
			if info != nil {
				sz = info.Size()
			}
			staged = &apruntime.StagedBinary{
				Tool:          "agy",
				Version:       ver,
				ABI:           goruntime.GOOS + "-" + goruntime.GOARCH,
				BinaryPath:    binPath,
				ContainerPath: apruntime.ContainerToolBinaryPath("agy", ver),
				SizeBytes:     sz,
				ModifiedAt:    time.Now().UTC().Format(time.RFC3339),
			}
		default:
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "不支持的运行时工具: " + tool})
			return
		}

		if shouldActivate && staged != nil {
			if act, err := runtimeMgr.SetActiveTool(tool, staged.Version); err == nil && act != nil {
				staged.Active = true
			}
		}
		eventBus.Broadcast("refresh")
		writeJSON(w, http.StatusCreated, map[string]any{"staged": staged})
	})

	mux.HandleFunc("/api/v1/runtimes/activate", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Tool           string `json:"tool"`
			Version        string `json:"version"`
			RollingRestart bool   `json:"rolling_restart"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		tool := strings.ToLower(strings.TrimSpace(req.Tool))
		if tool == "" {
			tool = "claude"
		}
		active, err := runtimeMgr.SetActiveTool(tool, req.Version)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
			return
		}
		restarted := []string{}
		failed := map[string]string{}
		if req.RollingRestart {
			targetProv := provider.ProviderClaudeCode
			switch tool {
			case "grok":
				targetProv = provider.ProviderGrok
			case "agy":
				targetProv = provider.ProviderAgy
			}
			running := allRunningAccountIDs(r.Context())
			accs, _ := st.ListHiveAccounts(r.Context(), targetProv)
			for _, a := range accs {
				if !running[a.ID] || strings.TrimSpace(a.RuntimeVersion) != "" {
					continue
				}
				if _, _, _, rerr := ensureHivePodRunning(r.Context(), a.ID); rerr != nil {
					failed[a.ID] = rerr.Error()
				} else {
					restarted = append(restarted, a.ID)
				}
			}
		}
		eventBus.Broadcast("refresh")
		writeJSON(w, http.StatusOK, map[string]any{
			"active":        active,
			"restarted_ids": restarted,
			"failed":        failed,
		})
	})

	mux.HandleFunc("/api/v1/events", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		subCh := eventBus.Subscribe()
		defer eventBus.Unsubscribe(subCh)

		_, _ = w.Write([]byte("event: ready\ndata: {\"status\":\"connected\"}\n\n"))
		flusher.Flush()

		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case ev := <-subCh:
				_, _ = w.Write([]byte("event: " + ev + "\ndata: {\"ts\":\"" + time.Now().UTC().Format(time.RFC3339) + "\"}\n\n"))
				flusher.Flush()
			case <-ticker.C:
				_, _ = w.Write([]byte(": keepalive\n\n"))
				flusher.Flush()
			}
		}
	})

	// Embedded SPA dashboard fallback.
	if webFS, err := apiary.WebAssets(); err == nil {
		fileServer := http.FileServer(http.FS(webFS))
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			p := strings.TrimPrefix(r.URL.Path, "/")
			if p == "" {
				p = "index.html"
			}
			if _, err := fs.Stat(webFS, p); err == nil {
				fileServer.ServeHTTP(w, r)
				return
			}
			r.URL.Path = "/"
			fileServer.ServeHTTP(w, r)
		})
	}

	accessCode := envOr("APIARY_ACCESS_CODE", strings.TrimSpace(os.Getenv("APIARY_ADMIN_PASS")))
	devNoAuth := strings.EqualFold(strings.TrimSpace(os.Getenv("APIARY_DEV_INSECURE_NO_AUTH")), "true")
	if accessCode == "" && !devNoAuth {
		log.Fatal("APIARY_ACCESS_CODE (or APIARY_ADMIN_PASS) is required (or set APIARY_DEV_INSECURE_NO_AUTH=true for local dev only)")
	}
	if devNoAuth && accessCode == "" {
		log.Printf("WARNING: APIARY_DEV_INSECURE_NO_AUTH=true; control plane access code auth is disabled")
	}

	adminAuth := newAdminAuthController(masterKey, accessCode)
	adminAuth.Register(mux)

	// Unconditional CSRF middleware + single-access-code session guard + canceled-conn guard.
	handler := closeCanceledConn(adminAuth.Wrap(csrfGuard(mux)))

	srv := &http.Server{
		Addr:              listenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 15 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	drainTimeout := 180 * time.Second
	if raw := strings.TrimSpace(os.Getenv("APIARY_SHUTDOWN_TIMEOUT")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			drainTimeout = d
		}
	}

	shutdownDone := make(chan struct{})
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		draining.Store(true)
		log.Printf("apiary-server (%s) received shutdown signal, draining in-flight requests (timeout=%s)...", instanceID, drainTimeout)
		bgCancel()
		ctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			log.Printf("apiary-server (%s) http shutdown warning: %v", instanceID, err)
		}
		localWorkers.CloseAll()
		close(shutdownDone)
	}()

	egressMode := egressdSock
	if egressMode == "" {
		egressMode = "embedded"
	}
	log.Printf("apiary-server listening on %s (instance=%s, db=%s, netd=%s, egressd=%s)", listenAddr, instanceID, dbPath, netdSock, egressMode)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("apiary-server failed: %v", err)
	}
	<-shutdownDone
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func resolveRuntimesDir(dataDir, claudeBin string) string {
	if v := strings.TrimSpace(os.Getenv("APIARY_RUNTIMES_DIR")); v != "" {
		return v
	}
	if claudeBin != "" {
		verDir := filepath.Dir(filepath.Clean(claudeBin))
		provDir := filepath.Dir(verDir)
		if filepath.Base(provDir) == "claude" {
			return filepath.Dir(provDir)
		}
	}
	return filepath.Join(dataDir, "runtimes")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func waitForWorkerUnixClient(ctx context.Context, workerSock string, reqTimeout time.Duration) (*http.Client, error) {
	return waitForWorkerUnixClientWithWait(ctx, workerSock, reqTimeout, 10*time.Second)
}

func waitForWorkerUnixClientWithWait(ctx context.Context, workerSock string, reqTimeout, waitLimit time.Duration) (*http.Client, error) {
	if waitLimit <= 0 {
		waitLimit = 10 * time.Second
	}
	client := &http.Client{
		Timeout: reqTimeout,
		Transport: &http.Transport{
			DialContext: func(dctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(dctx, "unix", workerSock)
			},
			DisableKeepAlives: true,
		},
	}
	deadline := time.Now().Add(waitLimit)
	var lastErr error
	for time.Now().Before(deadline) {
		hctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		req, _ := http.NewRequestWithContext(hctx, http.MethodGet, "http://worker/healthz", nil)
		resp, err := client.Do(req)
		cancel()
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return client, nil
			}
			lastErr = fmt.Errorf("worker healthz HTTP %d", resp.StatusCode)
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
	if lastErr == nil {
		lastErr = errors.New("worker socket not ready")
	}
	return nil, lastErr
}

type sseHub struct {
	mu          sync.Mutex
	subs        map[chan string]struct{}
	minInterval time.Duration
	lastSent    map[string]time.Time
	pending     map[string]*time.Timer
}

func newSSEHub() *sseHub {
	return &sseHub{subs: make(map[chan string]struct{})}
}

// newThrottledSSEHub coalesces burst broadcasts of the same event name so high-QPS
// inference traffic never floods connected admin browsers with per-request SSE refreshes.
func newThrottledSSEHub(minInterval time.Duration) *sseHub {
	return &sseHub{
		subs:        make(map[chan string]struct{}),
		minInterval: minInterval,
		lastSent:    make(map[string]time.Time),
		pending:     make(map[string]*time.Timer),
	}
}

func (h *sseHub) Subscribe() chan string {
	ch := make(chan string, 8)
	h.mu.Lock()
	h.subs[ch] = struct{}{}
	h.mu.Unlock()
	return ch
}

func (h *sseHub) Unsubscribe(ch chan string) {
	h.mu.Lock()
	delete(h.subs, ch)
	if len(h.subs) == 0 {
		for ev, t := range h.pending {
			t.Stop()
			delete(h.pending, ev)
		}
	}
	h.mu.Unlock()
}

func (h *sseHub) deliverLocked(event string) {
	for ch := range h.subs {
		select {
		case ch <- event:
		default:
		}
	}
}

func (h *sseHub) Broadcast(event string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.subs) == 0 {
		return
	}
	if h.minInterval <= 0 {
		h.deliverLocked(event)
		return
	}
	now := time.Now()
	if last, ok := h.lastSent[event]; !ok || now.Sub(last) >= h.minInterval {
		if t := h.pending[event]; t != nil {
			t.Stop()
			delete(h.pending, event)
		}
		h.lastSent[event] = now
		h.deliverLocked(event)
		return
	}
	if h.pending[event] != nil {
		return
	}
	wait := h.minInterval - now.Sub(h.lastSent[event])
	if wait < time.Millisecond {
		wait = time.Millisecond
	}
	h.pending[event] = time.AfterFunc(wait, func() {
		h.mu.Lock()
		delete(h.pending, event)
		if len(h.subs) > 0 {
			h.lastSent[event] = time.Now()
			h.deliverLocked(event)
		}
		h.mu.Unlock()
	})
}

func closeCanceledConn(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Context().Err() != nil {
			w.Header().Set("Connection", "close")
		}
		next.ServeHTTP(w, r)
	})
}

func csrfGuard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/v1/") &&
			(r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodPatch || r.Method == http.MethodDelete) {
			if sfs := strings.ToLower(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site"))); sfs != "" && sfs != "same-origin" {
				writeJSON(w, http.StatusForbidden, map[string]any{"error": "cross-site request blocked"})
				return
			}
			if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
				ou, err := url.Parse(origin)
				if err != nil || !strings.EqualFold(ou.Host, r.Host) {
					writeJSON(w, http.StatusForbidden, map[string]any{"error": "origin mismatch"})
					return
				}
			}
			if (r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodPatch) && r.ContentLength != 0 {
				ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
				if !strings.HasPrefix(ct, "application/json") {
					writeJSON(w, http.StatusUnsupportedMediaType, map[string]any{"error": "content-type must be application/json"})
					return
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

type persistedGuardConfig struct {
	Mode   string `json:"mode"`
	APIURL string `json:"api_url"`
	APIKey string `json:"api_key"`
	Model  string `json:"model"`
}

func maskAPIKey(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if len(s) <= 8 {
		return "****"
	}
	return s[:4] + "••••" + s[len(s)-4:]
}

func validateSemanticAPIURL(rawURL string) error {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" {
		return errors.New("接口地址必须是合法的 http:// 或 https:// URL")
	}
	host := strings.ToLower(u.Hostname())
	if host == "localhost" || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") {
		return errors.New("禁止将语义裁判接口指向本机或内网域名")
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() {
			return errors.New("禁止将语义裁判接口指向回环、内网或云元数据地址")
		}
	}
	return nil
}

func extractMetaFromFamilyLimits(rawJSON, key string) string {
	if rawJSON == "" || rawJSON == "{}" {
		return ""
	}
	var m map[string]string
	if json.Unmarshal([]byte(rawJSON), &m) != nil {
		return ""
	}
	return strings.TrimSpace(m[key])
}

// credentialsRecentlyUpdated returns true if the account's primary credential file was modified
// within window, protecting against stale in-flight 401s overwriting freshly refreshed tokens.
func credentialsRecentlyUpdated(prov provider.ProviderName, volDir string, window time.Duration) bool {
	if volDir == "" || window <= 0 {
		return false
	}
	var paths []string
	switch prov {
	case provider.ProviderClaudeCode:
		// Only check actual credential files, NEVER .claude.json (which Claude Code rewrites on every startup).
		paths = []string{filepath.Join(volDir, ".credentials.json"), filepath.Join(volDir, ".setup_token")}
	case provider.ProviderCodex, provider.ProviderGrok:
		paths = []string{filepath.Join(volDir, "auth.json")}
	case provider.ProviderAgy:
		return agybridge.CredentialsRecentlyUpdated(volDir, window)
	default:
		return false
	}
	for _, p := range paths {
		if fi, err := os.Stat(p); err == nil && time.Since(fi.ModTime()) <= window {
			return true
		}
	}
	return false
}
