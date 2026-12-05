package authpool

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
)

// LaunchSpec configures one ephemeral on-demand Chromium + noVNC auth container.
type LaunchSpec struct {
	SessionID     string
	AccountID     string
	AccountStatus hive.Status
	Identity      *identity.Identity
	FrameSock     string
	VolumeDir     string
	AuthImage     string
	LocalVNCPort  int
}

// BuildAuthRunArgs constructs container launch args for an ephemeral Auth Pod:
//   - refuses to mount the credentials volume unless the Hive Pod is paused/draining/need_auth/auth_expired
//   - strips DBUS_SESSION_BUS_ADDRESS so Linux keyring is never used (forces .credentials.json persistence)
//   - aligns UID/HOME/CLAUDE_CONFIG_DIR identically with the target Hive Pod.
func BuildAuthRunArgs(spec LaunchSpec) ([]string, error) {
	if spec.SessionID == "" || spec.AccountID == "" || spec.Identity == nil {
		return nil, errors.New("session_id, account_id, and identity are required")
	}
	if err := spec.Identity.Validate(); err != nil {
		return nil, err
	}
	// Volume mutual exclusion guard: never share ~/.claude concurrently with a running READY Hive Pod.
	switch spec.AccountStatus {
	case hive.StatusNeedAuth, hive.StatusAuthExpired, hive.StatusPaused, hive.StatusSleeping, hive.StatusProvisioning:
	default:
		return nil, fmt.Errorf("hive %s must be stopped/paused before auth session (current status=%s)", spec.AccountID, spec.AccountStatus)
	}
	if spec.AuthImage == "" {
		spec.AuthImage = "apiary-auth:latest"
	}
	homeDir := "/home/" + spec.Identity.LinuxUser
	return []string{
		"run", "-d", "--rm",
		"--name", "apiary-auth-" + spec.SessionID,
		"--network", "none",
		"--hostname", spec.Identity.Hostname,
		"--cap-drop", "ALL",
		"--cap-add", "NET_ADMIN",
		"--device", "/dev/net/tun:/dev/net/tun",
		"--memory", "1024m",
		"--shm-size", "256m",
		"--label", "apiary.auth_session=" + spec.SessionID,
		"--label", "apiary.account_id=" + spec.AccountID,
		"-e", "DBUS_SESSION_BUS_ADDRESS=",
		"-e", "TZ=" + spec.Identity.Timezone,
		"-e", "LANG=" + spec.Identity.Lang,
		"-e", "HOME=" + homeDir,
		"-e", "APIARY_LINUX_UID=" + strconv.Itoa(spec.Identity.LinuxUID),
		"-e", "CLAUDE_CONFIG_DIR=" + homeDir + "/.claude",
		"-v", spec.FrameSock + ":/run/apiary/frame.sock",
		"-v", spec.VolumeDir + ":" + homeDir + "/.claude",
		spec.AuthImage,
	}, nil
}
