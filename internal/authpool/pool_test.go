package authpool

import (
	"slices"
	"testing"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
)

func TestBuildAuthRunArgsEnforcesVolumeExclusionAndNoKeyring(t *testing.T) {
	id, err := identity.Generate(1, "America/Los_Angeles", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}

	// Must refuse if Hive Pod is still READY (prevents concurrent ~/.claude writes).
	if _, err := BuildAuthRunArgs(LaunchSpec{
		SessionID:     "as-1",
		AccountID:     "acc-1",
		AccountStatus: hive.StatusReady,
		Identity:      id,
		FrameSock:     "/run/apiary/frames/acc-1.sock",
		VolumeDir:     "/opt/apiary/data/volumes/acc-1",
	}); err == nil {
		t.Fatal("expected READY hive to reject concurrent Auth Pod mount")
	}

	args, err := BuildAuthRunArgs(LaunchSpec{
		SessionID:     "as-1",
		AccountID:     "acc-1",
		AccountStatus: hive.StatusNeedAuth,
		Identity:      id,
		FrameSock:     "/run/apiary/frames/acc-1.sock",
		VolumeDir:     "/opt/apiary/data/volumes/acc-1",
	})
	if err != nil {
		t.Fatalf("BuildAuthRunArgs: %v", err)
	}
	if !slices.Contains(args, "DBUS_SESSION_BUS_ADDRESS=") {
		t.Fatalf("expected DBUS_SESSION_BUS_ADDRESS= to block Linux keyring: %v", args)
	}
}
