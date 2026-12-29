package agybridge

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestEnsureDeviceIdentityPreservesExistingInstallIDAndPersistsMachineID(t *testing.T) {
	home := t.TempDir()
	id := DeviceIdentity{
		Hostname:      "LAT7440-K9M2P",
		ContainerUUID: "E0E413AA-7385-428F-9F8F-9DD4283F8F43",
		Timezone:      "America/Los_Angeles",
		Lang:          "en_US.UTF-8",
	}

	// 1. Fresh account under concurrent launches: seeds installation_id atomically (never 0 bytes),
	// writes 32-hex machine-id, and creates XDG dirs.
	var freshWG sync.WaitGroup
	for i := 0; i < 8; i++ {
		freshWG.Add(1)
		go func() {
			defer freshWG.Done()
			midPath, err := EnsureDeviceIdentity(home, id)
			if err != nil {
				t.Errorf("concurrent fresh EnsureDeviceIdentity: %v", err)
				return
			}
			if !filepath.IsAbs(midPath) {
				t.Errorf("machineIDPath must be absolute: %q", midPath)
			}
			raw, rerr := os.ReadFile(filepath.Join(home, ".gemini", "antigravity-cli", "installation_id"))
			if rerr != nil || string(raw) != "e0e413aa-7385-428f-9f8f-9dd4283f8f43" {
				t.Errorf("concurrent installation_id read = %q (%v)", string(raw), rerr)
			}
		}()
	}
	freshWG.Wait()

	gotMID, err := os.ReadFile(filepath.Join(home, agyMachineIDFilename))
	if err != nil {
		t.Fatalf("read machine-id: %v", err)
	}
	if string(gotMID) != "e0e413aa7385428f9f8f9dd4283f8f43\n" {
		t.Fatalf("machine-id = %q, want 32-hex uuid + newline", string(gotMID))
	}
	for _, sub := range []string{".config", filepath.Join(".local", "share"), filepath.Join(".local", "state"), ".cache"} {
		st, serr := os.Stat(filepath.Join(home, sub))
		if serr != nil || !st.IsDir() {
			t.Fatalf("expected XDG dir %s to exist: %v", sub, serr)
		}
	}

	// 2. Existing account: must NEVER overwrite an already established installation_id.
	existingHome := t.TempDir()
	existingInstPath := filepath.Join(existingHome, ".gemini", "antigravity-cli", "installation_id")
	if err := os.MkdirAll(filepath.Dir(existingInstPath), 0o700); err != nil {
		t.Fatal(err)
	}
	const originalID = "2bac9397-0caf-49e5-a32b-1cc09bd1a70f"
	if err := os.WriteFile(existingInstPath, []byte(originalID), 0o600); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := EnsureDeviceIdentity(existingHome, id); err != nil {
				t.Errorf("concurrent EnsureDeviceIdentity: %v", err)
			}
		}()
	}
	wg.Wait()
	afterInst, err := os.ReadFile(existingInstPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(afterInst) != originalID {
		t.Fatalf("existing installation_id overwritten: got %q, want %q", string(afterInst), originalID)
	}
}

func TestEnsureDeviceIdentityCanonicalizesRelativePath(t *testing.T) {
	parent := t.TempDir()
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(parent); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chdir(origWD) }()

	id := DeviceIdentity{
		Hostname:      "T14G4-REL1",
		ContainerUUID: "00b8ba33-6315-423c-a25c-c17664da0aef",
	}
	midPath, err := EnsureDeviceIdentity("./rel-home", id)
	if err != nil {
		t.Fatalf("EnsureDeviceIdentity relative: %v", err)
	}
	if !filepath.IsAbs(midPath) {
		t.Fatalf("expected absolute machineIDPath for relative homeDir, got %q", midPath)
	}
	env := AgyEnvWithIdentity("./rel-home", nil, id)
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		if k == "HOME" || strings.HasPrefix(k, "XDG_") {
			if !filepath.IsAbs(v) {
				t.Fatalf("env %s must be absolute, got %q", k, v)
			}
		}
	}
}

func TestDistinctMachineIDTargetsDeduplicatesSymlinks(t *testing.T) {
	dir := t.TempDir()
	etcID := filepath.Join(dir, "etc-machine-id")
	dbusSymlink := filepath.Join(dir, "dbus-symlink-machine-id")
	dbusSeparate := filepath.Join(dir, "dbus-separate-machine-id")
	if err := os.WriteFile(etcID, []byte("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(etcID, dbusSymlink); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dbusSeparate, []byte("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Symlinked dbus -> etc collapses to a single bind target.
	dedup := distinctMachineIDTargets(etcID, dbusSymlink)
	if len(dedup) != 1 || dedup[0] != etcID {
		t.Fatalf("expected deduplicated single target [%s], got %v", etcID, dedup)
	}
	// Separate inode keeps both bind targets.
	both := distinctMachineIDTargets(etcID, dbusSeparate)
	if len(both) != 2 || both[0] != etcID || both[1] != dbusSeparate {
		t.Fatalf("expected both distinct targets, got %v", both)
	}
}

func TestAgyEnvWithIdentityLocksXDGAndStripsAllLocaleOverrides(t *testing.T) {
	home := "/var/lib/apiary/volumes/hv-agy-test"
	base := []string{
		"PATH=/usr/bin",
		"HOME=/root",
		"XDG_CONFIG_HOME=/shared/config",
		"XDG_DATA_HOME=/shared/data",
		"XDG_CACHE_HOME=/shared/cache",
		"XDG_STATE_HOME=/shared/state",
		"TZ=UTC",
		"LANG=C",
		"LANGUAGE=en_GB",
		"LC_ALL=C",
		"LC_CTYPE=UTF-8",
		"LC_TIME=C",
		"HOSTNAME=host-shared",
	}
	id := DeviceIdentity{
		Hostname: "XPS9530-A1B2C",
		Timezone: "Asia/Tokyo",
		Lang:     "ja_JP.UTF-8",
	}
	env := AgyEnvWithIdentity(home, base, id)
	envMap := make(map[string]string, len(env))
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		envMap[k] = v
	}
	want := map[string]string{
		"HOME":            home,
		"XDG_CONFIG_HOME": filepath.Join(home, ".config"),
		"XDG_DATA_HOME":   filepath.Join(home, ".local", "share"),
		"XDG_CACHE_HOME":  filepath.Join(home, ".cache"),
		"XDG_STATE_HOME":  filepath.Join(home, ".local", "state"),
		"TZ":              "Asia/Tokyo",
		"LANG":            "ja_JP.UTF-8",
		"HOSTNAME":        "XPS9530-A1B2C",
	}
	for k, wv := range want {
		if envMap[k] != wv {
			t.Errorf("env[%s] = %q, want %q", k, envMap[k], wv)
		}
	}
	for _, stripped := range []string{"LC_ALL", "LC_CTYPE", "LC_TIME", "LANGUAGE"} {
		if _, exists := envMap[stripped]; exists {
			t.Errorf("%s must be stripped when identity Lang is configured", stripped)
		}
	}
}

func TestPrepareIsolatedTurnHomeSkipsApiaryMetadataAndLinksXDGDirs(t *testing.T) {
	baseHome := t.TempDir()
	workDir := t.TempDir()
	id := DeviceIdentity{
		Hostname:      "LAT5450-X1",
		ContainerUUID: "3ce97039-0c32-4972-8757-ef26f8b51c89",
	}
	if _, err := EnsureDeviceIdentity(baseHome, id); err != nil {
		t.Fatal(err)
	}
	turnHome, err := prepareIsolatedTurnHome(baseHome, workDir, "http://127.0.0.1:9999/mcp", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(turnHome, agyMachineIDFilename)); !os.IsNotExist(err) {
		t.Fatalf(".apiary-machine-id must not be symlinked into turnHome")
	}
	for _, sub := range []string{".config", ".local", ".cache"} {
		st, err := os.Lstat(filepath.Join(turnHome, sub))
		if err != nil || st.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("expected %s to be symlinked into turnHome: %v", sub, err)
		}
	}
}

func TestStartLoginWithIdentitySharesInstallationIDAndPromotesConfig(t *testing.T) {
	baseHome := t.TempDir()
	id := DeviceIdentity{
		Hostname:      "DESKTOP-LOGIN1",
		ContainerUUID: "59d9735f-c5f9-48b9-95e5-727dec183fc6",
		Timezone:      "Asia/Tokyo",
		Lang:          "ja_JP.UTF-8",
	}
	// Fake agy binary that records its observed installation_id, writes a
	// credential-user-scope under XDG_CONFIG_HOME, prints a login URL, and exits on stdin.
	bin := filepath.Join(t.TempDir(), "fake-agy")
	outRecord := filepath.Join(t.TempDir(), "observed-install-id.txt")
	script := "#!/bin/sh\n" +
		"cat \"$HOME/.gemini/antigravity-cli/installation_id\" > \"" + outRecord + "\" 2>/dev/null || true\n" +
		"mkdir -p \"$XDG_CONFIG_HOME/antigravity\"\n" +
		"printf 'scope-v1' > \"$XDG_CONFIG_HOME/antigravity/credential-user-scope\"\n" +
		"echo 'https://accounts.google.com/o/oauth2/auth?client_id=test'\n" +
		"read line\n" +
		"exit 0\n"
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	sess, err := StartLoginWithIdentity(ctx, bin, baseHome, "", id)
	if err != nil {
		t.Fatalf("StartLoginWithIdentity: %v", err)
	}
	defer sess.Cancel()

	if err := sess.SubmitCode(ctx, "auth-code-123"); err != nil {
		t.Fatalf("SubmitCode: %v", err)
	}
	observed, err := os.ReadFile(outRecord)
	if err != nil {
		t.Fatalf("read observed installation_id: %v", err)
	}
	if strings.TrimSpace(string(observed)) != "59d9735f-c5f9-48b9-95e5-727dec183fc6" {
		t.Fatalf("login process observed installation_id=%q, want account ContainerUUID", string(observed))
	}

	sess.PromoteConfig(baseHome)
	promoted, err := os.ReadFile(filepath.Join(baseHome, ".config", "antigravity", "credential-user-scope"))
	if err != nil || string(promoted) != "scope-v1" {
		t.Fatalf("PromoteConfig did not preserve credential-user-scope: %q (%v)", string(promoted), err)
	}
}

func TestBuildBwrapArgsIsolatesMachineIDHostnameAndPIDWithoutBreakingLoopback(t *testing.T) {
	args := buildBwrapArgs(
		"/var/lib/apiary/volumes/hv-1/.apiary-machine-id",
		"T14G4-9X2KQ",
		[]string{"/etc/machine-id", "/var/lib/dbus/machine-id"},
		"/var/lib/apiary/runtimes/agy/1.6.4/agy",
		[]string{"usage", "--output-format", "json"},
	)
	if slices.Contains(args, "--unshare-net") {
		t.Fatalf("must not unshare network (breaks loopback MCP and egressd proxy): %v", args)
	}
	joined := strings.Join(args, " ")
	for _, want := range []string{
		"--bind / /",
		"--dev-bind /dev /dev",
		"--proc /proc",
		"--ro-bind /var/lib/apiary/volumes/hv-1/.apiary-machine-id /etc/machine-id",
		"--ro-bind /var/lib/apiary/volumes/hv-1/.apiary-machine-id /var/lib/dbus/machine-id",
		"--unshare-user --unshare-pid --unshare-uts --hostname T14G4-9X2KQ --die-with-parent -- /var/lib/apiary/runtimes/agy/1.6.4/agy usage --output-format json",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("bwrap args missing %q:\nfull: %s", want, joined)
		}
	}
}
