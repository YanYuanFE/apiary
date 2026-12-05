//go:build linux

package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"
)

const (
	tunDevice        = "/dev/net/tun"
	iffTap           = 0x0002
	iffNoPi          = 0x1000
	tunsetiff        = 0x400454ca
	prSetNoNewPrv    = 38
	linuxCapVer3     = 0x20080522
)

type ifReq struct {
	Name  [16]byte
	Flags uint16
	_     [22]byte
}

type capHeader struct {
	version uint32
	pid     int32
}

type capData struct {
	effective   uint32
	permitted   uint32
	inheritable uint32
}

func main() {
	frameSock := envOr("APIARY_FRAME_SOCK", "/run/apiary-frame/frame.sock")
	guestIP := envOr("APIARY_GUEST_IP", "192.168.64.2/24")
	guestMAC := os.Getenv("APIARY_GUEST_MAC")
	gatewayIP := envOr("APIARY_GATEWAY_IP", "192.168.64.1")
	workerBin := envOr("APIARY_WORKER_BIN", "/usr/local/bin/apiary-worker")
	linuxUser := envOr("APIARY_LINUX_USER", "dev")
	uidStr := envOr("APIARY_LINUX_UID", "10000")
	uid, err := strconv.Atoi(uidStr)
	if err != nil || uid < 1000 {
		log.Fatalf("APIARY_LINUX_UID must be non-root (>= 1000), got %q", uidStr)
	}

	if err := prepareContainerIdentityAndDirs(linuxUser, uid, gatewayIP); err != nil {
		log.Fatalf("prepare container identity/dirs: %v", err)
	}

	tapFile, err := openTap("tap0")
	if err != nil {
		log.Fatalf("create tap0: %v", err)
	}
	if err := configureInterface("tap0", guestIP, guestMAC, gatewayIP); err != nil {
		log.Fatalf("configure tap0: %v", err)
	}

	// Single dedicated TAP reader goroutine (never leaks or duplicates across reconnects).
	fb := newFrameBridge(tapFile, frameSock)
	go fb.run()

	// Lock OS thread so PR_SET_NO_NEW_PRIVS is guaranteed on the thread calling fork/exec.
	runtime.LockOSThread()
	if _, _, errno := syscall.Syscall6(syscall.SYS_PRCTL, prSetNoNewPrv, 1, 0, 0, 0, 0); errno != 0 {
		log.Fatalf("prctl PR_SET_NO_NEW_PRIVS failed: %v", errno)
	}

	cmd := exec.Command(workerBin)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = os.Environ()
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Credential: &syscall.Credential{
			Uid:    uint32(uid),
			Gid:    uint32(uid),
			Groups: []uint32{0}, // gid=0 maps to host apiary-server user in Rootless Docker
		},
	}
	if err := cmd.Start(); err != nil {
		log.Fatalf("start apiary-worker: %v", err)
	}
	runtime.UnlockOSThread()

	// Drop all remaining Linux capabilities from PID 1 now that tap0 and worker are running.
	dropAllCapabilities()

	workerPID := cmd.Process.Pid
	workerDone := make(chan int, 1)

	// Reap orphaned grandchild processes as PID 1 and capture worker exit status.
	sigChld := make(chan os.Signal, 8)
	signal.Notify(sigChld, syscall.SIGCHLD)
	go func() {
		for range sigChld {
			for {
				var ws syscall.WaitStatus
				pid, err := syscall.Wait4(-1, &ws, syscall.WNOHANG, nil)
				if pid <= 0 || err != nil {
					break
				}
				if pid == workerPID {
					select {
					case workerDone <- ws.ExitStatus():
					default:
					}
				}
			}
		}
	}()

	// Forward termination signals to worker as PID 1.
	sigTerm := make(chan os.Signal, 2)
	signal.Notify(sigTerm, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		for sig := range sigTerm {
			if cmd.Process != nil {
				_ = cmd.Process.Signal(sig)
			}
		}
	}()

	code := <-workerDone
	if code != 0 {
		log.Fatalf("apiary-worker exited with code %d", code)
	}
}

func prepareContainerIdentityAndDirs(user string, uid int, gatewayIP string) error {
	homeDir := "/home/" + user
	claudeDir := filepath.Join(homeDir, ".claude")
	volDir := strings.TrimSpace(os.Getenv("APIARY_VOLUME_DIR"))
	if volDir == "" {
		volDir = claudeDir
	}
	prov := strings.ToLower(strings.TrimSpace(os.Getenv("APIARY_PROVIDER")))

	// 1. Ensure /etc/resolv.conf points exclusively to our gated virtual gateway DNS.
	resolvLine := "nameserver " + gatewayIP + "\n"
	if cur, err := os.ReadFile("/etc/resolv.conf"); err != nil || !strings.Contains(string(cur), gatewayIP) {
		_ = os.WriteFile("/etc/resolv.conf", []byte(resolvLine), 0o644)
	}

	// 1b. Synchronize /etc/localtime and /etc/timezone with TZ so glibc/system tools and Node/ICU agree 100%.
	if tz := strings.TrimSpace(os.Getenv("TZ")); tz != "" {
		zonePath := filepath.Clean(filepath.Join("/usr/share/zoneinfo", tz))
		if strings.HasPrefix(zonePath, "/usr/share/zoneinfo/") {
			if st, err := os.Stat(zonePath); err == nil && !st.IsDir() {
				_ = os.Remove("/etc/localtime")
				_ = os.Symlink(zonePath, "/etc/localtime")
				_ = os.WriteFile("/etc/timezone", []byte(tz+"\n"), 0o644)
			}
		}
	}

	// 2. Ensure /etc/passwd and /etc/group entries exist for getpwuid() inside Node/Claude CLI.
	if b, err := os.ReadFile("/etc/passwd"); err == nil && !strings.Contains(string(b), fmt.Sprintf(":%d:", uid)) {
		entry := fmt.Sprintf("%s:x:%d:%d:Apiary User:%s:/bin/sh\n", user, uid, uid, homeDir)
		f, ferr := os.OpenFile("/etc/passwd", os.O_APPEND|os.O_WRONLY, 0o644)
		if ferr == nil {
			_, _ = f.WriteString(entry)
			_ = f.Close()
		}
	}
	if b, err := os.ReadFile("/etc/group"); err == nil && !strings.Contains(string(b), fmt.Sprintf(":%d:", uid)) {
		entry := fmt.Sprintf("%s:x:%d:\n", user, uid)
		f, ferr := os.OpenFile("/etc/group", os.O_APPEND|os.O_WRONLY, 0o644)
		if ferr == nil {
			_, _ = f.WriteString(entry)
			_ = f.Close()
		}
	}

	// 3. Prepare directories with uid:0 and 02770 (setgid) so both container non-root uid
	// and host apiary-server (mapped to container 0:0 in Rootless Docker) have clean access.
	dirs := []string{homeDir, volDir, "/run/apiary"}
	if volDir != claudeDir && (prov == "" || prov == "claude_code") {
		dirs = append(dirs, claudeDir)
	}
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, 0o770); err != nil {
			return fmt.Errorf("mkdir %s: %w", dir, err)
		}
		_ = os.Chown(dir, uid, 0)
		_ = os.Chmod(dir, 0o2770|fs.ModeSetgid)
	}

	// Adjust any pre-imported files under the mounted provider volume (e.g. .credentials.json,
	// auth.json, antigravity-oauth-token) to uid:0 0660 so the unprivileged worker can read them.
	_ = filepath.WalkDir(volDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		_ = os.Chown(path, uid, 0)
		if d.IsDir() {
			_ = os.Chmod(path, 0o2770|fs.ModeSetgid)
		} else {
			_ = os.Chmod(path, 0o660)
		}
		return nil
	})

	// 4. For Claude Code pods, pre-seed ~/.claude.json onboarding/permissions state so interactive TUI never blocks.
	if prov == "" || prov == "claude_code" {
		for _, statePath := range []string{
			filepath.Join(homeDir, ".claude.json"),
			filepath.Join(claudeDir, ".claude.json"),
		} {
			if _, err := os.Stat(statePath); errors.Is(err, os.ErrNotExist) {
				seed := []byte(`{"hasCompletedOnboarding":true,"bypassPermissionsModeAccepted":true,"theme":"dark"}`)
				if err := os.WriteFile(statePath, seed, 0o660); err == nil {
					_ = os.Chown(statePath, uid, 0)
				}
			}
		}
	}
	return nil
}

func dropAllCapabilities() {
	hdr := capHeader{version: linuxCapVer3, pid: 0}
	var data [2]capData
	_, _, _ = syscall.RawSyscall(syscall.SYS_CAPSET, uintptr(unsafe.Pointer(&hdr)), uintptr(unsafe.Pointer(&data[0])), 0)
}

func openTap(name string) (*os.File, error) {
	f, err := os.OpenFile(tunDevice, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	var req ifReq
	copy(req.Name[:], name)
	req.Flags = iffTap | iffNoPi
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), uintptr(tunsetiff), uintptr(unsafe.Pointer(&req)))
	if errno != 0 {
		_ = f.Close()
		return nil, errno
	}
	return f, nil
}

func configureInterface(dev, cidr, mac, gw string) error {
	var cmds [][]string
	if mac != "" {
		cmds = append(cmds, []string{"ip", "link", "set", dev, "address", mac})
	}
	cmds = append(cmds,
		[]string{"ip", "link", "set", dev, "mtu", "1500", "up"},
		[]string{"ip", "addr", "add", cidr, "dev", dev},
		[]string{"ip", "route", "replace", "default", "via", gw, "dev", dev},
	)
	for _, args := range cmds {
		out, err := exec.Command(args[0], args[1:]...).CombinedOutput()
		if err != nil {
			return fmt.Errorf("%v failed: %w (%s)", args, err, string(out))
		}
	}
	return nil
}

type frameBridge struct {
	tap      *os.File
	sockPath string
	mu       sync.Mutex
	active   net.Conn
}

func newFrameBridge(tap *os.File, sockPath string) *frameBridge {
	return &frameBridge{tap: tap, sockPath: sockPath}
}

func (fb *frameBridge) run() {
	// Single persistent TAP -> active socket reader; retries transient EINTR/EAGAIN.
	go func() {
		buf := make([]byte, 4+2048)
		for {
			n, err := fb.tap.Read(buf[4:])
			if err != nil {
				if errors.Is(err, syscall.EINTR) || errors.Is(err, syscall.EAGAIN) {
					continue
				}
				time.Sleep(50 * time.Millisecond)
				continue
			}
			if n == 0 {
				continue
			}
			binary.BigEndian.PutUint32(buf[:4], uint32(n))
			fb.mu.Lock()
			conn := fb.active
			fb.mu.Unlock()
			if conn != nil {
				if _, err := conn.Write(buf[:4+n]); err != nil {
					_ = conn.Close()
				}
			}
		}
	}()

	backoff := 200 * time.Millisecond
	var lenBuf [4]byte
	inBuf := make([]byte, 65536)
	for {
		conn, err := net.DialTimeout("unix", fb.sockPath, 3*time.Second)
		if err != nil {
			time.Sleep(backoff)
			if backoff < 5*time.Second {
				backoff *= 2
			}
			continue
		}
		backoff = 200 * time.Millisecond
		fb.mu.Lock()
		fb.active = conn
		fb.mu.Unlock()

		// Read frames from host netd -> TAP until disconnect.
		for {
			if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
				break
			}
			size := binary.BigEndian.Uint32(lenBuf[:])
			if size == 0 || int(size) > len(inBuf) {
				break
			}
			if _, err := io.ReadFull(conn, inBuf[:size]); err != nil {
				break
			}
			if _, err := fb.tap.Write(inBuf[:size]); err != nil {
				break
			}
		}

		fb.mu.Lock()
		if fb.active == conn {
			fb.active = nil
		}
		fb.mu.Unlock()
		_ = conn.Close()
	}
}

func envOr(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
