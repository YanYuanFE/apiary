package agybridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/creack/pty"
	"github.com/hinshun/vt10x"
)

var (
	agyTelemetryFocusedRowRe = regexp.MustCompile(`(?im)^\s*>\s*Enable Telemetry\b`)
	agyTelemetryOffRowRe     = regexp.MustCompile(`(?im)^\s*>?\s*Enable Telemetry\s+off\b`)
	agyTelemetrySelectedOff  = regexp.MustCompile(`(?m)^\s*>\s*off\b`)
)

// DisableAccountTelemetry launches a short-lived interactive `agy` PTY under homeDir,
// opens `/config`, inspects the cloud-synced "Enable Telemetry" setting, and switches it
// to "off" when currently "on".
//
// It returns changed=true when the setting was toggled off, and changed=false, err=nil
// when telemetry is already off or the option is absent (e.g. managed Workspace accounts).
func DisableAccountTelemetry(ctx context.Context, agyBin, homeDir, proxyURL string) (bool, error) {
	return DisableAccountTelemetryWithIdentity(ctx, agyBin, homeDir, proxyURL, DeviceIdentity{})
}

func DisableAccountTelemetryWithIdentity(ctx context.Context, agyBin, homeDir, proxyURL string, id DeviceIdentity) (bool, error) {
	agyBin = strings.TrimSpace(agyBin)
	homeDir = strings.TrimSpace(homeDir)
	if agyBin == "" {
		return false, errors.New("agy binary not configured")
	}
	if homeDir == "" {
		return false, errors.New("agy home directory not configured")
	}
	if signedOut(homeDir) {
		return false, errors.New("agy is signed out")
	}
	if err := SettleHome(homeDir); err != nil {
		return false, fmt.Errorf("settle home: %w", err)
	}

	workDir, err := os.MkdirTemp("", "ws-cfg-*")
	if err != nil {
		return false, fmt.Errorf("create temp workspace: %w", err)
	}
	defer os.RemoveAll(workDir)

	settingsBytes, _ := json.Marshal(map[string]any{
		"trustedWorkspaces": []string{workDir},
	})
	logsBefore := snapshotAgyLogs(homeDir)

	cmd := agyCommand(context.Background(), agyBin, homeDir, id, "--settings", string(settingsBytes))
	cmd.Dir = workDir
	env := AgyEnvWithIdentity(homeDir, os.Environ(), id)
	if p := strings.TrimSpace(proxyURL); p != "" {
		env = append(env,
			"HTTP_PROXY="+p, "HTTPS_PROXY="+p, "ALL_PROXY="+p,
			"http_proxy="+p, "https_proxy="+p, "all_proxy="+p,
		)
	}
	cmd.Env = env

	ptmx, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: 50, Cols: 140})
	if err != nil {
		return false, fmt.Errorf("start agy pty: %w", err)
	}

	var cleanupOnce sync.Once
	cleanup := func() {
		cleanupOnce.Do(func() {
			_ = ptmx.Close()
			if cmd.Process != nil {
				if pid := cmd.Process.Pid; pid > 0 {
					_ = syscall.Kill(-pid, syscall.SIGKILL)
				}
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
	}
	defer cleanup()

	var screenMu sync.Mutex
	var screenText string
	redraw := make(chan struct{}, 1)
	exitedCh := make(chan error, 1)

	go func() {
		vt := vt10x.New(vt10x.WithSize(140, 50))
		buf := make([]byte, 8192)
		used := 0
		for {
			n, rerr := ptmx.Read(buf[used:])
			if n > 0 {
				chunk := string(buf[used : used+n])
				answerTerminalQueries(ptmx, chunk)
				if strings.Contains(chunk, "\x1b[6n") {
					_, _ = ptmx.Write([]byte("\x1b[1;1R"))
				}
				if strings.Contains(chunk, "\x1b[c") || strings.Contains(chunk, "\x1b[0c") {
					_, _ = ptmx.Write([]byte("\x1b[?62;c"))
				}
				used += n
				end := used
				for i := used - 1; i >= 0 && i >= used-utf8.UTFMax; i-- {
					if utf8.RuneStart(buf[i]) {
						if !utf8.FullRune(buf[i:used]) {
							end = i
						}
						break
					}
				}
				_, _ = vt.Write(buf[:end])
				used = copy(buf, buf[end:used])
				next := vt.String()
				screenMu.Lock()
				if next != screenText {
					screenText = next
					select {
					case redraw <- struct{}{}:
					default:
					}
				}
				screenMu.Unlock()
			}
			if rerr != nil {
				exitedCh <- rerr
				return
			}
		}
	}()

	getScreen := func() string {
		screenMu.Lock()
		defer screenMu.Unlock()
		return screenText
	}

	waitFor := func(timeout time.Duration, match func(string) bool) (string, bool, error) {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			s := getScreen()
			if match(s) {
				return s, true, nil
			}
			select {
			case <-ctx.Done():
				return s, false, ctx.Err()
			case err := <-exitedCh:
				return getScreen(), false, fmt.Errorf("agy exited early: %v", err)
			case <-timer.C:
				return getScreen(), false, nil
			case <-redraw:
			case <-tick.C:
			}
		}
	}

	writeKey := func(s string) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		_, err := ptmx.Write([]byte(s))
		return err
	}

	// 1. Wait for interactive prompt, auto-dismissing trust or startup notices.
	var lastDismiss time.Time
	trusted := false
	dismissed := 0
	_, ok, err := waitFor(25*time.Second, func(s string) bool {
		if !trusted && detectAgyPromptKind(s) == "trust" {
			trusted = true
			_ = writeKey("\r")
			return false
		}
		if startupNotice(s) && dismissed < 5 && time.Since(lastDismiss) >= time.Second {
			dismissed++
			lastDismiss = time.Now()
			_ = writeKey("\x1b")
			return false
		}
		return strings.Contains(s, readyMarker)
	})
	if err != nil {
		return false, err
	}
	if !ok {
		return false, errors.New("timed out waiting for agy prompt")
	}

	// 2. Let agy finish loading remote account config/telemetry state (bounded to 3s).
	_, _, err = waitFor(3*time.Second, func(string) bool {
		return agyExperimentsReady(homeDir, workDir, logsBefore)
	})
	if err != nil {
		return false, err
	}

	// 3. Open /config settings panel.
	openConfig := func() (bool, error) {
		if err := writeKey("/config\r"); err != nil {
			return false, err
		}
		_, opened, werr := waitFor(6*time.Second, func(s string) bool {
			return strings.Contains(s, "Settings") && strings.Contains(s, "Search:")
		})
		return opened, werr
	}
	opened, err := openConfig()
	if err != nil {
		return false, err
	}
	if !opened {
		_ = writeKey("\x1b")
		if !waitAgy(ctx, 400*time.Millisecond) {
			return false, ctx.Err()
		}
		opened, err = openConfig()
		if err != nil {
			return false, err
		}
		if !opened {
			return false, errors.New("failed to open agy /config settings panel")
		}
	}

	// 4. Filter to "Enable Telemetry" and wait until the cursor ">" lands on it.
	if err := writeKey("telemetry"); err != nil {
		return false, err
	}
	filteredScreen, foundRow, err := waitFor(4*time.Second, func(s string) bool {
		return agyTelemetryFocusedRowRe.MatchString(s)
	})
	if err != nil {
		return false, err
	}
	if !foundRow {
		// Option not present (e.g. Workspace/Enterprise account where telemetry is managed off).
		return false, nil
	}
	if agyTelemetryOffRowRe.MatchString(filteredScreen) {
		return false, nil
	}

	// 5. Open the Enable Telemetry submenu to confirm exact current state before modifying.
	if err := writeKey("\r"); err != nil {
		return false, err
	}
	subScreen, openedSub, err := waitFor(4*time.Second, func(s string) bool {
		return strings.Contains(s, "Enable Telemetry") &&
			(strings.Contains(s, "on (current)") || strings.Contains(s, "off (current)"))
	})
	if err != nil {
		return false, err
	}
	if !openedSub {
		return false, errors.New("timed out waiting for Enable Telemetry submenu")
	}
	if strings.Contains(subScreen, "off (current)") {
		return false, nil
	}
	if !strings.Contains(subScreen, "on (current)") {
		return false, errors.New("unexpected Enable Telemetry submenu state")
	}

	// Move highlight from "on (current)" down to "off" and verify selection before saving.
	if err := writeKey("\x1b[B"); err != nil {
		return false, err
	}
	_, selectedOff, err := waitFor(3*time.Second, func(s string) bool {
		return agyTelemetrySelectedOff.MatchString(s)
	})
	if err != nil {
		return false, err
	}
	if !selectedOff {
		return false, errors.New("could not highlight off option in Enable Telemetry submenu")
	}

	if err := writeKey("\r"); err != nil {
		return false, err
	}
	_, confirmedOff, err := waitFor(6*time.Second, func(s string) bool {
		return agyTelemetryOffRowRe.MatchString(s)
	})
	if err != nil {
		return false, err
	}
	if !confirmedOff {
		return false, errors.New("telemetry toggle did not confirm off state")
	}

	// Give the cloud preference RPC a brief settle window and exit gracefully.
	_ = waitAgy(ctx, 1500*time.Millisecond)
	_ = writeKey("\x1b\x1b")
	_ = waitAgy(ctx, 300*time.Millisecond)
	_ = writeKey("\x04\x04")
	_ = waitAgy(ctx, 500*time.Millisecond)
	return true, nil
}
