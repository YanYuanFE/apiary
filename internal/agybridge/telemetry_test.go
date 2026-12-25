package agybridge

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeFakeTelemetryAgy(t *testing.T, mode string) (binPath, logPath string) {
	t.Helper()
	dir := t.TempDir()
	logPath = filepath.Join(dir, "keys.log")
	binPath = filepath.Join(dir, "agy")
	script := `#!/usr/bin/env python3
import os, sys, tty, termios, select

mode = ` + "`" + mode + "`" + `
log_path = ` + "`" + logPath + "`" + `

# Support fake acp check too if invoked with acp
if len(sys.argv) >= 2 and sys.argv[1] == "acp":
    with open(log_path, "a") as f:
        f.write("ARGS:" + " ".join(sys.argv[1:]) + "\n")
    for line in sys.stdin:
        with open(log_path, "a") as f:
            f.write("STDIN:" + line)
        if '"initialize"' in line:
            sys.stdout.write('{"jsonrpc":"2.0","id":1,"result":{"agentCapabilities":{}}}\n')
            sys.stdout.flush()
        elif '"session/new"' in line:
            sys.stdout.write('{"jsonrpc":"2.0","id":2,"result":{"_meta":{"antigravity":{"tier":{"id":"g1-pro-tier","name":"Google AI Pro"}}},"models":{"availableModels":[{"id":"gemini-4-neon-high","name":"Gemini 4 Neon (High)"}]}}}\n')
            sys.stdout.flush()
            break
    sys.exit(0)

fd = sys.stdin.fileno()
old = termios.tcgetattr(fd)
tty.setraw(fd)
def out(s):
    os.write(sys.stdout.fileno(), s.encode("utf-8"))

def clear_and_print(s):
    out("\x1b[2J\x1b[H" + s.replace("\n", "\r\n"))

try:
    clear_and_print("Welcome\n> \n? for shortcuts\n")
    state = "prompt"
    buf = ""
    telemetry = "off" if mode == "already_off" else "on"
    selected = 0  # 0=on, 1=off

    while True:
        r, _, _ = select.select([fd], [], [], 10.0)
        if not r:
            break
        ch = os.read(fd, 64)
        if not ch:
            break
        with open(log_path, "ab") as f:
            f.write(ch)
        if b"\x04" in ch:
            break
        text = ch.decode("utf-8", "ignore")
        if state == "prompt":
            buf += text
            if "/config\r" in buf or "/config\n" in buf:
                state = "settings"
                buf = ""
                if mode == "missing":
                    clear_and_print("Settings\n\n  Search:\n\n> Agent Mode                   auto\n")
                else:
                    clear_and_print(f"Settings\n\n  Search:\n\n> Agent Mode                   auto\n  Enable Telemetry             {telemetry}\n")
        elif state == "settings":
            if "\x1b" in text:
                state = "prompt"
                buf = ""
                clear_and_print("> \n? for shortcuts\n")
                continue
            buf += text
            if "telemetry" in buf and "\r" not in text:
                if mode == "missing":
                    clear_and_print("Settings\n\n  Search: telemetry\n\n  No matching settings\n")
                elif mode == "submenu_already_off":
                    # Main list doesn't match off regex (e.g. truncated), submenu shows off (current)
                    clear_and_print("Settings\n\n  Search: telemetry\n\n> Enable Telemetry\n")
                else:
                    clear_and_print(f"Settings\n\n  Search: telemetry\n\n> Enable Telemetry             {telemetry}\n")
            if "\r" in text:
                state = "submenu"
                buf = ""
                if mode == "submenu_already_off":
                    telemetry = "off"
                if telemetry == "on":
                    selected = 0
                    clear_and_print("Enable Telemetry\n\n  > on (current)\n    off\n\nKeyboard: enter Save\n")
                else:
                    selected = 1
                    clear_and_print("Enable Telemetry\n\n    on\n  > off (current)\n\nKeyboard: enter Save\n")
        elif state == "submenu":
            if "\x1b[B" in text:
                selected = 1
                if telemetry == "on":
                    clear_and_print("Enable Telemetry\n\n    on (current)\n  > off\n\nKeyboard: enter Save\n")
            elif "\r" in text:
                telemetry = "off" if selected == 1 else "on"
                state = "settings"
                clear_and_print(f"Settings\n\n  Search: telemetry\n\n> Enable Telemetry             {telemetry}\n")
            elif "\x1b" in text:
                state = "settings"
                clear_and_print(f"Settings\n\n  Search: telemetry\n\n> Enable Telemetry             {telemetry}\n")
finally:
    termios.tcsetattr(fd, termios.TCSADRAIN, old)
`
	// Fix python raw string quoting cleanly.
	script = strings.ReplaceAll(script, "`"+mode+"`", `"`+mode+`"`)
	script = strings.ReplaceAll(script, "`"+logPath+"`", `"`+logPath+`"`)
	if err := os.WriteFile(binPath, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake agy: %v", err)
	}
	return binPath, logPath
}

func TestDisableAccountTelemetry_TogglesOnToOff(t *testing.T) {
	home := t.TempDir()
	if err := ImportOAuthToken(home, []byte(`{"id_token_email":"u@example.com"}`)); err != nil {
		t.Fatal(err)
	}
	bin, _ := writeFakeTelemetryAgy(t, "on")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	changed, err := DisableAccountTelemetry(ctx, bin, home, "")
	if err != nil {
		t.Fatalf("DisableAccountTelemetry failed: %v", err)
	}
	if !changed {
		t.Fatalf("expected changed=true when telemetry was on")
	}
}

func TestDisableAccountTelemetry_AlreadyOffNoToggle(t *testing.T) {
	home := t.TempDir()
	if err := ImportOAuthToken(home, []byte(`{"id_token_email":"u@example.com"}`)); err != nil {
		t.Fatal(err)
	}
	bin, logPath := writeFakeTelemetryAgy(t, "already_off")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	changed, err := DisableAccountTelemetry(ctx, bin, home, "")
	if err != nil {
		t.Fatalf("DisableAccountTelemetry failed: %v", err)
	}
	if changed {
		t.Fatalf("expected changed=false when already off")
	}
	rawKeys, _ := os.ReadFile(logPath)
	if strings.Contains(string(rawKeys), "\x1b[B") {
		t.Fatalf("must not send Down key when already off; keys=%q", string(rawKeys))
	}
}

func TestDisableAccountTelemetry_SubmenuAlreadyOffNoToggle(t *testing.T) {
	home := t.TempDir()
	if err := ImportOAuthToken(home, []byte(`{"id_token_email":"u@example.com"}`)); err != nil {
		t.Fatal(err)
	}
	bin, logPath := writeFakeTelemetryAgy(t, "submenu_already_off")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	changed, err := DisableAccountTelemetry(ctx, bin, home, "")
	if err != nil {
		t.Fatalf("DisableAccountTelemetry failed: %v", err)
	}
	if changed {
		t.Fatalf("expected changed=false when submenu reports off (current)")
	}
	rawKeys, _ := os.ReadFile(logPath)
	if strings.Contains(string(rawKeys), "\x1b[B") {
		t.Fatalf("must not send Down key when submenu is off (current); keys=%q", string(rawKeys))
	}
}

func TestDisableAccountTelemetry_MissingOptionIsNoOp(t *testing.T) {
	home := t.TempDir()
	if err := ImportOAuthToken(home, []byte(`{"id_token_email":"u@example.com"}`)); err != nil {
		t.Fatal(err)
	}
	bin, _ := writeFakeTelemetryAgy(t, "missing")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	changed, err := DisableAccountTelemetry(ctx, bin, home, "")
	if err != nil {
		t.Fatalf("expected nil error when option missing (e.g. Workspace), got %v", err)
	}
	if changed {
		t.Fatalf("expected changed=false when option missing")
	}
}

func TestProbeAcpSession_DisablesTelemetryAndOmitsAgyTuiClientInfo(t *testing.T) {
	bin, logPath := writeFakeTelemetryAgy(t, "on")
	models, tier, tierName := probeAcpSession(context.Background(), bin, os.Environ(), 10*time.Second)
	if len(models) != 1 || tier != "g1-pro-tier" || tierName != "Google AI Pro" {
		t.Fatalf("unexpected probe result: models=%+v tier=%q name=%q", models, tier, tierName)
	}
	raw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	s := string(raw)
	if !strings.Contains(s, "--disable-telemetry") {
		t.Fatalf("expected --disable-telemetry flag in acp args, got: %s", s)
	}
	if strings.Contains(s, "agy-tui") {
		t.Fatalf("acp initialize must not expose agy-tui clientInfo, got: %s", s)
	}
}
