package agybridge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	MCPServerName       = "tools"
	MaxAgyToolNameLen   = 64
	defaultInstructions = "Answer in text. Every tool is turned off in this session."
	toolInstructions    = "The user's tools are given to you as mcp_tools_<name>: each is the tool the conversation calls <name>, run on the user's computer. Call them when the task needs one."
	agyRestartNote      = "A notice that your subagents and background tasks have been stopped due to a server restart is about agy's own process only: the user's tools, and any work started with them, were not stopped by it, so don't stop or start any of that work again because of it."
)

func sessionInstructions(hasTools bool, pdfDir string) string {
	pdfDir = strings.TrimSpace(pdfDir)
	if !hasTools {
		if pdfDir == "" {
			return defaultInstructions
		}
		return "Answer in text. Every tool is turned off in this session, except read_file, which is enabled only to read the attached PDF files under " + pdfDir + ". Read any attached PDF with read_file before answering."
	}
	own := "agy's own tools are turned off in this session."
	if pdfDir != "" {
		own = "agy's own tools are turned off in this session except read_file, which is enabled only to read the attached PDF files under " + pdfDir + ". Read any attached PDF with read_file before answering."
	}
	return own + " " + toolInstructions + " " + agyRestartNote
}

var (
	signInLinkRe = regexp.MustCompile(`https://accounts\.google\.com/[^\s"'<>]+`)
	noLoginRe    = regexp.MustCompile(`Prompts are read only from|unexpected argument "acp|Usage:`)
	// Bundled skills excluded from agy's prompt index (aligned with opencode-agy-tui-auth@0.1.33).
	bundledSkills = []string{
		"agy-customizations", "antigravity-guide", "antigravity_guide", "automation", "conversations",
		"generative_ui", "mcp-app-development", "migrate-agent-settings", "migrate-workflows",
		"native_swarm", "permissioned-github", "plugin", "run-workflow", "swarm", "swarm_monitor",
		"swarm_narrator", "swarm_pane", "ui-plugin-navigation",
	}
)

// AgyEnv builds the isolated environment for running agy under an account's dedicated home.
// Force file storage even on agy versions that prefer the OS keyring over SSH.
func AgyEnv(homeDir string, baseEnv []string) []string {
	return AgyEnvWithIdentity(homeDir, baseEnv, DeviceIdentity{})
}

// AgyEnvWithIdentity builds the isolated environment for running agy under
// homeDir, locking XDG base directories inside homeDir and applying per-account
// timezone, locale, and hostname when present in id.
func AgyEnvWithIdentity(homeDir string, baseEnv []string, id DeviceIdentity) []string {
	homeDir = absHomePath(homeDir)
	out := make([]string, 0, len(baseEnv)+14)
	hasCompactOverride := false
	tz := strings.TrimSpace(id.Timezone)
	lang := strings.TrimSpace(id.Lang)
	hostname := strings.TrimSpace(id.Hostname)
	for _, kv := range baseEnv {
		k, _, _ := strings.Cut(kv, "=")
		upper := strings.ToUpper(k)
		if strings.HasPrefix(upper, "MAGPIE_") {
			continue
		}
		if lang != "" && (upper == "LANG" || upper == "LANGUAGE" || strings.HasPrefix(upper, "LC_")) {
			continue
		}
		switch upper {
		case "HOME", "SSH_CONNECTION", "TERM",
			"XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_STATE_HOME",
			"AGY_CLI_DISABLE_AUTO_UPDATE", "AGY_CLI_FORCE_FILE_TOKEN_STORAGE":
			continue
		case "TZ":
			if tz != "" {
				continue
			}
		case "HOSTNAME":
			if hostname != "" {
				continue
			}
		case "AGY_CLI_AUTO_COMPACT_OVERRIDE":
			hasCompactOverride = true
		}
		out = append(out, kv)
	}
	out = append(out,
		"HOME="+homeDir,
		"XDG_CONFIG_HOME="+filepath.Join(homeDir, ".config"),
		"XDG_DATA_HOME="+filepath.Join(homeDir, ".local", "share"),
		"XDG_CACHE_HOME="+filepath.Join(homeDir, ".cache"),
		"XDG_STATE_HOME="+filepath.Join(homeDir, ".local", "state"),
		"SSH_CONNECTION=127.0.0.1 0 127.0.0.1 0",
		"TERM=xterm-256color",
		"AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1",
		"AGY_CLI_DISABLE_AUTO_UPDATE=true",
	)
	if tz != "" {
		out = append(out, "TZ="+tz)
	}
	if lang != "" {
		out = append(out, "LANG="+lang)
	}
	if hostname != "" {
		out = append(out, "HOSTNAME="+hostname)
	}
	// Default AGY_CLI_AUTO_COMPACT_OVERRIDE=100% so agy doesn't auto-compact early
	// behind 1M clients (256K on Claude 5.5, 512K on Gemini 4), while preserving
	// any caller-provided value including "" (agy-tui 0.1.98).
	if !hasCompactOverride {
		out = append(out, "AGY_CLI_AUTO_COMPACT_OVERRIDE=100%")
	}
	return out
}

// SettleHome marks agy's first-run onboarding complete inside homeDir using an atomic
// temp-file write + rename (matching Magpie settleHome), so interactive TUI sessions
// never block on onboarding prompts and read-only/root-owned files in a writable cache dir
// are cleanly replaced.
func SettleHome(homeDir string) error {
	file := filepath.Join(homeDir, ".gemini", "antigravity-cli", "cache", "onboarding.json")
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		return err
	}
	state := map[string]any{}
	if b, err := os.ReadFile(file); err == nil {
		_ = json.Unmarshal(b, &state)
	}
	if state["consumerOnboardingComplete"] == true && state["onboardingComplete"] == true {
		return nil
	}
	state["consumerOnboardingComplete"] = true
	state["onboardingComplete"] = true
	b, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.%d.%d.tmp", file, os.Getpid(), time.Now().UnixNano())
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, file); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// agyDeniedPermissions matches opencode-agy-tui-auth@0.1.33's AGY_DENIED rules so agy's
// built-in file, shell, and URL tools are rejected by permission policy before prompting.
var agyDeniedPermissions = []string{
	"read_file(*)",
	"write_file(*)",
	"command(*)",
	"execute_url(*)",
}

var agyDeniedWithPDFPermissions = []string{
	"write_file(*)",
	"command(*)",
	"execute_url(*)",
}

var (
	agyHomeSensitiveSubdirs = []string{".ssh", ".aws", ".gnupg", ".config", ".gemini", "Documents", "Desktop", "Downloads"}
	agyPosixDenyRoots       = []string{"/etc", "/private/etc", "/root", "/home", "/Users", "/proc", "/sys", "/run", "/opt", "/srv", "/mnt", "/media"}
)

const agyMaxSiblingDeny = 128

func isPathAncestorOrSelf(cand, target string) bool {
	if cand == "" || target == "" {
		return false
	}
	c := filepath.Clean(cand)
	t := filepath.Clean(target)
	if c == t {
		return true
	}
	if c == string(filepath.Separator) {
		return true
	}
	return strings.HasPrefix(t, c+string(filepath.Separator))
}

// pdfDenyRules builds agy's permissions.deny list when read_file is scoped to pdfDir,
// matching Magpie agy-tui 0.1.83 pdfDenyRules (directory syntax without trailing "/*").
func pdfDenyRules(workDir, pdfDir, homeDir, ownHome string) []string {
	rules := append([]string(nil), agyDeniedWithPDFPermissions...)
	seen := make(map[string]bool)
	normPDF := filepath.Clean(pdfDir)
	realPDF := normPDF
	if resolved, err := filepath.EvalSymlinks(normPDF); err == nil && resolved != "" {
		realPDF = filepath.Clean(resolved)
	}
	resolveCanonical := func(p string) string {
		if rp, err := filepath.EvalSymlinks(p); err == nil && rp != "" {
			return filepath.Clean(rp)
		}
		// If the leaf does not exist yet (e.g. ownHome before prepareIsolatedTurnHome),
		// resolve its existing parent so symlinked prefixes like /var -> /private/var are covered.
		parent := filepath.Dir(p)
		if parent != "" && parent != p {
			if rp, err := filepath.EvalSymlinks(parent); err == nil && rp != "" {
				return filepath.Join(filepath.Clean(rp), filepath.Base(p))
			}
		}
		return ""
	}
	overlapsPDF := func(p string) bool {
		if p == "" {
			return true
		}
		cp := filepath.Clean(p)
		if isPathAncestorOrSelf(cp, normPDF) || isPathAncestorOrSelf(cp, realPDF) {
			return true
		}
		if rp := resolveCanonical(cp); rp != "" {
			if isPathAncestorOrSelf(rp, normPDF) || isPathAncestorOrSelf(rp, realPDF) {
				return true
			}
		}
		return false
	}
	addOne := func(p string) {
		p = filepath.Clean(p)
		if p == "" || p == "." || p == string(filepath.Separator) || overlapsPDF(p) || seen[p] {
			return
		}
		seen[p] = true
		rules = append(rules, "read_file("+p+")")
	}
	addDeny := func(p string) {
		if strings.TrimSpace(p) == "" {
			return
		}
		cp := filepath.Clean(p)
		addOne(cp)
		if rp := resolveCanonical(cp); rp != "" && rp != cp {
			addOne(rp)
		}
	}
	// Walk every directory along the corridor from an ancestor down to realPDF and deny
	// all non-corridor siblings at each level (matching Magpie agy-tui 0.1.83 denyCorridorSiblings).
	denyCorridorSiblings := func(ancestor string) {
		cur := resolveCanonical(ancestor)
		if cur == "" {
			cur = filepath.Clean(ancestor)
		}
		if !isPathAncestorOrSelf(cur, realPDF) {
			return
		}
		rel, err := filepath.Rel(cur, realPDF)
		if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
			return
		}
		segs := strings.Split(rel, string(filepath.Separator))
		dir := cur
		for _, seg := range segs {
			entries, rerr := os.ReadDir(dir)
			if rerr == nil {
				added := 0
				for _, e := range entries {
					if added >= agyMaxSiblingDeny {
						break
					}
					if e.Name() == seg {
						continue
					}
					child := filepath.Join(dir, e.Name())
					if !overlapsPDF(child) {
						addDeny(child)
						added++
					}
				}
			}
			dir = filepath.Join(dir, seg)
		}
	}
	expandHome := func(h string) {
		if strings.TrimSpace(h) == "" {
			return
		}
		h = filepath.Clean(h)
		if !overlapsPDF(h) {
			addDeny(h)
			return
		}
		for _, sub := range agyHomeSensitiveSubdirs {
			addDeny(filepath.Join(h, sub))
		}
		denyCorridorSiblings(h)
	}

	addDeny(filepath.Join(workDir, ".agents"))
	addDeny(filepath.Join(workDir, "AGENTS.md"))
	expandHome(homeDir)
	expandHome(ownHome)
	if uHome, err := os.UserHomeDir(); err == nil {
		expandHome(uHome)
	}
	for _, root := range agyPosixDenyRoots {
		addDeny(root)
	}
	return rules
}

// BuildSettingsJSON builds the inline JSON passed to `agy --settings <json>`, matching
// opencode-agy-tui-auth@0.1.33 (trustedWorkspaces + permissions.deny + optional mcp(tools/*) allow).
func BuildSettingsJSON(workDir string, hasTools bool) string {
	return BuildSettingsJSONWithPDF(workDir, "", "", hasTools, "")
}

// BuildSettingsJSONWithPDF extends BuildSettingsJSON with scoped read_file(<pdfDir>) permissions
// when pdfDir is non-empty (matching Magpie agy-tui 0.1.83).
func BuildSettingsJSONWithPDF(workDir, homeDir, ownHome string, hasTools bool, pdfDir string) string {
	perms := map[string]any{}
	var allow []string
	if hasTools {
		allow = append(allow, "mcp("+MCPServerName+"/*)")
	}
	if strings.TrimSpace(pdfDir) != "" {
		perms["deny"] = pdfDenyRules(workDir, pdfDir, homeDir, ownHome)
		allow = append(allow, "read_file("+filepath.Clean(pdfDir)+")")
	} else {
		perms["deny"] = agyDeniedPermissions
	}
	if len(allow) > 0 {
		perms["allow"] = allow
	}
	b, _ := json.Marshal(map[string]any{
		"trustedWorkspaces": []string{workDir},
		"queuedMessages":    "send-immediately",
		"permissions":       perms,
	})
	return string(b)
}

// WriteDefaultAgentFiles prepares a per-turn workspace for agy's default agent (avoiding --agent's
// 4x quota multiplier from agy 1.5.17+):
//   - AGENTS.md with text-only or MCP-only instructions
//   - .agents/skills.json with {"exclude": [...]} disabling bundled skills
//   - .agents/hooks.json registering a PreToolUse gate script checking input.toolCall.name and exiting 0
//
// Returns the inline JSON string to pass to `agy --settings`.
func WriteDefaultAgentFiles(workDir, homeDir string, hasTools bool) (settingsJSON string, err error) {
	return WriteDefaultAgentFilesWithPDF(workDir, homeDir, "", hasTools, "")
}

// WriteDefaultAgentFilesWithPDF prepares a per-turn workspace with optional scoped PDF read access.
func WriteDefaultAgentFilesWithPDF(workDir, homeDir, ownHome string, hasTools bool, pdfDir string) (settingsJSON string, err error) {
	if err := os.MkdirAll(filepath.Join(workDir, ".agents"), 0o700); err != nil {
		return "", err
	}
	pdfDir = strings.TrimSpace(pdfDir)
	inst := sessionInstructions(hasTools, pdfDir)
	if err := os.WriteFile(filepath.Join(workDir, "AGENTS.md"), []byte(inst+"\n"), 0o600); err != nil {
		return "", err
	}

	excluded := append([]string(nil), bundledSkills...)
	if strings.TrimSpace(homeDir) != "" {
		builtinDir := filepath.Join(homeDir, ".gemini", "antigravity-cli", "builtin", "skills")
		if entries, rerr := os.ReadDir(builtinDir); rerr == nil {
			seen := make(map[string]bool, len(excluded))
			for _, s := range excluded {
				seen[s] = true
			}
			for _, e := range entries {
				if e.IsDir() && !seen[e.Name()] {
					seen[e.Name()] = true
					excluded = append(excluded, e.Name())
				}
			}
		}
	}
	skillsJSON, _ := json.Marshal(map[string]any{"exclude": excluded})
	if err := os.WriteFile(filepath.Join(workDir, ".agents", "skills.json"), append(skillsJSON, '\n'), 0o600); err != nil {
		return "", err
	}

	// PreToolUse gate script aligned with tool-gate.mjs: reads {"toolCall":{"name":"...","args":{...}}}
	// on stdin and always exits 0 with {"decision":"allow"} or {"decision":"deny","reason":"..."}.
	gateScript := filepath.Join(workDir, ".agents", "tool-gate.sh")
	gateBody := "#!/bin/sh\n"
	if hasTools || pdfDir != "" {
		exe, err := os.Executable()
		if err != nil {
			return "", err
		}
		quoteArg := func(s string) string {
			return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
		}
		cmdParts := []string{quoteArg(exe), "'--agy-tool-gate'"}
		if hasTools {
			cmdParts = append(cmdParts, quoteArg("mcp_"+MCPServerName+"_*"))
		}
		if pdfDir != "" {
			cmdParts = append(cmdParts, quoteArg("--pdf-dir="+filepath.Clean(pdfDir)))
		}
		gateBody += "exec " + strings.Join(cmdParts, " ") + "\n"
	} else {
		gateBody += `cat >/dev/null
printf '%s' '{"decision":"deny","reason":"This tool is turned off in this session. Use only the tools you were given."}'
exit 0
`
	}
	if err := os.WriteFile(gateScript, []byte(gateBody), 0o700); err != nil {
		return "", err
	}

	hooksJSON, _ := json.MarshalIndent(map[string]any{
		"tool-gate": map[string]any{
			"PreToolUse": []map[string]any{{
				"matcher": "*",
				"hooks": []map[string]any{{
					"type":    "command",
					"command": "'" + strings.ReplaceAll(gateScript, "'", `'\''`) + "'",
					"timeout": 10,
				}},
			}},
		},
	}, "", "  ")
	if err := os.WriteFile(filepath.Join(workDir, ".agents", "hooks.json"), append(hooksJSON, '\n'), 0o600); err != nil {
		return "", err
	}

	return BuildSettingsJSONWithPDF(workDir, homeDir, ownHome, hasTools, pdfDir), nil
}

func bareToolName(name string) string {
	for _, prefix := range []string{"mcp_" + MCPServerName + "_", "mcp_magpie_"} {
		if n, ok := strings.CutPrefix(name, prefix); ok {
			return n
		}
	}
	return name
}

const toolNameRoom = MaxAgyToolNameLen - len("mcp_"+MCPServerName+"_")

func ShortToolName(name string) string { return shortToolName(name, nil) }

func shortToolName(name string, taken map[string]bool) string {
	if len(name) <= toolNameRoom {
		return name
	}
	sum := sha256.Sum256([]byte(name))
	digest := hex.EncodeToString(sum[:])
	for n := 8; n <= 32; n += 4 {
		left := toolNameRoom - n - 2
		head := left / 3
		short := name[:head] + "_" + digest[:n] + "_" + name[len(name)-(left-head):]
		if !taken[short] {
			return short
		}
	}
	return ""
}

// LoginSession manages an active `agy acp --login` process awaiting the Google authorization code.
type LoginSession struct {
	AuthURL string
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	exited  chan struct{}
	waitErr *error
	homeDir string
}

// StartLogin spawns `agy acp --login` in homeDir (routed through proxyURL when non-empty) and returns
// the Google OAuth URL plus a session whose SubmitCode feeds the code into stdin.
func StartLogin(ctx context.Context, agyBin, homeDir, proxyURL string) (*LoginSession, error) {
	return StartLoginWithIdentity(ctx, agyBin, homeDir, proxyURL, DeviceIdentity{})
}

// StartLoginWithIdentity is like StartLogin and binds the login subprocess to
// the account's persistent DeviceIdentity (bwrap machine-id/hostname + XDG/TZ/LANG).
func StartLoginWithIdentity(ctx context.Context, agyBin, homeDir, proxyURL string, id DeviceIdentity) (*LoginSession, error) {
	if strings.TrimSpace(agyBin) == "" {
		return nil, errors.New("agy binary not configured")
	}
	baseHome := absHomePath(homeDir)
	if err := os.MkdirAll(baseHome, 0700); err != nil {
		return nil, err
	}
	if _, err := EnsureDeviceIdentity(baseHome, id); err != nil {
		return nil, fmt.Errorf("prepare agy device identity: %w", err)
	}
	loginHome, err := os.MkdirTemp(baseHome, ".apiary-login-*")
	if err != nil {
		return nil, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(loginHome)
		}
	}()
	// Carry the account's persistent installation_id into the temporary login HOME so
	// `agy acp --login` uses the same installation_id as post-login runtime traffic.
	baseInstallPath := filepath.Join(baseHome, ".gemini", "antigravity-cli", "installation_id")
	if rawInst, rerr := os.ReadFile(baseInstallPath); rerr == nil && len(bytes.TrimSpace(rawInst)) > 0 {
		loginInstallPath := filepath.Join(loginHome, ".gemini", "antigravity-cli", "installation_id")
		_ = writeFileIfAbsentAtomic(loginInstallPath, rawInst, 0o600)
	}
	homeDir = loginHome
	cmd := agyCommand(ctx, agyBin, baseHome, id, "acp", "--disable-telemetry", "--login")
	cmd.Dir = os.TempDir()
	env := AgyEnvWithIdentity(homeDir, os.Environ(), id)
	if p := strings.TrimSpace(proxyURL); p != "" {
		env = append(env,
			"HTTP_PROXY="+p,
			"HTTPS_PROXY="+p,
			"ALL_PROXY="+p,
			"http_proxy="+p,
			"https_proxy="+p,
			"all_proxy="+p,
			"NO_PROXY=",
			"no_proxy=",
		)
	}
	cmd.Env = env

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start agy acp --login: %w", err)
	}

	urlCh := make(chan string, 1)
	var outMu sync.Mutex
	var outBuf strings.Builder
	scan := func(r io.Reader) {
		sc := bufio.NewScanner(r)
		for sc.Scan() {
			line := sc.Text()
			outMu.Lock()
			outBuf.WriteString(line + "\n")
			outMu.Unlock()
			if m := signInLinkRe.FindString(line); m != "" {
				select {
				case urlCh <- m:
				default:
				}
			}
		}
	}
	go scan(stdout)
	go scan(stderr)

	exited := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(exited)
	}()

	select {
	case u := <-urlCh:
		keep = true
		return &LoginSession{
			AuthURL: u,
			cmd:     cmd,
			stdin:   stdin,
			exited:  exited,
			waitErr: &waitErr,
			homeDir: homeDir,
		}, nil
	case <-exited:
		werr := waitErr
		outMu.Lock()
		captured := outBuf.String()
		outMu.Unlock()
		if noLoginRe.MatchString(captured) {
			return nil, errors.New("agy binary is too old (requires agy >= 1.5.19 with `agy acp --login`)")
		}
		return nil, fmt.Errorf("agy acp --login exited before printing link: %w", werr)
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Kill()
		waitLoginExit(exited, 2*time.Second)
		return nil, errors.New("timed out waiting for agy sign-in link")
	case <-ctx.Done():
		_ = cmd.Process.Kill()
		waitLoginExit(exited, 2*time.Second)
		return nil, ctx.Err()
	}
}

// SubmitCode sends the authorization code to `agy acp --login` stdin and waits for completion.
func (s *LoginSession) SubmitCode(ctx context.Context, code string) error {
	code = strings.TrimSpace(code)
	if code == "" {
		return errors.New("authorization code is required")
	}
	if _, err := io.WriteString(s.stdin, code+"\n"); err != nil {
		return fmt.Errorf("write auth code to agy: %w", err)
	}
	_ = s.stdin.Close()
	select {
	case <-s.exited:
		if s.waitErr != nil && *s.waitErr != nil {
			return fmt.Errorf("agy acp --login failed: %w", *s.waitErr)
		}
		return SettleHome(s.homeDir)
	case <-time.After(60 * time.Second):
		_ = s.cmd.Process.Kill()
		return errors.New("timed out waiting for agy to finish login")
	case <-ctx.Done():
		_ = s.cmd.Process.Kill()
		return ctx.Err()
	}
}

// PromoteConfig copies non-token config files written under $XDG_CONFIG_HOME/antigravity
// during OAuth login (such as credential-user-scope) into destHome after login succeeds
// and passes duplicate-account validation.
func (s *LoginSession) PromoteConfig(destHome string) {
	if s == nil || strings.TrimSpace(s.homeDir) == "" || strings.TrimSpace(destHome) == "" {
		return
	}
	srcDir := filepath.Join(s.homeDir, ".config", "antigravity")
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return
	}
	dstDir := filepath.Join(absHomePath(destHome), ".config", "antigravity")
	if err := os.MkdirAll(dstDir, 0o700); err != nil {
		return
	}
	for _, e := range entries {
		if e.IsDir() || e.Type()&os.ModeSymlink != 0 {
			continue
		}
		data, rerr := os.ReadFile(filepath.Join(srcDir, e.Name()))
		if rerr != nil || len(data) == 0 {
			continue
		}
		_ = writePrivateFile(filepath.Join(dstDir, e.Name()), data)
	}
}

// Cancel terminates the pending login process.
func (s *LoginSession) Cancel() {
	if strings.HasPrefix(filepath.Base(s.homeDir), ".apiary-login-") {
		defer os.RemoveAll(s.homeDir)
	}
	if s.stdin != nil {
		_ = s.stdin.Close()
	}
	if s.cmd != nil && s.cmd.Process != nil {
		_ = s.cmd.Process.Kill()
		waitLoginExit(s.exited, 2*time.Second)
	}
}

func waitLoginExit(exited <-chan struct{}, timeout time.Duration) {
	if exited == nil {
		return
	}
	select {
	case <-exited:
	case <-time.After(timeout):
	}
}

var (
	safePDFNameRe       = regexp.MustCompile(`^[0-9a-f]{64}\.pdf$`)
	fileSchemeRe        = regexp.MustCompile(`(?i)^file:`)
	safeFileURLRe       = regexp.MustCompile(`(?i)^file://(?:localhost)?/[^?#\r\n]*$`)
	unsafeFilePercentRe = regexp.MustCompile(`(?i)%(?:00|2e|2f|5c|25)`)
	readPathKeys        = map[string]bool{
		"Path": true, "AbsolutePath": true, "FilePath": true, "TargetFile": true,
		"path": true, "file_path": true, "file": true,
	}
	readMetaIntKeys = map[string]bool{"StartLine": true, "EndLine": true, "ByteOffset": true}
	readMetaStrKeys = map[string]bool{"toolSummary": true}
)

func decodeToolGatePathArg(raw string) string {
	if raw == "" || strings.ContainsAny(raw, "\x00\r\n") {
		return ""
	}
	file := raw
	if fileSchemeRe.MatchString(file) {
		if !safeFileURLRe.MatchString(file) || unsafeFilePercentRe.MatchString(file) {
			return ""
		}
		stripped := file[len("file://"):]
		if len(stripped) >= len("localhost") && strings.EqualFold(stripped[:len("localhost")], "localhost") {
			stripped = stripped[len("localhost"):]
		}
		decoded, err := url.PathUnescape(stripped)
		if err != nil {
			return ""
		}
		file = decoded
	}
	if strings.ContainsAny(file, "\x00\r\n") {
		return ""
	}
	return file
}

func isStagedPdfInDir(pdfDir, rawPath string) bool {
	candidate := decodeToolGatePathArg(rawPath)
	if candidate == "" || !filepath.IsAbs(candidate) {
		return false
	}
	dirStat, err := os.Lstat(pdfDir)
	if err != nil || dirStat.Mode()&os.ModeSymlink != 0 || !dirStat.IsDir() {
		return false
	}
	realDir, err := filepath.EvalSymlinks(pdfDir)
	if err != nil {
		return false
	}
	normDir := filepath.Clean(pdfDir)
	base := ""
	for _, dir := range []string{normDir, realDir} {
		prefix := dir
		if !strings.HasSuffix(prefix, string(filepath.Separator)) {
			prefix += string(filepath.Separator)
		}
		if strings.HasPrefix(candidate, prefix) {
			rel := candidate[len(prefix):]
			if safePDFNameRe.MatchString(rel) {
				base = rel
				break
			}
		}
	}
	if base == "" {
		return false
	}
	expectedRealFile := filepath.Join(realDir, base)
	fileStat, err := os.Lstat(expectedRealFile)
	if err != nil || fileStat.Mode()&os.ModeSymlink != 0 || !fileStat.Mode().IsRegular() {
		return false
	}
	if st, ok := fileStat.Sys().(*syscall.Stat_t); ok && st.Nlink != 1 {
		return false
	}
	resolved, err := filepath.EvalSymlinks(candidate)
	return err == nil && resolved == expectedRealFile
}

func pdfReadAllowed(pdfDirs []string, name string, rawArgs json.RawMessage) bool {
	if len(pdfDirs) == 0 || (name != "read_file" && name != "view_file") {
		return false
	}
	if len(bytes.TrimSpace(rawArgs)) == 0 {
		return false
	}
	dec := json.NewDecoder(bytes.NewReader(rawArgs))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return false
	}
	seenLower := map[string]bool{}
	var paths []string
	for dec.More() {
		kTok, err := dec.Token()
		if err != nil {
			return false
		}
		key, ok := kTok.(string)
		if !ok {
			return false
		}
		lower := strings.ToLower(key)
		if seenLower[lower] {
			return false
		}
		seenLower[lower] = true
		var val any
		if err := dec.Decode(&val); err != nil {
			return false
		}
		switch {
		case readPathKeys[key]:
			s, ok := val.(string)
			if !ok || s == "" {
				return false
			}
			paths = append(paths, s)
		case readMetaIntKeys[key]:
			num, ok := val.(json.Number)
			if !ok {
				return false
			}
			if _, err := num.Int64(); err != nil {
				return false
			}
		case readMetaStrKeys[key]:
			if _, ok := val.(string); !ok {
				return false
			}
		default:
			return false
		}
	}
	if len(paths) == 0 {
		return false
	}
	for _, p := range paths {
		matched := false
		for _, dir := range pdfDirs {
			if isStagedPdfInDir(dir, p) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// RunToolGate is the worker's PreToolUse hook (with optional allow patterns and --pdf-dir=<dir>,
// matching Magpie agy-tui 0.1.83 tool-gate.mjs). When invoked with no args, defaults to allowing
// mcp_<MCPServerName>_* for backward compatibility.
func RunToolGate(in io.Reader, out io.Writer) {
	RunToolGateArgs(nil, in, out)
}

func RunToolGateArgs(args []string, in io.Reader, out io.Writer) {
	var allowed []string
	var pdfDirs []string
	if len(args) == 0 {
		allowed = []string{"mcp_" + MCPServerName + "_*"}
	} else {
		for _, arg := range args {
			if dir, ok := strings.CutPrefix(arg, "--pdf-dir="); ok {
				if dir != "" && filepath.IsAbs(dir) && !strings.ContainsAny(dir, "\x00\r\n") {
					pdfDirs = append(pdfDirs, dir)
				}
			} else if arg != "" {
				allowed = append(allowed, arg)
			}
		}
	}
	var input struct {
		ToolCall struct {
			Name string          `json:"name"`
			Args json.RawMessage `json:"args"`
		} `json:"toolCall"`
	}
	b, err := io.ReadAll(io.LimitReader(in, 16<<20))
	name := ""
	if err == nil && json.Unmarshal(b, &input) == nil {
		name = input.ToolCall.Name
	}
	ok := false
	if name != "" {
		for _, pat := range allowed {
			if strings.HasSuffix(pat, "*") {
				if strings.HasPrefix(name, strings.TrimSuffix(pat, "*")) {
					ok = true
					break
				}
			} else if name == pat {
				ok = true
				break
			}
		}
		if !ok && pdfReadAllowed(pdfDirs, name, input.ToolCall.Args) {
			ok = true
		}
	}
	if ok {
		_, _ = io.WriteString(out, `{"decision":"allow"}`)
		return
	}
	label := name
	if label == "" {
		label = "This tool"
	}
	resp, _ := json.Marshal(map[string]string{
		"decision": "deny",
		"reason":   label + " is turned off in this session. Use only the tools you were given.",
	})
	_, _ = out.Write(resp)
}
