package agybridge

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	MCPServerName       = "tools"
	MaxAgyToolNameLen   = 64
	defaultInstructions = "Answer in text. Every tool is turned off in this session."
	toolInstructions    = "agy's own tools are turned off in this session. The user's tools are given to you as mcp_tools_<name>: each is the tool the conversation calls <name>, run on the user's computer. Call them when the task needs one."
)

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
	out := make([]string, 0, len(baseEnv)+6)
	for _, kv := range baseEnv {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(strings.ToUpper(k), "MAGPIE_") {
			continue
		}
		switch strings.ToUpper(k) {
		case "HOME", "SSH_CONNECTION", "TERM", "AGY_CLI_DISABLE_AUTO_UPDATE", "AGY_CLI_FORCE_FILE_TOKEN_STORAGE":
			continue
		}
		out = append(out, kv)
	}
	out = append(out,
		"HOME="+homeDir,
		"SSH_CONNECTION=127.0.0.1 0 127.0.0.1 0",
		"TERM=xterm-256color",
		"AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1",
		"AGY_CLI_DISABLE_AUTO_UPDATE=true",
	)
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

// BuildSettingsJSON builds the inline JSON passed to `agy --settings <json>`, matching
// opencode-agy-tui-auth@0.1.33 (trustedWorkspaces + permissions.deny + optional mcp(tools/*) allow).
func BuildSettingsJSON(workDir string, hasTools bool) string {
	perms := map[string]any{
		"deny": agyDeniedPermissions,
	}
	if hasTools {
		perms["allow"] = []string{"mcp(" + MCPServerName + "/*)"}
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
	if err := os.MkdirAll(filepath.Join(workDir, ".agents"), 0o700); err != nil {
		return "", err
	}
	inst := defaultInstructions
	if hasTools {
		inst = toolInstructions
	}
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

	// PreToolUse gate script aligned with tool-gate.mjs: reads {"toolCall":{"name":"..."}} on stdin
	// and always exits 0 with {"decision":"allow"} or {"decision":"deny","reason":"..."}.
	gateScript := filepath.Join(workDir, ".agents", "tool-gate.sh")
	gateBody := "#!/bin/sh\n"
	if hasTools {
		exe, err := os.Executable()
		if err != nil {
			return "", err
		}
		gateBody += "exec '" + strings.ReplaceAll(exe, "'", `'\''`) + "' --agy-tool-gate\n"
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
		"apiary-tool-gate": map[string]any{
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

	return BuildSettingsJSON(workDir, hasTools), nil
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
	if strings.TrimSpace(agyBin) == "" {
		return nil, errors.New("agy binary not configured")
	}
	if err := os.MkdirAll(homeDir, 0700); err != nil {
		return nil, err
	}
	homeDir, err := os.MkdirTemp(homeDir, ".apiary-login-*")
	if err != nil {
		return nil, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = os.RemoveAll(homeDir)
		}
	}()
	cmd := exec.CommandContext(ctx, agyBin, "acp", "--login")
	cmd.Dir = os.TempDir()
	env := AgyEnv(homeDir, os.Environ())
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

// RunToolGate is the worker's PreToolUse hook. Parse only toolCall.name,
// never similarly named fields inside the arguments of another tool.
func RunToolGate(in io.Reader, out io.Writer) {
	var input struct {
		ToolCall struct {
			Name string `json:"name"`
		} `json:"toolCall"`
	}
	b, err := io.ReadAll(io.LimitReader(in, 16<<20))
	if err == nil && json.Unmarshal(b, &input) == nil && strings.HasPrefix(input.ToolCall.Name, "mcp_"+MCPServerName+"_") {
		_, _ = io.WriteString(out, `{"decision":"allow"}`)
		return
	}
	_, _ = io.WriteString(out, `{"decision":"deny","reason":"This tool is turned off in this session. Use only the tools you were given."}`)
}
