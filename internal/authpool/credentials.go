package authpool

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/creack/pty"
)

const (
	AuthModeOAuth      = "oauth"
	AuthModeSetupToken = "setup-token"
	setupTokenFile     = ".setup_token"
)

var ErrLoginSessionEnded = errors.New("Claude 登录会话已结束，请重新生成授权链接")

var (
	authANSIRe       = regexp.MustCompile(`\x1b\[[0-9;?]*[a-zA-Z]|\x1b\][^\x07]*\x07|\r`)
	setupTokenFindRe = regexp.MustCompile(`sk-ant-oat[A-Za-z0-9_-]{20,}`)
	authURLFindRe    = regexp.MustCompile(`https://(?:claude\.ai|console\.anthropic\.com)/oauth/authorize\?[^\s"<>]+`)
)

// ValidateCredentialsJSON validates that raw is a valid Claude Code .credentials.json payload.
func ValidateCredentialsJSON(raw []byte) error {
	var parsed struct {
		ClaudeAiOauth *struct {
			AccessToken  string `json:"accessToken"`
			RefreshToken string `json:"refreshToken"`
		} `json:"claudeAiOauth"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	if parsed.ClaudeAiOauth == nil || strings.TrimSpace(parsed.ClaudeAiOauth.AccessToken) == "" {
		return errors.New("missing claudeAiOauth.accessToken in credentials JSON")
	}
	return nil
}

// ValidateSetupToken validates and normalizes an official `claude setup-token` output (`sk-ant-oat...`).
func ValidateSetupToken(raw string) (string, error) {
	token := strings.TrimSpace(raw)
	token = strings.TrimPrefix(token, "CLAUDE_CODE_OAUTH_TOKEN=")
	token = strings.Trim(token, `"'`)
	switch {
	case token == "":
		return "", errors.New("setup-token 不能为空")
	case strings.HasPrefix(token, "sk-ant-api"):
		return "", errors.New("这是 Anthropic API Key，不是订阅 setup-token（应以 sk-ant-oat 开头）")
	case !strings.HasPrefix(token, "sk-ant-oat"):
		return "", errors.New("无效的 setup-token：claude setup-token 生成的令牌应以 sk-ant-oat 开头")
	case len(token) < 24 || len(token) > 512 || strings.IndexFunc(token, func(r rune) bool {
		return unicode.IsSpace(r) || r > unicode.MaxASCII
	}) >= 0:
		return "", errors.New("无效的 setup-token：包含空白或非法字符")
	}
	return token, nil
}

// SetupTokenLabel returns a deterministic non-secret short label for a setup-token.
func SetupTokenLabel(token string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(token)))
	return "setup-token-" + hex.EncodeToString(sum[:])[:8]
}

// EnsureClaudeOnboarded marks `hasCompletedOnboarding: true` inside `<volumeDir>/.claude.json` (0600)
// while preserving any existing keys so interactive `claudetui` PTY sessions never block on first-run screens.
func EnsureClaudeOnboarded(volumeDir string) error {
	return updateClaudeProfile(volumeDir, false)
}

func updateClaudeProfile(volumeDir string, resetAccount bool) error {
	if strings.TrimSpace(volumeDir) == "" {
		return errors.New("volumeDir is required")
	}
	if err := os.MkdirAll(volumeDir, 0o700); err != nil {
		return err
	}
	profilePath := filepath.Join(volumeDir, ".claude.json")
	var m map[string]any
	if b, err := os.ReadFile(profilePath); err == nil && len(bytes.TrimSpace(b)) > 0 {
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.UseNumber()
		if dec.Decode(&m) == nil && m != nil {
			if done, _ := m["hasCompletedOnboarding"].(bool); done && !resetAccount {
				return nil
			}
		}
	}
	if m == nil {
		m = make(map[string]any)
	}
	if resetAccount {
		delete(m, "oauthAccount")
		delete(m, "additionalModelOptionsCache")
		delete(m, "modelAccessCache")
	}
	m["hasCompletedOnboarding"] = true
	encoded, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	return atomicWritePrivate(profilePath, append(encoded, '\n'))
}

func atomicWritePrivate(dest string, content []byte) error {
	tmp := dest + ".tmp"
	if err := os.WriteFile(tmp, content, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// ImportCredentials validates and atomically writes .credentials.json into volumeDir with 0600 permissions,
// clearing any stale setup-token so Claude Code uses the full OAuth sign-in cleanly.
func ImportCredentials(volumeDir string, raw []byte) error {
	if strings.TrimSpace(volumeDir) == "" {
		return errors.New("volumeDir is required")
	}
	if err := ValidateCredentialsJSON(raw); err != nil {
		return err
	}
	if err := os.MkdirAll(volumeDir, 0o700); err != nil {
		return fmt.Errorf("mkdir volumeDir: %w", err)
	}
	_ = os.Remove(filepath.Join(volumeDir, setupTokenFile))
	_ = clearSettingsEnvToken(filepath.Join(volumeDir, "settings.json"))

	dest := filepath.Join(volumeDir, ".credentials.json")
	if err := atomicWritePrivate(dest, raw); err != nil {
		return fmt.Errorf("commit credentials: %w", err)
	}
	return updateClaudeProfile(volumeDir, true)
}

// ImportSetupToken validates an `sk-ant-oat...` setup-token, removes any stale `.credentials.json`
// (so a revoked setup-token never falls back to an older sign-in), writes `.setup_token` + `settings.json` (0600),
// and ensures `.claude.json` onboarding is marked complete. Returns a non-secret display label.
func ImportSetupToken(volumeDir, rawToken string) (string, error) {
	if strings.TrimSpace(volumeDir) == "" {
		return "", errors.New("volumeDir is required")
	}
	token, err := ValidateSetupToken(rawToken)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(volumeDir, 0o700); err != nil {
		return "", fmt.Errorf("mkdir volumeDir: %w", err)
	}
	if err := os.Remove(filepath.Join(volumeDir, ".credentials.json")); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("remove stale .credentials.json: %w", err)
	}
	if err := atomicWritePrivate(filepath.Join(volumeDir, setupTokenFile), []byte(token+"\n")); err != nil {
		return "", fmt.Errorf("write .setup_token: %w", err)
	}
	if err := writeSettingsEnvToken(filepath.Join(volumeDir, "settings.json"), token); err != nil {
		return "", fmt.Errorf("write settings.json token: %w", err)
	}
	if err := updateClaudeProfile(volumeDir, true); err != nil {
		return "", fmt.Errorf("ensure claude onboarded: %w", err)
	}
	return SetupTokenLabel(token), nil
}

// ReadVolumeSetupToken returns the configured setup-token in volumeDir if present (and not overridden by .credentials.json).
func ReadVolumeSetupToken(volumeDir string) string {
	if strings.TrimSpace(volumeDir) == "" {
		return ""
	}
	if b, err := os.ReadFile(filepath.Join(volumeDir, setupTokenFile)); err == nil {
		if tok, verr := ValidateSetupToken(string(b)); verr == nil {
			return tok
		}
	}
	if b, err := os.ReadFile(filepath.Join(volumeDir, "settings.json")); err == nil {
		var parsed struct {
			Env map[string]string `json:"env"`
		}
		if json.Unmarshal(b, &parsed) == nil && parsed.Env != nil {
			if tok, verr := ValidateSetupToken(parsed.Env["CLAUDE_CODE_OAUTH_TOKEN"]); verr == nil {
				return tok
			}
		}
	}
	return ""
}

// VolumeAuthMode reports `"setup-token"`, `"oauth"`, or `""` for volumeDir.
func VolumeAuthMode(volumeDir string) string {
	if strings.TrimSpace(volumeDir) == "" {
		return ""
	}
	if _, err := os.Stat(filepath.Join(volumeDir, ".credentials.json")); err == nil {
		return AuthModeOAuth
	}
	if ReadVolumeSetupToken(volumeDir) != "" {
		return AuthModeSetupToken
	}
	return ""
}

func writeSettingsEnvToken(settingsPath, token string) error {
	var root map[string]any
	if b, err := os.ReadFile(settingsPath); err == nil && len(bytes.TrimSpace(b)) > 0 {
		_ = json.Unmarshal(b, &root)
	}
	if root == nil {
		root = make(map[string]any)
	}
	envMap, _ := root["env"].(map[string]any)
	if envMap == nil {
		envMap = make(map[string]any)
	}
	envMap["CLAUDE_CODE_OAUTH_TOKEN"] = token
	root["env"] = envMap
	encoded, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return err
	}
	return atomicWritePrivate(settingsPath, append(encoded, '\n'))
}

func clearSettingsEnvToken(settingsPath string) error {
	b, err := os.ReadFile(settingsPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var root map[string]any
	if json.Unmarshal(b, &root) != nil || root == nil {
		return nil
	}
	envMap, ok := root["env"].(map[string]any)
	if !ok || envMap == nil {
		return nil
	}
	if _, has := envMap["CLAUDE_CODE_OAUTH_TOKEN"]; !has {
		return nil
	}
	delete(envMap, "CLAUDE_CODE_OAUTH_TOKEN")
	if len(envMap) == 0 {
		delete(root, "env")
	} else {
		root["env"] = envMap
	}
	encoded, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return err
	}
	return atomicWritePrivate(settingsPath, append(encoded, '\n'))
}

// CLILoginSession tracks a running official `claude auth login` or `claude setup-token` subprocess.
type CLILoginSession struct {
	AccountID    string
	Mode         string // "oauth" | "setup-token"
	VolumeDir    string
	AuthURL      string
	CallbackPort string
	CallbackPath string
	StartedAt    time.Time

	cmd    *exec.Cmd
	stdin  io.WriteCloser
	ptmx   *os.File
	outMu  sync.Mutex
	outBuf bytes.Buffer
	cancel context.CancelFunc
	done   chan error
}

func (s *CLILoginSession) outputString() string {
	s.outMu.Lock()
	defer s.outMu.Unlock()
	return authANSIRe.ReplaceAllStringFunc(s.outBuf.String(), func(sequence string) string {
		if strings.HasPrefix(sequence, "\x1b[") && !strings.HasSuffix(sequence, "m") {
			return " "
		}
		return ""
	})
}

// CLILoginManager coordinates active `claude auth login` / `claude setup-token` sessions per Hive account.
type CLILoginManager struct {
	claudeBin string
	mu        sync.Mutex
	sessions  map[string]*CLILoginSession
}

func NewCLILoginManager(claudeBin string) *CLILoginManager {
	return &CLILoginManager{
		claudeBin: claudeBin,
		sessions:  make(map[string]*CLILoginSession),
	}
}

func (m *CLILoginManager) resolveBin() string {
	if m.claudeBin != "" {
		if st, err := os.Stat(m.claudeBin); err == nil && !st.IsDir() {
			return m.claudeBin
		}
	}
	if p, err := exec.LookPath("claude"); err == nil {
		return p
	}
	return ""
}

// Start launches official `claude auth login` in volumeDir strictly through proxyURL.
func (m *CLILoginManager) Start(parentCtx context.Context, accountID, volumeDir, proxyURL, tz, lang string) (*CLILoginSession, error) {
	return m.StartWithMode(parentCtx, accountID, volumeDir, proxyURL, tz, lang, AuthModeOAuth)
}

// StartWithMode launches either `claude auth login` (`mode="oauth"`) or `claude setup-token` (`mode="setup-token"`)
// strictly through proxyURL with matching TZ/LANG (preventing host datacenter IP & locale leakage during OAuth).
func (m *CLILoginManager) StartWithMode(parentCtx context.Context, accountID, volumeDir, proxyURL, tz, lang, mode string) (*CLILoginSession, error) {
	if strings.TrimSpace(proxyURL) == "" {
		return nil, errors.New("为防止暴露宿主机真实 IP，登录授权前请先为该实例绑定出口代理节点")
	}
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode == "" {
		mode = AuthModeOAuth
	}
	if mode != AuthModeOAuth && mode != AuthModeSetupToken {
		return nil, fmt.Errorf("unsupported auth mode %q", mode)
	}
	bin := m.resolveBin()
	if bin == "" {
		return nil, errors.New("宿主机未找到官方 claude 二进制，请先安装或使用「导入凭据」方式")
	}
	if err := os.MkdirAll(volumeDir, 0o770); err != nil {
		return nil, err
	}

	tmpDir, err := os.MkdirTemp("", "apiary-auth-*")
	if err != nil {
		return nil, err
	}
	urlFile := filepath.Join(tmpDir, "opened_url")
	opener := filepath.Join(tmpDir, "open-browser.sh")
	script := fmt.Sprintf("#!/bin/sh\nprintf '%%s' \"$1\" > %q\n", urlFile)
	if err := os.WriteFile(opener, []byte(script), 0o700); err != nil {
		_ = os.RemoveAll(tmpDir)
		return nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	var cmd *exec.Cmd
	if mode == AuthModeSetupToken {
		// Run setup-token in an isolated temporary CLAUDE_CONFIG_DIR so it never touches .credentials.json directly;
		// Complete() extracts the printed `sk-ant-oat...` token and commits it via ImportSetupToken(volumeDir, tok).
		setupCfgDir := filepath.Join(tmpDir, "setup-cfg")
		_ = os.MkdirAll(setupCfgDir, 0o700)
		_ = EnsureClaudeOnboarded(setupCfgDir)
		cmd = exec.CommandContext(ctx, bin, "setup-token")
		cmd.Dir = tmpDir
		cmd.Env = append(filteredAuthEnv(setupCfgDir, opener, proxyURL, tz, lang), "TERM=xterm-256color")
	} else {
		cmd = exec.CommandContext(ctx, bin, "auth", "login")
		cmd.Dir = tmpDir
		cmd.Env = filteredAuthEnv(volumeDir, opener, proxyURL, tz, lang)
	}

	sess := &CLILoginSession{
		AccountID: accountID,
		Mode:      mode,
		VolumeDir: volumeDir,
		StartedAt: time.Now(),
		cmd:       cmd,
		cancel:    cancel,
		done:      make(chan error, 1),
	}

	var ptyDrained chan struct{}
	if mode == AuthModeSetupToken {
		ptmx, perr := pty.StartWithSize(cmd, &pty.Winsize{Rows: 40, Cols: 512})
		if perr != nil {
			cancel()
			_ = os.RemoveAll(tmpDir)
			return nil, fmt.Errorf("start claude setup-token pty: %w", perr)
		}
		sess.ptmx = ptmx
		sess.stdin = ptmx
		ptyDrained = make(chan struct{})
		go func() {
			defer close(ptyDrained)
			buf := make([]byte, 8<<10)
			for {
				n, rerr := ptmx.Read(buf)
				if n > 0 {
					chunk := buf[:n]
					if bytes.Contains(chunk, []byte("\x1b[6n")) {
						_, _ = io.WriteString(ptmx, "\x1b[1;1R")
					}
					if bytes.Contains(chunk, []byte("\x1b[c")) || bytes.Contains(chunk, []byte("\x1b[0c")) {
						_, _ = io.WriteString(ptmx, "\x1b[?62;c")
					}
					sess.outMu.Lock()
					if sess.outBuf.Len() < (256 << 10) {
						_, _ = sess.outBuf.Write(chunk)
					}
					sess.outMu.Unlock()
				}
				if rerr != nil {
					return
				}
			}
		}()
	} else {
		stdin, serr := cmd.StdinPipe()
		if serr != nil {
			cancel()
			_ = os.RemoveAll(tmpDir)
			return nil, serr
		}
		sess.stdin = stdin
		var outCapture struct {
			sess *CLILoginSession
		}
		outCapture.sess = sess
		cmd.Stdout = writerFunc(func(p []byte) (int, error) {
			outCapture.sess.outMu.Lock()
			if outCapture.sess.outBuf.Len() < (128 << 10) {
				_, _ = outCapture.sess.outBuf.Write(p)
			}
			outCapture.sess.outMu.Unlock()
			return len(p), nil
		})
		cmd.Stderr = cmd.Stdout
		if err := cmd.Start(); err != nil {
			_ = stdin.Close()
			cancel()
			_ = os.RemoveAll(tmpDir)
			return nil, fmt.Errorf("start claude auth login: %w", err)
		}
	}

	var registered sync.WaitGroup
	registered.Add(1)
	go func() {
		waitErr := cmd.Wait()
		if ptyDrained != nil {
			timer := time.NewTimer(500 * time.Millisecond)
			select {
			case <-ptyDrained:
			case <-timer.C:
			}
			timer.Stop()
		}
		if sess.stdin != nil {
			_ = sess.stdin.Close()
		}
		_ = os.RemoveAll(tmpDir)
		sess.done <- waitErr
		registered.Wait()
		m.mu.Lock()
		if m.sessions[accountID] == sess {
			delete(m.sessions, accountID)
		}
		m.mu.Unlock()
	}()

	// Poll for captured OAuth URL (from BROWSER opener or terminal output, up to 15s).
	deadline := time.Now().Add(15 * time.Second)
	var authURL string
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(urlFile); err == nil {
			s := strings.TrimSpace(string(b))
			if strings.HasPrefix(s, "https://") {
				authURL = s
				break
			}
		}
		if match := authURLFindRe.FindString(sess.outputString()); match != "" {
			authURL = strings.TrimSpace(match)
			break
		}
		select {
		case err := <-sess.done:
			registered.Done()
			cancel()
			return nil, fmt.Errorf("claude %s exited before emitting OAuth URL: %v", mode, err)
		case <-parentCtx.Done():
			registered.Done()
			cancel()
			return nil, parentCtx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
	if authURL == "" {
		registered.Done()
		cancel()
		return nil, fmt.Errorf("timed out waiting for claude %s to emit OAuth URL", mode)
	}

	var cbPort, cbPath string
	if u, err := url.Parse(authURL); err == nil {
		if redir := u.Query().Get("redirect_uri"); redir != "" {
			if ru, err := url.Parse(redir); err == nil && ru.Scheme == "http" && ru.User == nil &&
				(ru.Hostname() == "localhost" || ru.Hostname() == "127.0.0.1") {
				cbPort = ru.Port()
				cbPath = ru.Path
			}
		}
	}
	if cbPath == "" {
		cbPath = "/callback"
	}
	sess.AuthURL = authURL
	sess.CallbackPort = cbPort
	sess.CallbackPath = cbPath

	m.mu.Lock()
	if old := m.sessions[accountID]; old != nil {
		if old.stdin != nil {
			_ = old.stdin.Close()
		}
		old.cancel()
	}
	m.sessions[accountID] = sess
	m.mu.Unlock()
	registered.Done()
	return sess, nil
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

// Cancel terminates any in-progress login session for accountID immediately.
func (m *CLILoginManager) Cancel(accountID string) {
	m.mu.Lock()
	old := m.sessions[accountID]
	delete(m.sessions, accountID)
	m.mu.Unlock()
	if old != nil {
		if old.stdin != nil {
			_ = old.stdin.Close()
		}
		old.cancel()
	}
}

func (m *CLILoginManager) HasActiveSession(accountID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sessions[accountID] != nil
}

func filteredAuthEnv(volumeDir, opener, proxyURL, tz, lang string) []string {
	if strings.TrimSpace(tz) == "" {
		tz = "America/Los_Angeles"
	}
	if strings.TrimSpace(lang) == "" {
		lang = "en_US.UTF-8"
	}
	var env []string
	for _, entry := range os.Environ() {
		name, _, _ := strings.Cut(entry, "=")
		upper := strings.ToUpper(name)
		if strings.HasPrefix(upper, "APIARY_MASTER_") ||
			strings.HasPrefix(upper, "APIARY_ADMIN_") ||
			strings.HasPrefix(upper, "APIARY_SEMANTIC_") ||
			strings.HasPrefix(upper, "APIARY_ACCESS_") ||
			strings.HasPrefix(upper, "ANTHROPIC_") ||
			upper == "CLAUDE_CODE_OAUTH_TOKEN" ||
			upper == "CLAUDECODE" || upper == "CLAUDE_CODE_ENTRYPOINT" ||
			upper == "HTTP_PROXY" || upper == "HTTPS_PROXY" || upper == "ALL_PROXY" || upper == "NO_PROXY" ||
			upper == "TZ" || upper == "LANG" || upper == "LC_ALL" {
			continue
		}
		env = append(env, entry)
	}
	return append(env,
		"CLAUDE_CONFIG_DIR="+volumeDir,
		"DBUS_SESSION_BUS_ADDRESS=",
		"BROWSER="+opener,
		"DISABLE_AUTOUPDATER=1",
		"TZ="+strings.TrimSpace(tz),
		"LANG="+strings.TrimSpace(lang),
		"HTTP_PROXY="+proxyURL,
		"HTTPS_PROXY="+proxyURL,
		"ALL_PROXY="+proxyURL,
		"NO_PROXY=127.0.0.1,localhost",
	)
}

// Complete feeds either a pasted callback URL (http://localhost:<port>/callback?...)
// or an auth code string back to the running `claude auth login` / `claude setup-token` session.
func (m *CLILoginManager) Complete(ctx context.Context, accountID, input string) error {
	input = strings.TrimSpace(input)
	if input == "" || strings.ContainsAny(input, "\r\n") {
		return errors.New("授权码或回调链接格式无效")
	}
	m.mu.Lock()
	sess := m.sessions[accountID]
	m.mu.Unlock()
	if sess == nil {
		return ErrLoginSessionEnded
	}

	callbackURL, parseErr := url.Parse(input)
	var query url.Values
	if parseErr == nil && callbackURL.IsAbs() {
		if callbackURL.Scheme != "http" || callbackURL.User != nil ||
			(callbackURL.Hostname() != "localhost" && callbackURL.Hostname() != "127.0.0.1") ||
			callbackURL.Path != sess.CallbackPath {
			return errors.New("OAuth 回调地址无效")
		}
		query, parseErr = url.ParseQuery(callbackURL.RawQuery)
	} else if strings.HasPrefix(input, "?") || strings.HasPrefix(input, "code=") {
		query, parseErr = url.ParseQuery(strings.TrimPrefix(input, "?"))
	} else if strings.Contains(input, "://") || strings.ContainsAny(input, " \t") {
		return errors.New("授权码格式无效")
	} else {
		parseErr = nil
	}
	if parseErr != nil {
		return errors.New("OAuth 查询参数无效")
	}
	if query != nil {
		code, state := query.Get("code"), query.Get("state")
		if code == "" || strings.ContainsAny(code+state, "\r\n") {
			return errors.New("OAuth 查询参数缺少有效的授权码")
		}
		if sess.CallbackPort == "" {
			input = code
			if state != "" {
				input += "#" + state
			}
		}
	}

	if query != nil && sess.CallbackPort != "" {
		localURL := url.URL{Scheme: "http", Host: "127.0.0.1:" + sess.CallbackPort, Path: sess.CallbackPath, RawQuery: query.Encode()}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, localURL.String(), nil)
		if err != nil {
			return errors.New("无法构造本地 OAuth 回调请求")
		}
		client := &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
		resp, err := client.Do(req)
		if err != nil {
			return errors.New("转发本地 OAuth 回调失败")
		}
		_ = resp.Body.Close()
	} else {
		lineEnding := "\n"
		if sess.Mode == AuthModeSetupToken {
			lineEnding = "\r"
		}
		if _, err := io.WriteString(sess.stdin, input+lineEnding); err != nil {
			return ErrLoginSessionEnded
		}
	}

	finalize := func(waitErr error) error {
		m.mu.Lock()
		if m.sessions[accountID] == sess {
			delete(m.sessions, accountID)
		}
		m.mu.Unlock()
		if sess.stdin != nil {
			_ = sess.stdin.Close()
		}
		sess.cancel()
		if sess.Mode == AuthModeSetupToken {
			outText := sess.outputString()
			if tok := setupTokenFindRe.FindString(outText); tok != "" {
				if _, ierr := ImportSetupToken(sess.VolumeDir, tok); ierr != nil {
					return ierr
				}
				return nil
			}
			return ErrLoginSessionEnded
		}
		if waitErr != nil {
			return ErrLoginSessionEnded
		}
		_ = os.Remove(filepath.Join(sess.VolumeDir, setupTokenFile))
		_ = clearSettingsEnvToken(filepath.Join(sess.VolumeDir, "settings.json"))
		_ = EnsureClaudeOnboarded(sess.VolumeDir)
		return nil
	}

	if sess.Mode == AuthModeSetupToken {
		deadline := time.NewTimer(25 * time.Second)
		defer deadline.Stop()
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case err := <-sess.done:
				return finalize(err)
			case <-ticker.C:
				if output := sess.outputString(); strings.Contains(output, "\n") {
					// During an active process, only accept a token whose line
					// has ended. At process exit the reader drains the tail.
					completeLines := output[:strings.LastIndexByte(output, '\n')]
					if setupTokenFindRe.MatchString(completeLines) {
						return finalize(nil)
					}
				}
			case <-deadline.C:
				return errors.New("等待 claude setup-token 完成授权超时，请核对授权码后重试")
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	select {
	case err := <-sess.done:
		return finalize(err)
	case <-time.After(20 * time.Second):
		return errors.New("等待 claude 完成授权超时，请核对授权码后重试")
	case <-ctx.Done():
		return ctx.Err()
	}
}
