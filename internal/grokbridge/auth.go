package grokbridge

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	DefaultGrokBase      = "https://cli-chat-proxy.grok.com/v1"
	DefaultClientVersion = "1.0.92"
	refreshMargin        = 5 * time.Minute
	maxBinarySize        = 512 << 20
)

var (
	grokCLIBases  = []string{"https://x.ai/cli", "https://storage.googleapis.com/grok-build-public-artifacts/cli"}
	grokVersionRe = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9._]+)?$`)
	unifiedBuild  = regexp.MustCompile(`(?i)^agent-host(?:-|$)`)
	ansiStripRe   = regexp.MustCompile(`\x1b\[[0-9;?]*[A-Za-z]`)
	linkRe        = regexp.MustCompile(`https://\S+`)
	failedLineRe  = regexp.MustCompile(`(?i)\berror\b`)
)

// Credential mirrors Grok Build CLI's <GROK_HOME>/auth.json entry.
type Credential struct {
	Key       string    `json:"key"`
	Email     string    `json:"email"`
	ExpiresAt time.Time `json:"expires_at"`
	Issuer    string    `json:"oidc_issuer"`
}

// Config configures a Grok worker or installer.
type Config struct {
	VolumeDir     string // per-account GROK_HOME
	GrokBin       string // path to native grok 1.x binary
	BaseURL       string
	ClientVersion string
	ProxyURL      string
	HTTPClient    *http.Client
}

func (c *Config) normalize() {
	if strings.TrimSpace(c.BaseURL) == "" {
		c.BaseURL = DefaultGrokBase
	}
	c.BaseURL = strings.TrimRight(c.BaseURL, "/")
	if strings.TrimSpace(c.ClientVersion) == "" {
		c.ClientVersion = DefaultClientVersion
	}
	if c.HTTPClient == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.IdleConnTimeout = 30 * time.Second
		// Streaming responses must not use a hard http.Client.Timeout (which cuts off
		// long generations mid-stream at 60s); lifecycle is governed by request context.
		c.HTTPClient = &http.Client{Transport: tr}
	}
}

// ParseCredentialJSON validates and parses raw Grok auth.json bytes in memory without touching disk.
func ParseCredentialJSON(b []byte) (*Credential, error) {
	var all map[string]Credential
	if err := json.Unmarshal(b, &all); err != nil {
		return nil, fmt.Errorf("parse grok auth.json: %w", err)
	}
	keys := make([]string, 0, len(all))
	for k := range all {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if c := all[k]; strings.TrimSpace(c.Key) != "" {
			cp := c
			return &cp, nil
		}
	}
	return nil, errors.New("grok auth.json contains no active key")
}

// ReadCredential reads the active credential from <grokHome>/auth.json without mutating it.
func ReadCredential(grokHome string) (*Credential, error) {
	b, err := os.ReadFile(filepath.Join(grokHome, "auth.json"))
	if err != nil {
		return nil, err
	}
	return ParseCredentialJSON(b)
}

// IsUnifiedBuild reports whether binPath points to Grok's unified `agent-host` binary,
// which does not read or refresh auth.json (plugins#1771).
func IsUnifiedBuild(binPath string) bool {
	real := binPath
	if resolved, err := filepath.EvalSymlinks(binPath); err == nil {
		real = resolved
	}
	name := strings.TrimSuffix(strings.ToLower(filepath.Base(real)), ".exe")
	return unifiedBuild.MatchString(name)
}

// AuthManager serializes credential reads and CLI-driven token renewals per Hive Pod.
type AuthManager struct {
	cfg Config
	mu  sync.Mutex
}

func NewAuthManager(cfg Config) *AuthManager {
	cfg.normalize()
	return &AuthManager{cfg: cfg}
}

// Credential returns the current Grok access key, renewing via `grok models` when within 5m of expiry.
func (m *AuthManager) Credential(ctx context.Context, forceRenew bool) (*Credential, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cred, err := ReadCredential(m.cfg.VolumeDir)
	needsRenew := forceRenew || err != nil || (!cred.ExpiresAt.IsZero() && time.Now().Add(refreshMargin).After(cred.ExpiresAt))
	if !needsRenew {
		return cred, nil
	}
	if strings.TrimSpace(m.cfg.GrokBin) == "" {
		if cred != nil && !forceRenew {
			return cred, nil
		}
		return nil, errors.New("grok native binary not staged; cannot renew credentials")
	}
	if IsUnifiedBuild(m.cfg.GrokBin) {
		return nil, errors.New("staged grok binary is unified agent-host build which cannot renew auth.json; stage native grok 1.x")
	}

	rctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(rctx, m.cfg.GrokBin, "models")
	env := append(os.Environ(), "GROK_HOME="+m.cfg.VolumeDir)
	if p := strings.TrimSpace(m.cfg.ProxyURL); p != "" {
		env = append(env, "HTTP_PROXY="+p, "HTTPS_PROXY="+p, "ALL_PROXY="+p, "http_proxy="+p, "https_proxy="+p, "all_proxy="+p)
	}
	cmd.Env = env
	if out, rerr := cmd.CombinedOutput(); rerr != nil {
		if cred != nil && !forceRenew && (cred.ExpiresAt.IsZero() || cred.ExpiresAt.After(time.Now())) {
			return cred, nil
		}
		return nil, fmt.Errorf("grok models renew failed: %w (%s)", rerr, strings.TrimSpace(string(out)))
	}
	return ReadCredential(m.cfg.VolumeDir)
}

// StartCLILogin launches `grok login` inside an isolated GROK_HOME (routed through proxyURL when non-empty)
// and extracts the OAuth/device URL.
func StartCLILogin(ctx context.Context, grokBin, grokHome, proxyURL string) (authURL string, waitFn func() (*Credential, error), err error) {
	if strings.TrimSpace(grokBin) == "" {
		return "", nil, errors.New("grok binary not configured")
	}
	if err := os.MkdirAll(grokHome, 0o700); err != nil {
		return "", nil, err
	}
	cmd := exec.CommandContext(ctx, grokBin, "login")
	env := append(os.Environ(), "GROK_HOME="+grokHome, "NO_COLOR=1")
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
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return "", nil, err
	}
	if err := cmd.Start(); err != nil {
		return "", nil, fmt.Errorf("start grok login: %w", err)
	}

	urlCh := make(chan string, 1)
	scanPipe := func(r io.Reader) {
		sc := bufio.NewScanner(r)
		for sc.Scan() {
			line := ansiStripRe.ReplaceAllString(sc.Text(), "")
			if failedLineRe.MatchString(line) {
				continue
			}
			if m := linkRe.FindString(line); m != "" {
				select {
				case urlCh <- m:
				default:
				}
			}
		}
	}
	go scanPipe(stdout)
	go scanPipe(stderr)

	doneCh := make(chan error, 1)
	go func() { doneCh <- cmd.Wait() }()

	select {
	case u := <-urlCh:
		return u, func() (*Credential, error) {
			if werr := <-doneCh; werr != nil {
				return nil, fmt.Errorf("grok login exited with error: %w", werr)
			}
			return ReadCredential(grokHome)
		}, nil
	case werr := <-doneCh:
		return "", nil, fmt.Errorf("grok login exited before printing URL: %w", werr)
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Kill()
		return "", nil, errors.New("timed out waiting for grok login URL")
	case <-ctx.Done():
		_ = cmd.Process.Kill()
		return "", nil, ctx.Err()
	}
}

// LatestNativeVersion resolves the latest stable Grok Build native CLI version.
func LatestNativeVersion(ctx context.Context, client *http.Client) (string, error) {
	_, ver, err := resolveGrokStableBase(ctx, client)
	return ver, err
}

func resolveGrokStableBase(ctx context.Context, client *http.Client) (base, version string, err error) {
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	for _, b := range grokCLIBases {
		req, rerr := http.NewRequestWithContext(ctx, http.MethodGet, b+"/stable", nil)
		if rerr != nil {
			continue
		}
		resp, rerr := client.Do(req)
		if rerr != nil {
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			continue
		}
		v := strings.TrimSpace(strings.SplitN(strings.ReplaceAll(string(body), "\r", ""), "\n", 2)[0])
		if grokVersionRe.MatchString(v) {
			return b, v, nil
		}
	}
	return "", "", errors.New("failed to resolve Grok Build stable version")
}

// InstallNativeCLI downloads a static Grok Build native CLI binary for targetGOOS/targetGOARCH
// into <destRoot>/grok/<version>/grok (no shell/curl required).
func InstallNativeCLI(ctx context.Context, client *http.Client, destRoot, targetGOOS, targetGOARCH string) (version, binPath string, err error) {
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Minute}
	}
	if targetGOOS == "" {
		targetGOOS = runtime.GOOS
	}
	if targetGOARCH == "" {
		targetGOARCH = runtime.GOARCH
	}
	sys := targetGOOS
	if sys == "darwin" {
		sys = "macos"
	}
	arch := targetGOARCH
	switch arch {
	case "amd64":
		arch = "x86_64"
	case "arm64":
		arch = "aarch64"
	}
	platform := sys + "-" + arch

	base, version, err := resolveGrokStableBase(ctx, client)
	if err != nil {
		return "", "", err
	}

	destDir := filepath.Join(destRoot, "grok", version)
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return "", "", err
	}
	binPath = filepath.Join(destDir, "grok")
	tmpPath := binPath + ".tmp"
	defer os.Remove(tmpPath)

	artifact := fmt.Sprintf("%s/grok-%s-%s", base, version, platform)
	if derr := downloadBinary(ctx, client, artifact+".gz", tmpPath, true); derr != nil {
		if derr2 := downloadBinary(ctx, client, artifact, tmpPath, false); derr2 != nil {
			return "", "", fmt.Errorf("download grok %s: %w", version, derr2)
		}
	}
	if err := os.Chmod(tmpPath, 0o755); err != nil {
		return "", "", err
	}
	if err := os.Rename(tmpPath, binPath); err != nil {
		return "", "", err
	}
	return version, binPath, nil
}

func downloadBinary(ctx context.Context, client *http.Client, url, dest string, gunzip bool) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var src io.Reader = resp.Body
	if gunzip {
		gz, err := gzip.NewReader(resp.Body)
		if err != nil {
			return err
		}
		defer gz.Close()
		src = gz
	}
	f, err := os.OpenFile(dest, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return err
	}
	n, cerr := io.Copy(f, io.LimitReader(src, maxBinarySize+1))
	closeErr := f.Close()
	if cerr != nil || closeErr != nil {
		return errors.Join(cerr, closeErr)
	}
	if n > maxBinarySize {
		return errors.New("grok binary exceeds maximum allowed size")
	}
	return nil
}
