package grokbridge

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/base64"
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
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	DefaultGrokBase      = "https://cli-chat-proxy.grok.com/v1"
	DefaultClientVersion = "1.0.106"
	refreshMargin        = 5 * time.Minute
	maxBinarySize        = 512 << 20
	renewCallerWait      = 15 * time.Second
	renewSubprocessMax   = 60 * time.Second
	renewBackoffBase     = 60 * time.Second
	renewBackoffCap      = time.Hour
)

var errUnchanged = errors.New("grok models left the rejected token unchanged")
var errTransient401 = errors.New("Grok temporarily refused a current sign-in")
var errRenewTimeout = errors.New("timed out waiting for Grok credential renewal")

// ErrAuthExpired means Grok explicitly ended the sign-in.
var ErrAuthExpired = errors.New("grok authentication expired")

var (
	grokCLIBases   = []string{"https://x.ai/cli", "https://storage.googleapis.com/grok-build-public-artifacts/cli"}
	grokVersionRe  = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9._]+)?$`)
	grokSemverFind = regexp.MustCompile(`\b([0-9]+\.[0-9]+\.[0-9]+)\b`)
	unifiedBuild   = regexp.MustCompile(`(?i)^agent-host(?:-|$)`)
	ansiStripRe    = regexp.MustCompile(`\x1b\[[0-9;?]*[A-Za-z]`)
	linkRe         = regexp.MustCompile(`https://\S+`)
	failedLineRe   = regexp.MustCompile(`(?i)\berror\b`)
	manualLoginRe  = regexp.MustCompile(`(?i)(?:Failed\(ManualLogin\)|Failed\(ProviderLogin\)|RefreshTokenRejected|auth\.refresh\.permanent_failure|invalid_grant|refresh token (?:is )?(?:invalid|expired|revoked))`)
	selfHealingRe  = regexp.MustCompile(`(?i)Failed\(SelfHealing\)`)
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
	AccountID      string
	InstallationID string
	VolumeDir      string // per-account GROK_HOME
	GrokBin        string // path to native grok 1.x binary
	BaseURL        string
	ClientVersion  string
	ProxyURL       string
	HTTPClient     *http.Client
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
// Skips Grok Build 2 `cursor::` scopes (plugins#1910) which sort lexicographically before https://auth.x.ai::.
func ParseCredentialJSON(b []byte) (*Credential, error) {
	var all map[string]Credential
	if err := json.Unmarshal(b, &all); err != nil {
		return nil, fmt.Errorf("parse grok auth.json: %w", err)
	}
	keys := make([]string, 0, len(all))
	for k := range all {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(k)), "cursor::") {
			continue
		}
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

// ReadCredential reads the active credential from <grokHome>/auth.json with brief torn-read
// retries (6 x 100ms, matching Magpie) in case `grok` is mid-write.
func ReadCredential(grokHome string) (*Credential, error) {
	path := filepath.Join(grokHome, "auth.json")
	var lastErr error
	for attempt := 0; attempt < 6; attempt++ {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		cred, perr := ParseCredentialJSON(b)
		if perr == nil {
			return cred, nil
		}
		lastErr = perr
		if attempt < 5 {
			time.Sleep(100 * time.Millisecond)
		}
	}
	return nil, lastErr
}

// cleanGrokEnv strips GROK_AUTH_* / GROK_AGENT_ID / GROK_HOME / HOME / XDG_* variables that
// would redirect `grok 1.0.62+` away from our isolated per-account GROK_HOME (matching Magpie).
func cleanGrokEnv(base []string, grokHome, proxyURL string, extra ...string) []string {
	grokHome = absGrokPath(grokHome)
	drop := map[string]bool{
		"HOME":             true,
		"XDG_CONFIG_HOME":  true,
		"XDG_DATA_HOME":    true,
		"XDG_CACHE_HOME":   true,
		"XDG_STATE_HOME":   true,
		"XDG_RUNTIME_DIR":  true,
		"GROK_HOME":        true,
		"GROK_AGENT_ID":    true,
		"GROK_SESSION_ID":  true,
		"GROK_CONFIG":      true,
		"GROK_CONFIG_PATH": true,
		"XAI_API_KEY":      true,
	}
	out := make([]string, 0, len(base)+len(extra)+14)
	for _, kv := range base {
		if eq := strings.IndexByte(kv, '='); eq > 0 {
			upper := strings.ToUpper(kv[:eq])
			if drop[upper] || strings.HasPrefix(upper, "GROK_AUTH_") {
				continue
			}
		}
		out = append(out, kv)
	}
	if grokHome != "" {
		out = append(out,
			"GROK_HOME="+grokHome,
			"HOME="+grokHome,
			"XDG_CONFIG_HOME="+filepath.Join(grokHome, ".config"),
			"XDG_DATA_HOME="+filepath.Join(grokHome, ".local", "share"),
			"XDG_CACHE_HOME="+filepath.Join(grokHome, ".cache"),
			"XDG_STATE_HOME="+filepath.Join(grokHome, ".local", "state"),
		)
	}
	if p := strings.TrimSpace(proxyURL); p != "" {
		out = append(out,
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
	out = append(out, extra...)
	return out
}

// grokEarlyInvalidationSecs computes GROK_AUTH_EARLY_INVALIDATION_SECS when forcing a refresh
// of an access token whose `expires_at` is still in the future (matching Magpie `early(c)`).
// Returns 0 when the token was just minted (secs >= life - 30) so we do not force-refresh a dead fresh token.
func grokEarlyInvalidationSecs(cred *Credential, now time.Time) int {
	if cred == nil || cred.ExpiresAt.IsZero() {
		return 0
	}
	left := int(cred.ExpiresAt.Sub(now).Seconds())
	if left <= 240 {
		return 0
	}
	early := left + 60
	if iat, exp, ok := parseJWTIatExp(cred.Key); ok && exp > iat {
		maxEarly := int(exp-iat) - 30
		if maxEarly <= 0 || early >= maxEarly {
			return 0
		}
	}
	if early < 300 {
		early = 300
	}
	return early
}

func parseJWTIatExp(tok string) (iat, exp int64, ok bool) {
	parts := strings.Split(tok, ".")
	if len(parts) < 2 {
		return 0, 0, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return 0, 0, false
	}
	var claims struct {
		Iat int64 `json:"iat"`
		Exp int64 `json:"exp"`
	}
	if json.Unmarshal(raw, &claims) != nil || claims.Iat <= 0 || claims.Exp <= 0 {
		return 0, 0, false
	}
	return claims.Iat, claims.Exp, true
}

// inspectGrokUnifiedLog tails the new portion of <grokHome>/logs/unified.jsonl written during
// `grok models` to distinguish terminal ManualLogin / invalid_grant from transient SelfHealing.
func inspectGrokUnifiedLog(grokHome string, offsetBefore int64) (manualLogin bool, selfHealing bool) {
	logPath := filepath.Join(grokHome, "logs", "unified.jsonl")
	f, err := os.Open(logPath)
	if err != nil {
		return false, false
	}
	defer f.Close()
	if offsetBefore > 0 {
		_, _ = f.Seek(offsetBefore, io.SeekStart)
	}
	data, err := io.ReadAll(io.LimitReader(f, 256<<10))
	if err != nil || len(data) == 0 {
		return false, false
	}
	if manualLoginRe.Match(data) {
		manualLogin = true
	}
	if selfHealingRe.Match(data) {
		selfHealing = true
	}
	return manualLogin, selfHealing
}

func unifiedLogSize(grokHome string) int64 {
	if fi, err := os.Stat(filepath.Join(grokHome, "logs", "unified.jsonl")); err == nil {
		return fi.Size()
	}
	return 0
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

// AuthManager serializes credential reads, CLI-driven token renewals, backoff, and version detection per Hive Pod.
type AuthManager struct {
	cfg Config
	mu  sync.Mutex

	lastGood       *Credential
	renewFailures  int
	renewBackoffTo time.Time
	terminalAuth   bool
	lastRenewErr   error
	renewInFlight  chan struct{}

	verMu      sync.Mutex
	verChecked time.Time
	cachedVer  string
}

func NewAuthManager(cfg Config) *AuthManager {
	cfg.normalize()
	return &AuthManager{cfg: cfg}
}

// ClientVersion returns the higher of the configured DefaultClientVersion and the staged
// `grok --version` output (cached 10m, matching Magpie).
func (m *AuthManager) ClientVersion(ctx context.Context) string {
	m.verMu.Lock()
	if m.cachedVer != "" && time.Since(m.verChecked) < 10*time.Minute {
		v := m.cachedVer
		m.verMu.Unlock()
		return v
	}
	m.verMu.Unlock()

	best := m.cfg.ClientVersion
	if strings.TrimSpace(m.cfg.GrokBin) != "" {
		vctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		out, err := exec.CommandContext(vctx, m.cfg.GrokBin, "--version").CombinedOutput()
		cancel()
		if err == nil {
			if match := grokSemverFind.FindStringSubmatch(string(out)); len(match) == 2 {
				if compareGrokSemver(match[1], best) > 0 {
					best = match[1]
				}
			}
		}
	}

	m.verMu.Lock()
	m.cachedVer = best
	m.verChecked = time.Now()
	m.verMu.Unlock()
	return best
}

func compareGrokSemver(a, b string) int {
	pa := strings.Split(a, ".")
	pb := strings.Split(b, ".")
	for i := 0; i < 3; i++ {
		var va, vb int
		if i < len(pa) {
			va, _ = strconv.Atoi(pa[i])
		}
		if i < len(pb) {
			vb, _ = strconv.Atoi(pb[i])
		}
		if va != vb {
			if va > vb {
				return 1
			}
			return -1
		}
	}
	return 0
}

// Credential returns the current Grok access key, renewing via `grok models` when within 5m of expiry
// or when forceRenew is true.
func (m *AuthManager) Credential(ctx context.Context, forceRenew bool) (*Credential, error) {
	rejected := ""
	if forceRenew {
		m.mu.Lock()
		if m.lastGood != nil {
			rejected = m.lastGood.Key
		}
		m.mu.Unlock()
	}
	return m.CredentialWithRejected(ctx, forceRenew, rejected)
}

// CredentialWithRejected returns the current Grok access key, renewing via `grok models` when needed.
// When forceRenew is true and rejectedKey is non-empty, a concurrent renewal that already replaced
// rejectedKey is reused immediately without spawning a redundant `grok models`.
func (m *AuthManager) CredentialWithRejected(ctx context.Context, forceRenew bool, rejectedKey string) (*Credential, error) {
	return m.credential(ctx, forceRenew, rejectedKey, true)
}

// On a non-judgmental 401 let the CLI decide whether to rotate. Never
// force early invalidation for a still-current credential in this case.
func (m *AuthManager) afterRefusal(ctx context.Context, old *Credential, said []byte) (*Credential, error) {
	if old == nil {
		return m.Credential(ctx, false)
	}
	judged := turnedAwayRe.Match(said)
	c, err := m.credential(ctx, true, old.Key, judged)
	if !judged && (old.ExpiresAt.IsZero() || time.Now().Before(old.ExpiresAt)) && (errors.Is(err, errUnchanged) || errors.Is(err, errRenewTimeout)) {
		return nil, fmt.Errorf("%w: %.200s", errTransient401, said)
	}
	return c, err
}

func (m *AuthManager) credential(ctx context.Context, forceRenew bool, rejectedKey string, judged bool) (*Credential, error) {
	m.mu.Lock()

	// If another goroutine already has a detached `grok models` in flight, wait for it (up to 15s)
	// before inspecting auth.json so we never spawn two concurrent CLI renewals on the same GROK_HOME.
	for m.renewInFlight != nil {
		ch := m.renewInFlight
		fallback := m.lastGood
		m.mu.Unlock()
		waitTimer := time.NewTimer(renewCallerWait)
		select {
		case <-ch:
			waitTimer.Stop()
		case <-waitTimer.C:
			if !forceRenew && fallback != nil && (fallback.ExpiresAt.IsZero() || fallback.ExpiresAt.After(time.Now())) {
				return fallback, nil
			}
			return nil, errRenewTimeout
		case <-ctx.Done():
			waitTimer.Stop()
			return nil, ctx.Err()
		}
		m.mu.Lock()
	}
	defer m.mu.Unlock()

	cred, err := ReadCredential(m.cfg.VolumeDir)
	if err == nil && cred != nil {
		if m.lastGood == nil || cred.Key != m.lastGood.Key {
			m.terminalAuth = false
			m.renewFailures = 0
			m.renewBackoffTo = time.Time{}
		}
		m.lastGood = cred
	} else if m.lastGood != nil && !forceRenew {
		cred = m.lastGood
		err = nil
	}

	// Concurrent 401 dedup: if another caller already rotated past rejectedKey, reuse the fresh token.
	if forceRenew && rejectedKey != "" && cred != nil && cred.Key != "" && cred.Key != rejectedKey {
		return cred, nil
	}

	needsRenew := forceRenew || err != nil || (!cred.ExpiresAt.IsZero() && time.Now().Add(refreshMargin).After(cred.ExpiresAt))
	if !needsRenew {
		return cred, nil
	}
	if m.terminalAuth {
		return nil, ErrAuthExpired
	}
	if time.Now().Before(m.renewBackoffTo) {
		if !forceRenew && cred != nil && (cred.ExpiresAt.IsZero() || cred.ExpiresAt.After(time.Now())) {
			return cred, nil
		}
		if m.lastRenewErr != nil {
			return nil, m.lastRenewErr
		}
		return nil, fmt.Errorf("grok renew backing off until %s", m.renewBackoffTo.UTC().Format(time.RFC3339))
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

	var extraEnv []string
	if forceRenew && judged {
		if early := grokEarlyInvalidationSecs(cred, time.Now()); early > 0 {
			extraEnv = append(extraEnv, "GROK_AUTH_EARLY_INVALIDATION_SECS="+strconv.Itoa(early))
		}
	}

	logOffset := unifiedLogSize(m.cfg.VolumeDir)
	inFlight := make(chan struct{})
	m.renewInFlight = inFlight

	// Never hard-kill `grok models` on short caller cancel while it may be mid-refresh-token rotation:
	// run on a detached 60s safety timeout and commit all terminalAuth/backoff/lastGood state under m.mu
	// BEFORE clearing renewInFlight and waking waiters.
	// Ensure the account's persistent agent_id exists on disk before spawning `grok models`
	// so the CLI does not synthesize a host-derived UUIDv5 that diverges from HTTP requests.
	EnsureAgentID(m.cfg.VolumeDir, m.cfg.AccountID, m.cfg.InstallationID)

	bgCtx, bgCancel := context.WithTimeout(context.Background(), renewSubprocessMax)
	cmd := exec.CommandContext(bgCtx, m.cfg.GrokBin, "models")
	cmd.Env = cleanGrokEnv(os.Environ(), m.cfg.VolumeDir, m.cfg.ProxyURL, extraEnv...)

	type renewOutcome struct {
		cred *Credential
		err  error
	}
	resCh := make(chan renewOutcome, 1)
	go func() {
		defer bgCancel()
		out, rerr := cmd.CombinedOutput()
		manualLogin, selfHealing := inspectGrokUnifiedLog(m.cfg.VolumeDir, logOffset)

		var outcome renewOutcome
		m.mu.Lock()
		switch {
		case manualLogin:
			m.terminalAuth = true
			outcome.err = ErrAuthExpired
		case rerr != nil || selfHealing:
			m.recordRenewFailureLocked()
			if cred != nil && !forceRenew && (cred.ExpiresAt.IsZero() || cred.ExpiresAt.After(time.Now())) {
				outcome.cred = cred
			} else if rerr != nil {
				outcome.err = fmt.Errorf("grok models renew failed: %w (%s)", rerr, strings.TrimSpace(string(out)))
			} else {
				outcome.err = errors.New("grok models reported transient self-healing refresh failure")
			}
		default:
			fresh, readErr := ReadCredential(m.cfg.VolumeDir)
			if readErr != nil {
				m.recordRenewFailureLocked()
				outcome.err = readErr
			} else if forceRenew && ((rejectedKey != "" && fresh.Key == rejectedKey) || (cred != nil && fresh.Key == cred.Key)) {
				m.recordRenewFailureLocked()
				outcome.err = errUnchanged
			} else {
				m.lastGood = fresh
				m.renewFailures = 0
				m.renewBackoffTo = time.Time{}
				m.terminalAuth = false
				outcome.cred = fresh
			}
		}
		m.lastRenewErr = outcome.err
		if m.renewInFlight == inFlight {
			m.renewInFlight = nil
		}
		close(inFlight)
		m.mu.Unlock()
		resCh <- outcome
	}()

	// Release lock while waiting so other callers can observe renewInFlight and wait cleanly.
	m.mu.Unlock()
	waitTimer := time.NewTimer(renewCallerWait)
	var outcome renewOutcome
	var waitErr error
	select {
	case outcome = <-resCh:
		waitTimer.Stop()
	case <-waitTimer.C:
		waitErr = errRenewTimeout
	case <-ctx.Done():
		waitTimer.Stop()
		waitErr = ctx.Err()
	}
	m.mu.Lock()
	if waitErr != nil {
		if !forceRenew && !errors.Is(waitErr, context.Canceled) && cred != nil && (cred.ExpiresAt.IsZero() || cred.ExpiresAt.After(time.Now())) {
			return cred, nil
		}
		return nil, waitErr
	}
	return outcome.cred, outcome.err
}

func (m *AuthManager) recordRenewFailureLocked() {
	m.renewFailures++
	shift := m.renewFailures - 1
	if shift > 6 {
		shift = 6
	}
	dur := renewBackoffBase << shift
	if dur > renewBackoffCap {
		dur = renewBackoffCap
	}
	m.renewBackoffTo = time.Now().Add(dur)
}

// StartCLILogin launches `grok login --device-auth` inside an isolated GROK_HOME (routed through proxyURL
// when non-empty) and extracts the OAuth/device URL.
func StartCLILogin(ctx context.Context, grokBin, grokHome, proxyURL string) (authURL string, waitFn func() (*Credential, error), err error) {
	return StartCLILoginWithIdentity(ctx, grokBin, grokHome, proxyURL, "", "")
}

// StartCLILoginWithIdentity is StartCLILogin with per-account agent_id seeding
// so the login flow shares the exact same persistent agent_id as runtime traffic.
func StartCLILoginWithIdentity(ctx context.Context, grokBin, grokHome, proxyURL, accountID, installationID string) (authURL string, waitFn func() (*Credential, error), err error) {
	if strings.TrimSpace(grokBin) == "" {
		return "", nil, errors.New("grok binary not configured")
	}
	if IsUnifiedBuild(grokBin) {
		return "", nil, errors.New("staged grok binary is unified agent-host build which cannot write xAI auth.json; stage native grok 1.x")
	}
	grokHome = absGrokPath(grokHome)
	_, statErr := os.Stat(grokHome)
	createdHome := errors.Is(statErr, os.ErrNotExist)
	if err := os.MkdirAll(grokHome, 0o700); err != nil {
		return "", nil, err
	}
	EnsureAgentID(grokHome, accountID, installationID)
	cleanupCreatedHome := func() {
		if !createdHome {
			return
		}
		if _, err := os.Stat(filepath.Join(grokHome, "auth.json")); errors.Is(err, os.ErrNotExist) {
			_ = os.RemoveAll(grokHome)
		}
	}
	cmd := exec.CommandContext(ctx, grokBin, "login", "--device-auth")
	extra := []string{"NO_COLOR=1"}
	if runtime.GOOS != "darwin" && runtime.GOOS != "windows" {
		extra = append(extra, "BROWSER=true")
	}
	cmd.Env = cleanGrokEnv(os.Environ(), grokHome, proxyURL, extra...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cleanupCreatedHome()
		return "", nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		cleanupCreatedHome()
		return "", nil, err
	}
	if err := cmd.Start(); err != nil {
		cleanupCreatedHome()
		return "", nil, fmt.Errorf("start grok login: %w", err)
	}

	urlCh := make(chan string, 1)
	var tailMu sync.Mutex
	var lastLine string
	var pipesWG sync.WaitGroup
	scanPipe := func(r io.Reader) {
		defer pipesWG.Done()
		sc := bufio.NewScanner(r)
		for sc.Scan() {
			line := strings.TrimSpace(ansiStripRe.ReplaceAllString(sc.Text(), ""))
			if line != "" {
				tailMu.Lock()
				lastLine = line
				tailMu.Unlock()
			}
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
	pipesWG.Add(2)
	go scanPipe(stdout)
	go scanPipe(stderr)

	// Descendants may inherit the CLI pipes. Close our readers on
	// cancellation even when the direct child already exited.
	closePipes := func() { _ = stdout.Close(); _ = stderr.Close() }
	stopClose := context.AfterFunc(ctx, closePipes)
	doneCh := make(chan error, 1)
	go func() {
		defer stopClose()
		pipesWG.Wait()
		doneCh <- cmd.Wait()
	}()

	getTail := func() string {
		tailMu.Lock()
		defer tailMu.Unlock()
		return lastLine
	}

	timer := time.NewTimer(30 * time.Second)
	defer timer.Stop()

	select {
	case u := <-urlCh:
		return u, func() (*Credential, error) {
			if werr := <-doneCh; werr != nil {
				cleanupCreatedHome()
				if tail := getTail(); tail != "" {
					return nil, fmt.Errorf("grok login exited with error (%s): %w", tail, werr)
				}
				return nil, fmt.Errorf("grok login exited with error: %w", werr)
			}
			return ReadCredential(grokHome)
		}, nil
	case werr := <-doneCh:
		cleanupCreatedHome()
		if tail := getTail(); tail != "" {
			return "", nil, fmt.Errorf("grok login exited before printing URL (%s): %w", tail, werr)
		}
		return "", nil, fmt.Errorf("grok login exited before printing URL: %w", werr)
	case <-timer.C:
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		closePipes()
		<-doneCh
		cleanupCreatedHome()
		if tail := getTail(); tail != "" {
			return "", nil, fmt.Errorf("timed out waiting for grok login URL (%s)", tail)
		}
		return "", nil, errors.New("timed out waiting for grok login URL")
	case <-ctx.Done():
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		closePipes()
		<-doneCh
		cleanupCreatedHome()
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
