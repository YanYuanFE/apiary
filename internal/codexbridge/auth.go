package codexbridge

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	DefaultIssuer       = "https://auth.openai.com"
	DefaultCodexBase    = "https://chatgpt.com/backend-api/codex"
	DefaultCodexClient  = "app_EMoamEEZ73f0CkXaXp7hrann"
	DefaultCodexVersion = "0.180.0"
	codexNpmLatestURL   = "https://registry.npmjs.org/@openai/codex/latest"
	refreshMargin       = 3 * time.Minute
)

var (
	latestCodexVerMu sync.RWMutex
	latestCodexVer   = DefaultCodexVersion
)

// LatestCodexVersion returns the highest known @openai/codex release version
// (initialized to DefaultCodexVersion and periodically bumped via RefreshLatestCodexVersion).
func LatestCodexVersion() string {
	latestCodexVerMu.RLock()
	v := latestCodexVer
	latestCodexVerMu.RUnlock()
	if strings.TrimSpace(v) == "" {
		return DefaultCodexVersion
	}
	return v
}

// FetchLatestNpmCodexVersion queries npm for the latest @openai/codex release without mutating local state.
func FetchLatestNpmCodexVersion(ctx context.Context) (string, error) {
	return fetchLatestNpmCodexVersionFrom(ctx, codexNpmLatestURL, nil)
}

// SetLatestCodexVersion updates LatestCodexVersion to ver if it is a valid strict semver X.Y.Z.
func SetLatestCodexVersion(ver string) (string, error) {
	cand := strings.TrimSpace(strings.TrimPrefix(ver, "v"))
	if !isStrictSemver(cand) {
		return LatestCodexVersion(), fmt.Errorf("invalid codex version %q (expected X.Y.Z)", ver)
	}
	latestCodexVerMu.Lock()
	latestCodexVer = cand
	latestCodexVerMu.Unlock()
	return cand, nil
}

// RefreshLatestCodexVersion queries npm for the latest @openai/codex version and monotonically
// updates LatestCodexVersion if a valid higher semver X.Y.Z is published.
func RefreshLatestCodexVersion(ctx context.Context) (string, error) {
	return refreshLatestCodexVersionFrom(ctx, codexNpmLatestURL, nil)
}

func fetchLatestNpmCodexVersionFrom(ctx context.Context, registryURL string, client *http.Client) (string, error) {
	if client == nil {
		client = &http.Client{Timeout: 8 * time.Second}
	}
	reqCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, registryURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("npm registry HTTP %d", resp.StatusCode)
	}
	var payload struct {
		Version string `json:"version"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 256<<10)).Decode(&payload); err != nil {
		return "", err
	}
	cand := strings.TrimSpace(payload.Version)
	if !isStrictSemver(cand) {
		return "", fmt.Errorf("invalid codex version %q", cand)
	}
	return cand, nil
}

func refreshLatestCodexVersionFrom(ctx context.Context, registryURL string, client *http.Client) (string, error) {
	cand, err := fetchLatestNpmCodexVersionFrom(ctx, registryURL, client)
	if err != nil {
		return LatestCodexVersion(), err
	}
	latestCodexVerMu.Lock()
	if compareSemver(cand, latestCodexVer) > 0 {
		latestCodexVer = cand
	}
	cur := latestCodexVer
	latestCodexVerMu.Unlock()
	return cur, nil
}

func isStrictSemver(v string) bool {
	parts := strings.Split(v, ".")
	if len(parts) != 3 {
		return false
	}
	for _, p := range parts {
		if p == "" || len(p) > 6 {
			return false
		}
		for i := 0; i < len(p); i++ {
			if p[i] < '0' || p[i] > '9' {
				return false
			}
		}
	}
	return true
}

func compareSemver(a, b string) int {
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

// ErrAuthExpired is wrapped when Codex OAuth credentials are permanently invalid
// (missing refresh_token, 400/401 invalid_grant / refresh_token_reused / session ended).
var ErrAuthExpired = errors.New("codex authentication expired")

// Credentials stores a ChatGPT/Codex OAuth session on disk inside a Hive Pod's volume (<volume>/auth.json).
// Compatible with Codex CLI's nested `tokens` layout, legacy flat Apiary fields, and SIWC credentials.
type Credentials struct {
	AuthMode          string    `json:"auth_mode,omitempty"` // "" (legacy codex) or "siwc"
	ClientID          string    `json:"client_id,omitempty"`
	HostID            string    `json:"host_id,omitempty"`
	Subject           string    `json:"subject,omitempty"`
	Scopes            []string  `json:"scopes,omitempty"`
	AccessToken       string    `json:"access_token"`
	RefreshToken      string    `json:"refresh_token"`
	IDToken           string    `json:"id_token,omitempty"`
	AccountID         string    `json:"account_id,omitempty"`
	Email             string    `json:"email,omitempty"`
	Plan              string    `json:"plan,omitempty"`
	ExpiresAt         time.Time `json:"expires_at,omitempty"`
	EarliestRefreshAt time.Time `json:"earliest_refresh_at,omitempty"`
	UpdatedAt         time.Time `json:"updated_at,omitempty"`
}

// IsSIWC reports whether these credentials use Sign in with ChatGPT (api.openai.com/v1).
func (c *Credentials) IsSIWC() bool {
	return c != nil && strings.EqualFold(strings.TrimSpace(c.AuthMode), AuthModeSIWC)
}

// DeviceCodeChallenge is returned to the admin UI so the operator can approve sign-in in any browser.
type DeviceCodeChallenge struct {
	DeviceAuthID    string `json:"device_auth_id"`
	UserCode        string `json:"user_code"`
	VerificationURL string `json:"verification_url"`
	IntervalSeconds int    `json:"interval_seconds"`
}

// Config configures a Codex worker or auth client.
type Config struct {
	AccountID      string
	InstallationID string
	VolumeDir      string
	IssuerURL      string
	CodexBaseURL   string
	SIWCAPIBaseURL string
	ClientID       string
	CodexVersion   string
	ClientKind     string // "" or "cli" (codex_cli_rs), or "desktop" (Codex Desktop)
	HTTPClient     *http.Client
}

func (c *Config) normalize() {
	if strings.TrimSpace(c.IssuerURL) == "" {
		c.IssuerURL = DefaultIssuer
	}
	c.IssuerURL = strings.TrimRight(c.IssuerURL, "/")
	if strings.TrimSpace(c.CodexBaseURL) == "" {
		c.CodexBaseURL = DefaultCodexBase
	}
	c.CodexBaseURL = strings.TrimRight(c.CodexBaseURL, "/")
	if strings.TrimSpace(c.SIWCAPIBaseURL) == "" {
		c.SIWCAPIBaseURL = DefaultSIWCAPIBase
	}
	c.SIWCAPIBaseURL = strings.TrimRight(c.SIWCAPIBaseURL, "/")
	if strings.TrimSpace(c.ClientID) == "" {
		c.ClientID = DefaultCodexClient
	}
	if c.HTTPClient == nil {
		// Streaming responses must not use a hard http.Client.Timeout (which cuts off
		// long generations mid-stream at 60s); lifecycle is governed by request context.
		if cli, err := NewHTTPClient(""); err == nil {
			c.HTTPClient = cli
		} else {
			tr := http.DefaultTransport.(*http.Transport).Clone()
			tr.IdleConnTimeout = 30 * time.Second
			c.HTTPClient = &http.Client{Transport: tr}
		}
	}
}

func (c *Config) effectiveCodexVersion() string {
	if v := strings.TrimSpace(c.CodexVersion); v != "" {
		return v
	}
	return LatestCodexVersion()
}

func codexUserAgent(version, clientKind string) string {
	if strings.TrimSpace(version) == "" {
		version = LatestCodexVersion()
	}
	arch := runtime.GOARCH
	if arch == "amd64" {
		arch = "x86_64"
	}
	osLabel := "Ubuntu 24.04"
	term := "xterm-256color"
	switch runtime.GOOS {
	case "darwin":
		osLabel = "Mac OS 15.0.0"
		term = "Apple_Terminal/455"
	case "windows":
		osLabel = "Windows 10.0.26100"
		term = "WindowsTerminal"
	}
	if strings.EqualFold(clientKind, "desktop") {
		return fmt.Sprintf("Codex Desktop/%s (%s; %s) unknown (Codex Desktop; 26.1026.10807)", version, osLabel, arch)
	}
	return fmt.Sprintf("codex_cli_rs/%s (%s; %s) %s", version, osLabel, arch, term)
}

// ApplyAccountHeaders attaches the Codex User-Agent without originator, matching
// Codex Core's account endpoints (/wham/usage).
func ApplyAccountHeaders(h http.Header, version, clientKind string) {
	h.Set("User-Agent", codexUserAgent(version, clientKind))
}

// ApplyClientHeaders attaches the Codex CLI / Desktop originator and User-Agent headers
// required by ChatGPT's backend (/codex/responses, /codex/models, /oauth/token).
func ApplyClientHeaders(h http.Header, version, clientKind string) {
	if strings.EqualFold(clientKind, "desktop") {
		h.Set("originator", "Codex Desktop")
	} else {
		h.Set("originator", "codex_cli_rs")
	}
	h.Set("User-Agent", codexUserAgent(version, clientKind))
}

// StartDeviceAuth requests a ChatGPT device-code login challenge (same flow as `codex login --device-auth`).
func StartDeviceAuth(ctx context.Context, cfg Config) (*DeviceCodeChallenge, error) {
	cfg.normalize()
	payload, _ := json.Marshal(map[string]string{"client_id": cfg.ClientID})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.IssuerURL+"/api/accounts/deviceauth/usercode", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	ApplyClientHeadersForAccount(req.Header, cfg.CodexVersion, cfg.ClientKind, cfg.identitySeed())
	req.Header.Set("Content-Type", "application/json")

	resp, err := cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request codex device code: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode == http.StatusNotFound {
		return nil, errors.New("ChatGPT device code auth is currently disabled upstream")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("codex device code HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed struct {
		ID       string `json:"device_auth_id"`
		Code     string `json:"user_code"`
		Code2    string `json:"usercode"`
		Interval any    `json:"interval"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("decode device code response: %w", err)
	}
	code := strings.TrimSpace(parsed.Code)
	if code == "" {
		code = strings.TrimSpace(parsed.Code2)
	}
	if parsed.ID == "" || code == "" {
		return nil, errors.New("empty device_auth_id or user_code from OpenAI")
	}
	secs := 5
	switch v := parsed.Interval.(type) {
	case string:
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			secs = n
		}
	case float64:
		if int(v) > 0 {
			secs = int(v)
		}
	}
	return &DeviceCodeChallenge{
		DeviceAuthID:    parsed.ID,
		UserCode:        code,
		VerificationURL: cfg.IssuerURL + "/codex/device",
		IntervalSeconds: secs,
	}, nil
}

// PollDeviceAuth polls OpenAI until the user completes the device code challenge, then exchanges
// the authorization code for OAuth tokens and persists them into cfg.VolumeDir/auth.json.
func PollDeviceAuth(ctx context.Context, cfg Config, ch *DeviceCodeChallenge) (*Credentials, error) {
	cfg.normalize()
	if ch == nil || ch.DeviceAuthID == "" || ch.UserCode == "" {
		return nil, errors.New("invalid device code challenge")
	}
	interval := time.Duration(max(3, ch.IntervalSeconds)) * time.Second
	deadline := time.Now().Add(15 * time.Minute)
	misses := 0

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(interval):
		}
		if time.Now().After(deadline) {
			return nil, errors.New("codex device code expired")
		}

		payload, _ := json.Marshal(map[string]string{
			"device_auth_id": ch.DeviceAuthID,
			"user_code":      ch.UserCode,
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.IssuerURL+"/api/accounts/deviceauth/token", bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		ApplyClientHeadersForAccount(req.Header, cfg.CodexVersion, cfg.ClientKind, cfg.identitySeed())
		req.Header.Set("Content-Type", "application/json")

		resp, err := cfg.HTTPClient.Do(req)
		if err != nil {
			if misses++; misses >= 5 {
				return nil, fmt.Errorf("poll codex device token: %w", err)
			}
			continue
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()

		if resp.StatusCode == http.StatusForbidden || resp.StatusCode == http.StatusNotFound {
			misses = 0
			continue
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("codex device poll HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}

		var authRes struct {
			Code     string `json:"authorization_code"`
			Verifier string `json:"code_verifier"`
		}
		if err := json.Unmarshal(body, &authRes); err != nil || authRes.Code == "" || authRes.Verifier == "" {
			return nil, errors.New("codex device poll returned incomplete authorization code")
		}

		creds, err := exchangeAuthCode(ctx, cfg, authRes.Code, authRes.Verifier, cfg.IssuerURL+"/deviceauth/callback")
		if err != nil {
			return nil, err
		}
		if cfg.VolumeDir != "" {
			if err := SaveCredentials(cfg.VolumeDir, creds); err != nil {
				return nil, err
			}
		}
		return creds, nil
	}
}

func exchangeAuthCode(ctx context.Context, cfg Config, code, verifier, redirectURI string) (*Credentials, error) {
	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {redirectURI},
		"client_id":     {cfg.ClientID},
		"code_verifier": {verifier},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.IssuerURL+"/oauth/token", strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	ApplyClientHeadersForAccount(req.Header, cfg.CodexVersion, cfg.ClientKind, cfg.identitySeed())
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("exchange codex auth code: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("codex token exchange HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return parseTokenResponse(body, nil)
}

func parseTokenResponse(body []byte, prev *Credentials) (*Credentials, error) {
	var raw struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		IDToken      string `json:"id_token"`
		ExpiresIn    int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, fmt.Errorf("decode token response: %w", err)
	}
	if strings.TrimSpace(raw.AccessToken) == "" {
		return nil, errors.New("token response missing access_token")
	}
	creds := &Credentials{
		AccessToken:  raw.AccessToken,
		RefreshToken: raw.RefreshToken,
		IDToken:      raw.IDToken,
		UpdatedAt:    time.Now().UTC(),
	}
	if prev != nil {
		if creds.RefreshToken == "" {
			creds.RefreshToken = prev.RefreshToken
		}
		if creds.IDToken == "" {
			creds.IDToken = prev.IDToken
		}
		creds.AccountID = prev.AccountID
		creds.Email = prev.Email
		creds.Plan = prev.Plan
	}
	if raw.ExpiresIn > 0 {
		creds.ExpiresAt = time.Now().UTC().Add(time.Duration(raw.ExpiresIn) * time.Second)
	}
	// Parse AccessToken first so ExpiresAt prefers access_token's exp over id_token's exp.
	enrichFromJWT(creds, creds.AccessToken)
	enrichFromJWT(creds, creds.IDToken)
	return creds, nil
}

func enrichFromJWT(creds *Credentials, tok string) {
	parts := strings.Split(tok, ".")
	if len(parts) < 2 {
		return
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return
	}
	var claims map[string]any
	if json.Unmarshal(payload, &claims) != nil {
		return
	}
	if email, _ := claims["email"].(string); email != "" && creds.Email == "" {
		creds.Email = email
	}
	if sub, _ := claims["sub"].(string); sub != "" && creds.Subject == "" {
		creds.Subject = sub
	}
	if exp, ok := claims["exp"].(float64); ok && exp > 0 && creds.ExpiresAt.IsZero() {
		creds.ExpiresAt = time.Unix(int64(exp), 0).UTC()
	}
	if authClaim, ok := claims["https://api.openai.com/auth"].(map[string]any); ok {
		if aid, _ := authClaim["chatgpt_account_id"].(string); aid != "" {
			creds.AccountID = aid
		}
		if plan, _ := authClaim["chatgpt_plan_type"].(string); plan != "" {
			creds.Plan = plan
		}
	}
	if prof, ok := claims["https://api.openai.com/profile"].(map[string]any); ok {
		if email, _ := prof["email"].(string); email != "" && creds.Email == "" {
			creds.Email = email
		}
	}
}

// AuthFilePath returns the canonical credentials file path inside volumeDir.
func AuthFilePath(volumeDir string) string {
	return filepath.Join(volumeDir, "auth.json")
}

// ParseCredentialsJSON validates and parses raw Codex auth.json bytes in memory
// without touching disk (supports both flat Apiary and nested Codex CLI layouts).
func ParseCredentialsJSON(b []byte) (*Credentials, error) {
	var flat Credentials
	if err := json.Unmarshal(b, &flat); err == nil && (flat.AccessToken != "" || flat.RefreshToken != "") {
		enrichFromJWT(&flat, flat.AccessToken)
		enrichFromJWT(&flat, flat.IDToken)
		return &flat, nil
	}
	var cliFormat struct {
		Tokens struct {
			AccessToken  string `json:"access_token"`
			RefreshToken string `json:"refresh_token"`
			IDToken      string `json:"id_token"`
			AccountID    string `json:"account_id"`
		} `json:"tokens"`
	}
	if err := json.Unmarshal(b, &cliFormat); err != nil {
		return nil, fmt.Errorf("parse codex auth.json: %w", err)
	}
	if cliFormat.Tokens.AccessToken == "" && cliFormat.Tokens.RefreshToken == "" {
		return nil, errors.New("codex auth.json contains no tokens")
	}
	creds := &Credentials{
		AccessToken:  cliFormat.Tokens.AccessToken,
		RefreshToken: cliFormat.Tokens.RefreshToken,
		IDToken:      cliFormat.Tokens.IDToken,
		AccountID:    cliFormat.Tokens.AccountID,
	}
	enrichFromJWT(creds, creds.AccessToken)
	enrichFromJWT(creds, creds.IDToken)
	return creds, nil
}

// LoadCredentials reads Codex credentials from <volumeDir>/auth.json, supporting both
// flat Apiary format and official Codex CLI's nested {"tokens": {...}} layout.
func LoadCredentials(volumeDir string) (*Credentials, error) {
	b, err := os.ReadFile(AuthFilePath(volumeDir))
	if err != nil {
		return nil, err
	}
	return ParseCredentialsJSON(b)
}

// SaveCredentials atomically writes creds to <volumeDir>/auth.json with 0600 permissions.
func SaveCredentials(volumeDir string, creds *Credentials) error {
	mu := credentialLock(volumeDir)
	mu.Lock()
	defer mu.Unlock()
	return saveCredentials(volumeDir, creds)
}

func saveCredentials(volumeDir string, creds *Credentials) error {
	b, err := json.MarshalIndent(creds, "", "  ")
	if err != nil {
		return err
	}
	return writeCredentialBytes(volumeDir, b)
}

// SaveCredentialJSON retains the original CLI layout and extension fields
// on admin imports. The caller has already validated the credentials.
func SaveCredentialJSON(volumeDir string, b []byte) error {
	mu := credentialLock(volumeDir)
	mu.Lock()
	defer mu.Unlock()
	return writeCredentialBytes(volumeDir, b)
}

func writeCredentialBytes(volumeDir string, b []byte) error {
	if err := os.MkdirAll(volumeDir, 0o700); err != nil {
		return err
	}
	dest := AuthFilePath(volumeDir)
	tmp := dest + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, dest)
}

// TokenManager serializes token reads and refreshes per Hive Pod so concurrent requests
// never race on single-use refresh tokens.
type TokenManager struct {
	cfg   Config
	mu    sync.Mutex
	creds *Credentials
}

func NewTokenManager(cfg Config) *TokenManager {
	cfg.normalize()
	return &TokenManager{cfg: cfg}
}

// Token returns a valid access token and chatgpt_account_id, refreshing proactively when near expiry.
func (tm *TokenManager) Token(ctx context.Context, forceRefresh bool) (accessToken, accountID string, err error) {
	c, err := tm.credentials(ctx, forceRefresh, nil)
	if err != nil {
		return "", "", err
	}
	return c.AccessToken, c.AccountID, nil
}

func (c *Credentials) usable() bool {
	if c.AccessToken == "" {
		return false
	}
	if c.RefreshToken == "" || c.ExpiresAt.IsZero() {
		return true
	}
	now := time.Now()
	if now.Add(refreshMargin).Before(c.ExpiresAt) {
		return true
	}
	// Respect OpenAI's earliest_refresh_at window when the current access token is still live.
	if c.IsSIWC() && !c.EarliestRefreshAt.IsZero() && now.Before(c.EarliestRefreshAt) && now.Before(c.ExpiresAt) {
		return true
	}
	return false
}

// A snapshot is immutable. If the sign-in changed during a request, retry
// with that new sign-in instead of refreshing it on the old one's behalf.
func (tm *TokenManager) credentials(ctx context.Context, force bool, stale *Credentials) (*Credentials, error) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.creds == nil || force {
		loaded, err := LoadCredentials(tm.cfg.VolumeDir)
		if err != nil {
			return nil, fmt.Errorf("codex credentials unavailable: %w", err)
		}
		tm.creds = loaded
		if stale != nil && signInID(stale) != signInID(loaded) {
			force = false
		}
	}
	cur := tm.creds
	if !force && cur.usable() {
		return cur, nil
	}
	if cur.RefreshToken == "" {
		return nil, &rejectedSignIn{signInID(cur)}
	}
	refreshed, err := tm.refreshLocked(ctx, cur, force)
	mu := credentialLock(tm.cfg.VolumeDir)
	mu.Lock()
	defer mu.Unlock()
	current, loadErr := LoadCredentials(tm.cfg.VolumeDir)
	if loadErr != nil {
		return nil, loadErr
	}
	if signInID(current) != signInID(cur) {
		tm.creds = current
		if current.AccessToken == "" {
			return nil, errors.New("codex sign-in changed during refresh")
		}
		return current, nil
	}
	if err != nil {
		if errors.Is(err, ErrAuthExpired) {
			return nil, &rejectedSignIn{signInID(cur)}
		}
		// Match Magpie's siwcFresh: if a proactive refresh hits a transient hiccup while the
		// current access token is still live, keep serving with the live token instead of 502ing.
		if !force && cur.AccessToken != "" && !cur.ExpiresAt.IsZero() && time.Now().Before(cur.ExpiresAt) {
			return cur, nil
		}
		return nil, err
	}
	if err := saveCredentials(tm.cfg.VolumeDir, refreshed); err != nil {
		return nil, fmt.Errorf("save refreshed sign-in: %w", err)
	}
	tm.creds = refreshed
	return refreshed, nil
}

func (tm *TokenManager) refreshLocked(ctx context.Context, cur *Credentials, forced bool) (*Credentials, error) {
	if cur.IsSIWC() {
		return tm.refreshSIWCLocked(ctx, cur)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Detach from caller cancellation once the OAuth refresh round-trip starts (Magpie account.go:1322),
	// because OpenAI rotates and invalidates the old refresh_token immediately on receipt.
	refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()

	reason := "scheduled"
	if forced {
		reason = "forced"
	}
	payload, _ := json.Marshal(map[string]string{
		"grant_type":     "refresh_token",
		"refresh_token":  cur.RefreshToken,
		"client_id":      tm.cfg.ClientID,
		"refresh_reason": reason,
	})
	req, err := http.NewRequestWithContext(refreshCtx, http.MethodPost, tm.cfg.IssuerURL+"/oauth/token", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	ApplyClientHeadersForAccount(req.Header, tm.cfg.CodexVersion, tm.cfg.ClientKind, tm.cfg.identitySeed())
	req.Header.Set("Content-Type", "application/json")

	resp, err := tm.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("refresh codex token: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		msg := strings.TrimSpace(string(body))
		if isPermanentCodexRefreshFailure(resp.StatusCode, msg) {
			return nil, fmt.Errorf("%w: codex token refresh HTTP %d: %s", ErrAuthExpired, resp.StatusCode, msg)
		}
		return nil, fmt.Errorf("codex token refresh HTTP %d", resp.StatusCode)
	}
	return parseTokenResponse(body, cur)
}

// RefreshCredentials exchanges cur.RefreshToken for fresh credentials without
// touching disk. Callers must persist the returned credentials immediately
// because OpenAI rotates refresh tokens on receipt.
func RefreshCredentials(ctx context.Context, cfg Config, cur *Credentials) (*Credentials, error) {
	if cur == nil || strings.TrimSpace(cur.RefreshToken) == "" {
		return nil, errors.New("missing refresh_token")
	}
	tm := NewTokenManager(cfg)
	return tm.refreshLocked(ctx, cur, true)
}
