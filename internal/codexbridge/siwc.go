package codexbridge

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/google/uuid"
)

const (
	AuthModeSIWC        = "siwc"
	DefaultSIWCAPIBase  = "https://api.openai.com/v1"
	SIWCResource        = "https://api.openai.com/v1"
	SIWCDynamicClientID = "dynamic_agent_client"
	SIWCAgentName       = "Apiary"
	SIWCDirectScope     = "chatgpt.tokens.use.direct"
	SIWCScopes          = "openid profile email offline_access resource.invoke " + SIWCDirectScope
	SIWCCallbackURI     = "http://127.0.0.1:1455/auth/callback"
	siwcClockSkew       = 5 * time.Minute
)

var (
	siwcClientIDRE             = regexp.MustCompile(`^[\w-]{1,200}$`)
	errSIWCJWKSTransient       = errors.New("siwc jwks fetch temporarily unavailable")
	sharedCodexModelsMu        sync.RWMutex
	sharedCodexModelsByAccount map[string][]provider.ModelOption
	sharedCodexModels          []provider.ModelOption
)

// SIWCLoginSession holds the in-memory PKCE + state parameters for one pending
// Sign in with ChatGPT authorization attempt on a Hive account.
type SIWCLoginSession struct {
	AuthURL         string
	State           string
	Nonce           string
	Verifier        string
	RedirectURI     string
	ClientID        string // non-empty when reauthorizing an existing SIWC account
	ExpectedSubject string // non-empty when reauthorizing an existing SIWC account (prevents account swap)
	HostID          string
	CreatedAt       time.Time
}

// StartSIWCAuth generates a Sign in with ChatGPT (OAuth 2.0 + PKCE + dynamic client
// registration) authorization URL for a headless server flow where the operator pastes
// the browser's loopback callback URL back to complete sign-in.
func StartSIWCAuth(cfg Config, prev *Credentials) (*SIWCLoginSession, error) {
	cfg.normalize()
	state, err := siwcRandomToken()
	if err != nil {
		return nil, fmt.Errorf("generate siwc state: %w", err)
	}
	nonce, err := siwcRandomToken()
	if err != nil {
		return nil, fmt.Errorf("generate siwc nonce: %w", err)
	}
	verifier, err := siwcRandomToken()
	if err != nil {
		return nil, fmt.Errorf("generate siwc verifier: %w", err)
	}
	sum := sha256.Sum256([]byte(verifier))
	challenge := base64.RawURLEncoding.EncodeToString(sum[:])

	hostID := ""
	if prev != nil && strings.HasPrefix(strings.TrimSpace(prev.HostID), "urn:uuid:") {
		hostID = strings.TrimSpace(prev.HostID)
	}
	if hostID == "" {
		hostID = "urn:uuid:" + uuid.NewString()
	}

	q := url.Values{}
	savedClientID := ""
	expectedSubject := ""
	if prev != nil && prev.IsSIWC() && siwcClientIDRE.MatchString(strings.TrimSpace(prev.ClientID)) && prev.ClientID != SIWCDynamicClientID {
		savedClientID = strings.TrimSpace(prev.ClientID)
		expectedSubject = strings.TrimSpace(prev.Subject)
		q.Set("client_id", savedClientID)
		if prev.Email != "" {
			q.Set("login_hint", prev.Email)
		}
		if siwcIDTokenLive(prev.IDToken) {
			q.Set("id_token_hint", prev.IDToken)
		}
	} else {
		q.Set("client_id", SIWCDynamicClientID)
		q.Set("agent_name_hint", SIWCAgentName)
	}
	q.Set("ext_agent_host_id", hostID)
	q.Set("response_type", "code")
	q.Set("redirect_uri", SIWCCallbackURI)
	q.Set("resource", SIWCResource)
	q.Set("scope", SIWCScopes)
	q.Set("state", state)
	q.Set("nonce", nonce)
	q.Set("code_challenge", challenge)
	q.Set("code_challenge_method", "S256")

	return &SIWCLoginSession{
		AuthURL:         cfg.IssuerURL + "/api/accounts/authorize?" + q.Encode(),
		State:           state,
		Nonce:           nonce,
		Verifier:        verifier,
		RedirectURI:     SIWCCallbackURI,
		ClientID:        savedClientID,
		ExpectedSubject: expectedSubject,
		HostID:          hostID,
		CreatedAt:       time.Now().UTC(),
	}, nil
}

// ParseSIWCCallbackInput parses the full loopback callback URL (or query string)
// pasted by the user after completing Sign in with ChatGPT in their browser.
func ParseSIWCCallbackInput(raw string) (code, state, clientID string, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", "", errors.New("请粘贴浏览器跳转后的完整回调链接")
	}
	if strings.ContainsAny(trimmed, "\r\n") {
		return "", "", "", errors.New("回调链接格式无效")
	}
	var query url.Values
	if parsed, perr := url.Parse(trimmed); perr == nil && (parsed.Scheme != "" || parsed.Host != "") {
		if parsed.Scheme != "http" && parsed.Scheme != "https" {
			return "", "", "", errors.New("请粘贴浏览器地址栏的完整 http://127.0.0.1 回调链接")
		}
		query = parsed.Query()
	} else if strings.HasPrefix(trimmed, "?") || strings.Contains(trimmed, "=") {
		query, perr = url.ParseQuery(strings.TrimPrefix(trimmed, "?"))
		if perr != nil {
			return "", "", "", errors.New("回调链接查询参数格式无效")
		}
	} else {
		// Bare code only (cannot carry client_id for initial registration).
		return trimmed, "", "", nil
	}

	if errCode := strings.TrimSpace(query.Get("error_code")); errCode == "3p_delegated_access_policy_denied" {
		return "", "", "", errors.New("当前 ChatGPT 组织的访问策略禁止向第三方应用授权（3p_delegated_access_policy_denied），请联系工作区管理员或更换个人账号")
	}
	if oauthErr := strings.TrimSpace(query.Get("error")); oauthErr != "" {
		desc := strings.TrimSpace(query.Get("error_description"))
		return "", "", "", errors.New(formatSIWCOAuthError(oauthErr, desc))
	}
	codes := query["code"]
	if len(codes) != 1 || strings.TrimSpace(codes[0]) == "" {
		return "", "", "", errors.New("回调链接中缺少有效的 code 参数，请复制地址栏完整链接")
	}
	if len(query["client_id"]) > 1 {
		return "", "", "", errors.New("回调链接包含重复的 client_id 参数")
	}
	if len(query["state"]) > 1 {
		return "", "", "", errors.New("回调链接包含重复的 state 参数")
	}
	return strings.TrimSpace(codes[0]), strings.TrimSpace(query.Get("state")), strings.TrimSpace(query.Get("client_id")), nil
}

// CompleteSIWCAuth exchanges the pasted callback URL for SIWC OAuth tokens, verifies
// the returned id_token signature and claims via JWKS, and returns Credentials ready to persist.
func CompleteSIWCAuth(ctx context.Context, cfg Config, sess *SIWCLoginSession, rawCallback string) (*Credentials, error) {
	cfg.normalize()
	if sess == nil {
		return nil, errors.New("当前没有等待中的 ChatGPT 授权会话，请重新生成授权链接")
	}
	code, state, cbClientID, err := ParseSIWCCallbackInput(rawCallback)
	if err != nil {
		return nil, err
	}
	if state == "" {
		return nil, errors.New("回调链接缺少 state 参数，请复制浏览器地址栏的完整回调链接")
	}
	if subtle.ConstantTimeCompare([]byte(state), []byte(sess.State)) != 1 {
		return nil, errors.New("OAuth state 校验失败，请重新生成授权链接后再试")
	}

	clientID := cbClientID
	if sess.ClientID != "" {
		if clientID != "" && clientID != sess.ClientID {
			return nil, errors.New("ChatGPT 返回了与当前实例不匹配的 client_id，请重新发起授权")
		}
		clientID = sess.ClientID
	}
	if !siwcClientIDRE.MatchString(clientID) || clientID == SIWCDynamicClientID {
		return nil, errors.New("回调链接缺少 OpenAI 签发的 client_id，请复制浏览器地址栏完整链接（不要只复制 code）")
	}

	form := url.Values{
		"grant_type":    {"authorization_code"},
		"client_id":     {clientID},
		"code":          {code},
		"code_verifier": {sess.Verifier},
		"redirect_uri":  {sess.RedirectURI},
		"resource":      {SIWCResource},
	}
	tok, err := postSIWCToken(ctx, cfg, form)
	if err != nil {
		return nil, err
	}
	if tok.IDToken == "" {
		return nil, errors.New("ChatGPT 未返回 id_token，请重新授权")
	}
	claims, err := verifySIWCIDToken(ctx, cfg, tok.IDToken, clientID, sess.Nonce, time.Now().UTC())
	if err != nil {
		return nil, err
	}
	creds, err := credentialsFromSIWCToken(tok, &Credentials{
		AuthMode: AuthModeSIWC,
		ClientID: clientID,
		HostID:   sess.HostID,
	})
	if err != nil {
		return nil, err
	}
	if sub, _ := claims["sub"].(string); sub != "" {
		creds.Subject = sub
	}
	if email, _ := claims["email"].(string); email != "" && creds.Email == "" {
		creds.Email = email
	}
	if sess.ExpectedSubject != "" && creds.Subject != "" && creds.Subject != sess.ExpectedSubject {
		who := firstNonEmptyString(creds.Email, "另一个账号")
		return nil, fmt.Errorf("ChatGPT 返回的账号（%s）与当前实例原绑定账号不一致，请在浏览器切换回原账号后再重新授权", who)
	}
	if creds.Email == "" && creds.Subject == "" {
		return nil, errors.New("ChatGPT 未返回账号身份信息，请重新授权")
	}
	return creds, nil
}

type siwcTokenResponse struct {
	AccessToken       string  `json:"access_token"`
	RefreshToken      string  `json:"refresh_token"`
	IDToken           string  `json:"id_token"`
	TokenType         string  `json:"token_type"`
	ExpiresIn         float64 `json:"expires_in"`
	Scope             string  `json:"scope"`
	EarliestRefreshAt any     `json:"earliest_refresh_at"`
}

type siwcTokenError struct {
	Status int
	Code   string
	Desc   string
}

func (e *siwcTokenError) Error() string {
	return formatSIWCOAuthError(e.Code, e.Desc)
}

func formatSIWCOAuthError(code, desc string) string {
	norm := strings.ToLower(strings.TrimSpace(code))
	norm = strings.TrimPrefix(norm, "subscription_sharing_v2_")
	if norm != strings.ToLower(strings.TrimSpace(code)) {
		norm = "subscription_sharing_" + norm
	}
	switch norm {
	case "3p_delegated_access_policy_denied":
		return "当前 ChatGPT 组织的访问策略禁止向第三方应用授权（3p_delegated_access_policy_denied）"
	case "subscription_sharing_usage_limit_exceeded", "subscription_sharing_workplace_individual_usage_limit_exceeded":
		return "ChatGPT 订阅共享额度已达上限，不会自动切换为 API 计费 (" + norm + ")"
	case "subscription_sharing_user_not_eligible":
		return "当前 ChatGPT 账号或工作区不支持订阅共享 (" + norm + ")"
	case "subscription_sharing_invalid_user":
		return "无法验证 ChatGPT 订阅账号，请重新授权 (" + norm + ")"
	case "chatpass_v2_scope_not_authorized", "chatpass_v2_invalid_authorization_context":
		return "请重新授权并允许 ChatGPT 订阅共享 (" + norm + ")"
	case "access_denied":
		return "未完成 ChatGPT 授权 (access_denied)"
	case "invalid_grant", "invalid_refresh_token", "token_expired", "refresh_token_expired", "refresh_token_invalidated", "refresh_token_reused":
		return "ChatGPT 授权已失效，请重新授权 (" + norm + ")"
	case "invalid_client":
		return "OpenAI 不再识别该实例的 SIWC 客户端注册信息，请重新授权 (invalid_client)"
	}
	if desc != "" && code != "" {
		return fmt.Sprintf("ChatGPT 授权失败 (%s): %s", code, desc)
	}
	if desc != "" {
		return "ChatGPT 授权失败: " + desc
	}
	if code != "" {
		return "ChatGPT 授权失败: " + code
	}
	return "ChatGPT 授权失败"
}

func postSIWCToken(ctx context.Context, cfg Config, form url.Values) (*siwcTokenResponse, error) {
	req, err := http.NewRequestWithContext(withStandardTransport(ctx), http.MethodPost, cfg.IssuerURL+"/api/accounts/oauth/token", strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request siwc token: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return nil, parseSIWCTokenError(resp.StatusCode, body)
	}
	var tok siwcTokenResponse
	if err := json.Unmarshal(body, &tok); err != nil {
		return nil, fmt.Errorf("decode siwc token response: %w", err)
	}
	return &tok, nil
}

func parseSIWCTokenError(status int, body []byte) *siwcTokenError {
	var parsed struct {
		Error     any    `json:"error"`
		ErrorCode string `json:"error_code"`
		Desc      string `json:"error_description"`
		Code      string `json:"code"`
	}
	_ = json.Unmarshal(body, &parsed)
	out := &siwcTokenError{
		Status: status,
		Code:   firstNonEmptyString(parsed.ErrorCode, parsed.Code),
		Desc:   strings.TrimSpace(parsed.Desc),
	}
	switch v := parsed.Error.(type) {
	case string:
		out.Code = firstNonEmptyString(out.Code, v)
	case map[string]any:
		c, _ := v["code"].(string)
		m, _ := v["message"].(string)
		out.Code = firstNonEmptyString(out.Code, c)
		out.Desc = firstNonEmptyString(out.Desc, m)
	}
	if out.Code == "" && out.Desc == "" {
		out.Desc = fmt.Sprintf("HTTP %d: %s", status, strings.TrimSpace(string(body)))
	}
	return out
}

func credentialsFromSIWCToken(tok *siwcTokenResponse, base *Credentials) (*Credentials, error) {
	if tok == nil || strings.TrimSpace(tok.AccessToken) == "" {
		return nil, errors.New("ChatGPT 返回的授权缺少 access_token")
	}
	if tok.TokenType != "" && !strings.EqualFold(strings.TrimSpace(tok.TokenType), "bearer") {
		return nil, fmt.Errorf("ChatGPT 返回了不支持的 token_type: %s", tok.TokenType)
	}
	if tok.ExpiresIn <= 0 {
		return nil, errors.New("ChatGPT 返回的授权缺少有效过期时间")
	}
	var scopes []string
	if strings.TrimSpace(tok.Scope) != "" {
		scopes = strings.Fields(tok.Scope)
	} else if base != nil && len(base.Scopes) > 0 {
		scopes = append([]string(nil), base.Scopes...)
	}
	if !slices.Contains(scopes, SIWCDirectScope) {
		return nil, errors.New("ChatGPT 未授予订阅共享权限（缺少 " + SIWCDirectScope + "），该账号或工作区可能不支持订阅共享")
	}
	refreshToken := strings.TrimSpace(tok.RefreshToken)
	if refreshToken == "" && base != nil {
		refreshToken = base.RefreshToken
	}
	if refreshToken == "" {
		return nil, errors.New("ChatGPT 返回的授权缺少 refresh_token，请重新授权")
	}
	now := time.Now().UTC()
	creds := &Credentials{
		AuthMode:     AuthModeSIWC,
		AccessToken:  strings.TrimSpace(tok.AccessToken),
		RefreshToken: refreshToken,
		IDToken:      strings.TrimSpace(tok.IDToken),
		Scopes:       scopes,
		ExpiresAt:    now.Add(time.Duration(tok.ExpiresIn * float64(time.Second))),
		UpdatedAt:    now,
	}
	if earliest := parseSIWCEarliestRefresh(tok.EarliestRefreshAt); !earliest.IsZero() {
		creds.EarliestRefreshAt = earliest
	}
	if base != nil {
		creds.ClientID = base.ClientID
		creds.HostID = base.HostID
		creds.Subject = base.Subject
		creds.AccountID = base.AccountID
		creds.Email = base.Email
		creds.Plan = base.Plan
		if creds.IDToken == "" {
			creds.IDToken = base.IDToken
		}
	}
	enrichFromJWT(creds, creds.AccessToken)
	enrichFromJWT(creds, creds.IDToken)
	return creds, nil
}

func parseSIWCEarliestRefresh(v any) time.Time {
	switch val := v.(type) {
	case float64:
		if val > 0 {
			return time.Unix(int64(val), 0).UTC()
		}
	case string:
		if t, err := time.Parse(time.RFC3339, strings.TrimSpace(val)); err == nil {
			return t.UTC()
		}
	}
	return time.Time{}
}

func (tm *TokenManager) refreshSIWCLocked(ctx context.Context, cur *Credentials) (*Credentials, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cur.ClientID) == "" {
		return nil, fmt.Errorf("%w: siwc credentials missing client_id", ErrAuthExpired)
	}
	refreshCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()

	form := url.Values{
		"grant_type":    {"refresh_token"},
		"client_id":     {cur.ClientID},
		"refresh_token": {cur.RefreshToken},
		"resource":      {SIWCResource},
	}
	tok, err := postSIWCToken(refreshCtx, tm.cfg, form)
	if err != nil {
		var te *siwcTokenError
		if errors.As(err, &te) && isPermanentSIWCRefreshFailure(te.Status, te.Code) {
			return nil, fmt.Errorf("%w: %s", ErrAuthExpired, te.Error())
		}
		return nil, fmt.Errorf("refresh siwc token: %w", err)
	}
	if tok.IDToken != "" {
		claims, verr := verifySIWCIDToken(refreshCtx, tm.cfg, tok.IDToken, cur.ClientID, "", time.Now().UTC())
		if verr != nil {
			// Transient JWKS fetch failures must NOT mark a healthy account AUTH_EXPIRED.
			if errors.Is(verr, errSIWCJWKSTransient) {
				return nil, fmt.Errorf("refresh siwc token: %w", verr)
			}
			return nil, fmt.Errorf("%w: %v", ErrAuthExpired, verr)
		}
		if sub, _ := claims["sub"].(string); cur.Subject != "" && sub != "" && sub != cur.Subject {
			return nil, fmt.Errorf("%w: refreshed siwc id_token subject mismatch", ErrAuthExpired)
		}
	}
	return credentialsFromSIWCToken(tok, cur)
}

func isPermanentSIWCRefreshFailure(status int, code string) bool {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "invalid_grant", "invalid_refresh_token", "token_expired",
		"refresh_token_expired", "refresh_token_invalidated", "refresh_token_reused",
		"invalid_client", "subscription_sharing_invalid_user",
		"chatpass_v2_scope_not_authorized", "chatpass_v2_invalid_authorization_context":
		return true
	}
	return status == http.StatusUnauthorized && strings.TrimSpace(code) != ""
}

// RevokeSIWC best-effort revokes a SIWC refresh token via OpenAI's OIDC discovery
// revocation_endpoint (falling back to /api/accounts/oauth/revoke).
func RevokeSIWC(ctx context.Context, cfg Config, creds *Credentials) error {
	if creds == nil || !creds.IsSIWC() || strings.TrimSpace(creds.RefreshToken) == "" || strings.TrimSpace(creds.ClientID) == "" {
		return nil
	}
	cfg.normalize()
	revokeURL := discoverSIWCRevokeEndpoint(ctx, cfg)
	form := url.Values{
		"token":           {creds.RefreshToken},
		"token_type_hint": {"refresh_token"},
		"client_id":       {creds.ClientID},
	}
	req, err := http.NewRequestWithContext(withStandardTransport(ctx), http.MethodPost, revokeURL, strings.NewReader(form.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("siwc revoke HTTP %d", resp.StatusCode)
	}
	return nil
}

func discoverSIWCRevokeEndpoint(ctx context.Context, cfg Config) string {
	fallback := cfg.IssuerURL + "/api/accounts/oauth/revoke"
	req, err := http.NewRequestWithContext(withStandardTransport(ctx), http.MethodGet, cfg.IssuerURL+"/.well-known/openid-configuration", nil)
	if err != nil {
		return fallback
	}
	req.Header.Set("Accept", "application/json")
	resp, err := cfg.HTTPClient.Do(req)
	if err != nil {
		return fallback
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fallback
	}
	var doc struct {
		RevocationEndpoint string `json:"revocation_endpoint"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&doc) == nil {
		if u := strings.TrimSpace(doc.RevocationEndpoint); strings.HasPrefix(u, "https://") || strings.HasPrefix(u, "http://") {
			return u
		}
	}
	return fallback
}

// ---- JWKS & ID token verification ------------------------------------------

type siwcJWK struct {
	Kty    string   `json:"kty"`
	Alg    string   `json:"alg"`
	Use    string   `json:"use"`
	Kid    string   `json:"kid"`
	KeyOps []string `json:"key_ops"`
	N      string   `json:"n"`
	E      string   `json:"e"`
}

type siwcJWKSet struct {
	Keys []siwcJWK `json:"keys"`
}

var (
	siwcJWKSCacheMu sync.RWMutex
	siwcJWKSCache   = map[string]cachedSIWCJWKS{}
)

type cachedSIWCJWKS struct {
	keys      []siwcJWK
	fetchedAt time.Time
}

func fetchSIWCJWKS(ctx context.Context, cfg Config, force bool) ([]siwcJWK, error) {
	jwksURL := strings.TrimRight(cfg.IssuerURL, "/") + "/.well-known/jwks.json"
	if !force {
		siwcJWKSCacheMu.RLock()
		entry, ok := siwcJWKSCache[jwksURL]
		siwcJWKSCacheMu.RUnlock()
		if ok && time.Since(entry.fetchedAt) < 15*time.Minute && len(entry.keys) > 0 {
			return entry.keys, nil
		}
	}
	req, err := http.NewRequestWithContext(withStandardTransport(ctx), http.MethodGet, jwksURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch jwks: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch jwks HTTP %d", resp.StatusCode)
	}
	var set siwcJWKSet
	if err := json.Unmarshal(body, &set); err != nil {
		return nil, fmt.Errorf("decode jwks: %w", err)
	}
	siwcJWKSCacheMu.Lock()
	siwcJWKSCache[jwksURL] = cachedSIWCJWKS{keys: set.Keys, fetchedAt: time.Now()}
	siwcJWKSCacheMu.Unlock()
	return set.Keys, nil
}

func selectSIWCRSAKey(keys []siwcJWK, kid string) (*rsa.PublicKey, error) {
	var eligible []siwcJWK
	for _, k := range keys {
		if k.Kty != "RSA" {
			continue
		}
		if k.Alg != "" && k.Alg != "RS256" {
			continue
		}
		if k.Use != "" && k.Use != "sig" {
			continue
		}
		if len(k.KeyOps) > 0 && !slices.Contains(k.KeyOps, "verify") {
			continue
		}
		eligible = append(eligible, k)
	}
	var chosen *siwcJWK
	if kid == "" {
		if len(eligible) == 1 {
			chosen = &eligible[0]
		}
	} else {
		for i := range eligible {
			if eligible[i].Kid == kid {
				chosen = &eligible[i]
				break
			}
		}
	}
	if chosen == nil {
		return nil, errors.New("matching signing key not found")
	}
	nb, err := base64.RawURLEncoding.DecodeString(chosen.N)
	if err != nil || len(nb) == 0 {
		return nil, errors.New("invalid jwk modulus")
	}
	eb, err := base64.RawURLEncoding.DecodeString(chosen.E)
	if err != nil || len(eb) == 0 || len(eb) > 8 {
		return nil, errors.New("invalid jwk exponent")
	}
	eVal := new(big.Int).SetBytes(eb)
	if !eVal.IsInt64() || eVal.Int64() <= 1 {
		return nil, errors.New("invalid jwk exponent value")
	}
	pub := &rsa.PublicKey{
		N: new(big.Int).SetBytes(nb),
		E: int(eVal.Int64()),
	}
	if pub.N.BitLen() < 2048 {
		return nil, errors.New("jwk rsa key shorter than 2048 bits")
	}
	return pub, nil
}

func verifySIWCIDToken(ctx context.Context, cfg Config, idToken, clientID, expectedNonce string, now time.Time) (map[string]any, error) {
	parts := strings.Split(idToken, ".")
	if len(parts) != 3 {
		return nil, errors.New("ChatGPT 返回的 id_token 格式无效")
	}
	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, errors.New("无法解析 id_token header")
	}
	var hdr struct {
		Alg  string `json:"alg"`
		Kid  string `json:"kid"`
		Crit any    `json:"crit"`
	}
	if err := json.Unmarshal(headerBytes, &hdr); err != nil || hdr.Alg != "RS256" || hdr.Crit != nil {
		return nil, errors.New("id_token 使用了不支持的签名算法")
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, errors.New("无法解析 id_token payload")
	}
	var claims map[string]any
	if err := json.Unmarshal(payloadBytes, &claims); err != nil || claims == nil {
		return nil, errors.New("id_token payload 无效")
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, errors.New("无法解析 id_token 签名")
	}

	keys, err := fetchSIWCJWKS(ctx, cfg, false)
	var pub *rsa.PublicKey
	if err == nil {
		pub, err = selectSIWCRSAKey(keys, hdr.Kid)
	}
	if err != nil {
		keys, err = fetchSIWCJWKS(ctx, cfg, true)
		if err != nil {
			return nil, fmt.Errorf("%w: 暂时无法获取 ChatGPT 签名密钥，请稍后重试: %v", errSIWCJWKSTransient, err)
		}
		pub, err = selectSIWCRSAKey(keys, hdr.Kid)
		if err != nil {
			return nil, fmt.Errorf("未找到匹配的 ChatGPT 签名密钥: %w", err)
		}
	}

	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(pub, crypto.SHA256, digest[:], sigBytes); err != nil {
		return nil, errors.New("ChatGPT id_token 签名校验失败")
	}

	iss, _ := claims["iss"].(string)
	if strings.TrimRight(iss, "/") != strings.TrimRight(cfg.IssuerURL, "/") {
		return nil, fmt.Errorf("id_token issuer 不匹配: %q", iss)
	}
	audOK := false
	switch aud := claims["aud"].(type) {
	case string:
		audOK = aud == clientID
	case []any:
		for _, item := range aud {
			if s, ok := item.(string); ok && s == clientID {
				audOK = true
				break
			}
		}
	}
	if !audOK {
		return nil, errors.New("id_token audience 与当前 client_id 不匹配")
	}
	if expectedNonce != "" {
		gotNonce, _ := claims["nonce"].(string)
		if subtle.ConstantTimeCompare([]byte(gotNonce), []byte(expectedNonce)) != 1 {
			return nil, errors.New("id_token nonce 校验失败")
		}
	}
	if exp, ok := claims["exp"].(float64); ok && exp > 0 {
		if time.Unix(int64(exp), 0).Before(now.Add(-siwcClockSkew)) {
			return nil, errors.New("id_token 已过期，请检查服务器系统时间后重试")
		}
	}
	if iat, ok := claims["iat"].(float64); ok && iat > 0 {
		if time.Unix(int64(iat), 0).After(now.Add(siwcClockSkew)) {
			return nil, errors.New("本机时间与 ChatGPT 服务器相差超过 5 分钟，请同步系统时间后重试")
		}
	}
	return claims, nil
}

// ---- SIWC model discovery ---------------------------------------------------

func cloneModelOptions(models []provider.ModelOption) []provider.ModelOption {
	if len(models) == 0 {
		return nil
	}
	out := make([]provider.ModelOption, len(models))
	for i, m := range models {
		m.Efforts = slices.Clone(m.Efforts)
		out[i] = m
	}
	return out
}

func codexEffortRank(effort string) int {
	switch strings.ToLower(strings.TrimSpace(effort)) {
	case "none":
		return 0
	case "minimal":
		return 1
	case "low":
		return 2
	case "medium":
		return 3
	case "high":
		return 4
	case "xhigh":
		return 5
	case "max":
		return 6
	case "ultra":
		return 7
	default:
		return 99
	}
}

// MergeCodexModelLists merges multiple Codex model lists into an order-preserving union
// (matching Magpie's provider.poolModels): models missing from earlier lists are inserted
// in relative catalog order, duplicate model efforts are unioned and sorted by rank, and
// richer metadata (Name, Family, Efforts) is preserved.
func MergeCodexModelLists(lists ...[]provider.ModelOption) []provider.ModelOption {
	var out []provider.ModelOption
	for _, list := range lists {
		if len(list) == 0 {
			continue
		}
		if len(out) == 0 {
			out = cloneModelOptions(list)
			continue
		}
		for _, o := range list {
			id := strings.TrimSpace(o.ID)
			if id == "" {
				continue
			}
			o.ID = id
			idx := slices.IndexFunc(out, func(m provider.ModelOption) bool { return m.ID == id })
			if idx < 0 {
				o.Efforts = slices.Clone(o.Efforts)
				out = append(out, o)
				continue
			}
			if (out[idx].Name == "" || out[idx].Name == out[idx].ID) && o.Name != "" && o.Name != id {
				out[idx].Name = o.Name
			}
			if out[idx].Family == "" && o.Family != "" {
				out[idx].Family = o.Family
			}
			if len(o.Efforts) == 0 {
				continue
			}
			efforts := slices.Clone(out[idx].Efforts)
			for _, e := range o.Efforts {
				if e != "" && !slices.Contains(efforts, e) {
					efforts = append(efforts, e)
				}
			}
			if len(efforts) > len(out[idx].Efforts) {
				slices.SortStableFunc(efforts, func(a, b string) int {
					return codexEffortRank(a) - codexEffortRank(b)
				})
				out[idx].Efforts = efforts
			}
		}
	}
	return out
}

func rebuildSharedCodexModelsLocked() {
	if len(sharedCodexModelsByAccount) == 0 {
		sharedCodexModels = nil
		return
	}
	type acctList struct {
		key    string
		models []provider.ModelOption
	}
	ranked := make([]acctList, 0, len(sharedCodexModelsByAccount))
	for k, ms := range sharedCodexModelsByAccount {
		if len(ms) > 0 {
			ranked = append(ranked, acctList{key: k, models: ms})
		}
	}
	// Anchor ordering with the richest (longest) account catalog first so a paid
	// Pro/Plus account's flagship model order is never displaced by a Free plan's subset.
	slices.SortFunc(ranked, func(a, b acctList) int {
		if len(a.models) != len(b.models) {
			if len(a.models) > len(b.models) {
				return -1
			}
			return 1
		}
		return strings.Compare(a.key, b.key)
	})
	lists := make([][]provider.ModelOption, len(ranked))
	for i, r := range ranked {
		lists[i] = r.models
	}
	sharedCodexModels = MergeCodexModelLists(lists...)
}

// recordSharedCodexModelsFor records one Codex worker's live model list under its
// account key and recomputes the multi-account union so a Free account's subset
// never overwrites models discovered by Plus/Pro/Team accounts.
func recordSharedCodexModelsFor(accountKey string, models []provider.ModelOption) {
	if len(models) == 0 {
		return
	}
	sharedCodexModelsMu.Lock()
	if sharedCodexModelsByAccount == nil {
		sharedCodexModelsByAccount = make(map[string][]provider.ModelOption)
	}
	sharedCodexModelsByAccount[strings.TrimSpace(accountKey)] = cloneModelOptions(models)
	rebuildSharedCodexModelsLocked()
	sharedCodexModelsMu.Unlock()
}

// recordSharedCodexModels records a live Codex model list under the default key.
func recordSharedCodexModels(models []provider.ModelOption) {
	recordSharedCodexModelsFor("", models)
}

// ForgetSharedCodexModels removes an account's cached model list from the shared union.
func ForgetSharedCodexModels(accountKey string) {
	sharedCodexModelsMu.Lock()
	if len(sharedCodexModelsByAccount) > 0 {
		delete(sharedCodexModelsByAccount, strings.TrimSpace(accountKey))
		rebuildSharedCodexModelsLocked()
	}
	sharedCodexModelsMu.Unlock()
}

// SharedCodexModels returns a snapshot of the union of live Codex model lists
// discovered across running Codex workers in this process.
func SharedCodexModels() []provider.ModelOption {
	sharedCodexModelsMu.RLock()
	defer sharedCodexModelsMu.RUnlock()
	return cloneModelOptions(sharedCodexModels)
}

// mergeSIWCWithCodexModels appends models from the live Codex catalog discovered
// in this process that are not explicitly hidden by the account's /v1/models response.
func mergeSIWCWithCodexModels(ms []provider.ModelOption, hidden []string) []provider.ModelOption {
	sharedCodexModelsMu.RLock()
	codex := slices.Clone(sharedCodexModels)
	sharedCodexModelsMu.RUnlock()
	for _, m := range codex {
		if m.ID == "" || strings.Contains(m.ID, "/") || slices.Contains(hidden, m.ID) ||
			slices.ContainsFunc(ms, func(o provider.ModelOption) bool { return o.ID == m.ID }) {
			continue
		}
		ms = append(ms, m)
	}
	return ms
}

// parseSIWCModels parses OpenAI's /v1/models response for a SIWC token, returning both
// visible models and hidden model slugs (visibility != "list").
// Supports both ChatGPT subscription catalog format ({models: [{slug, visibility, ...}]})
// and standard OpenAI list format ({data: [{id}]}).
func parseSIWCModels(body []byte) (out []provider.ModelOption, hidden []string, err error) {
	var catalogResp struct {
		Models []struct {
			Slug        string `json:"slug"`
			DisplayName string `json:"display_name"`
			Visibility  string `json:"visibility"`
			Levels      []struct {
				Effort string `json:"effort"`
			} `json:"supported_reasoning_levels"`
		} `json:"models"`
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &catalogResp); err != nil {
		return nil, nil, err
	}
	seen := make(map[string]struct{})
	for _, m := range catalogResp.Models {
		slug := strings.TrimSpace(m.Slug)
		if slug == "" {
			continue
		}
		if m.Visibility != "" && m.Visibility != "list" {
			hidden = append(hidden, slug)
			continue
		}
		if _, dup := seen[slug]; dup {
			continue
		}
		seen[slug] = struct{}{}
		name := strings.TrimSpace(m.DisplayName)
		if name == "" {
			name = slug
		}
		var efforts []string
		for _, lv := range m.Levels {
			if lv.Effort != "" && !slices.Contains(efforts, lv.Effort) {
				efforts = append(efforts, lv.Effort)
			}
		}
		out = append(out, provider.ModelOption{
			Efforts: efforts,
			ID:      slug,
			Name:    name,
			Family:  provider.ModelPool(provider.ProviderCodex, slug),
		})
	}
	if len(out) > 0 || len(hidden) > 0 {
		return out, hidden, nil
	}
	for _, m := range catalogResp.Data {
		id := strings.TrimSpace(m.ID)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, provider.ModelOption{
			ID:     id,
			Name:   id,
			Family: provider.ModelPool(provider.ProviderCodex, id),
		})
	}
	return out, nil, nil
}

func siwcRandomToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func siwcIDTokenLive(idToken string) bool {
	parts := strings.Split(idToken, ".")
	if len(parts) < 2 {
		return false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	var claims map[string]any
	if json.Unmarshal(payload, &claims) != nil {
		return false
	}
	exp, ok := claims["exp"].(float64)
	return ok && time.Unix(int64(exp), 0).After(time.Now().Add(time.Minute))
}

func firstNonEmptyString(values ...string) string {
	for _, v := range values {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}
