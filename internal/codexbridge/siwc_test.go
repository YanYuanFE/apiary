package codexbridge

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

func generateTestRSAKey(t *testing.T) (*rsa.PrivateKey, siwcJWK) {
	t.Helper()
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	jwk := siwcJWK{
		Kty: "RSA",
		Alg: "RS256",
		Use: "sig",
		Kid: "test-kid-1",
		N:   base64.RawURLEncoding.EncodeToString(priv.PublicKey.N.Bytes()),
		E:   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(priv.PublicKey.E)).Bytes()),
	}
	return priv, jwk
}

func signTestJWT(t *testing.T, priv *rsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	hdrBytes, _ := json.Marshal(map[string]any{"alg": "RS256", "typ": "JWT", "kid": kid})
	payBytes, _ := json.Marshal(claims)
	hdr := base64.RawURLEncoding.EncodeToString(hdrBytes)
	pay := base64.RawURLEncoding.EncodeToString(payBytes)
	signingInput := hdr + "." + pay
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, priv, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func TestSIWCAuthFlowAndReauth(t *testing.T) {
	priv, jwk := generateTestRSAKey(t)
	var tokenForm url.Values
	var issuerURL string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/jwks.json":
			_ = json.NewEncoder(w).Encode(siwcJWKSet{Keys: []siwcJWK{jwk}})
		case "/api/accounts/oauth/token":
			body, _ := io.ReadAll(r.Body)
			tokenForm, _ = url.ParseQuery(string(body))
			nonce := r.Header.Get("X-Test-Nonce")
			_ = nonce
			// Pull expected nonce from the outer test variable via query/form not available directly;
			// we set it dynamically below using a closure pointer.
			http.Error(w, "uninitialized", 500)
		default:
			http.NotFound(w, r)
		}
	}))
	srv.Close()

	var currentNonce string
	currentSub := "user-sub-123"
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/jwks.json":
			_ = json.NewEncoder(w).Encode(siwcJWKSet{Keys: []siwcJWK{jwk}})
		case "/api/accounts/oauth/token":
			body, _ := io.ReadAll(r.Body)
			tokenForm, _ = url.ParseQuery(string(body))
			now := time.Now().UTC()
			idTok := signTestJWT(t, priv, jwk.Kid, map[string]any{
				"iss":   issuerURL,
				"aud":   tokenForm.Get("client_id"),
				"sub":   currentSub,
				"email": "alice@example.com",
				"nonce": currentNonce,
				"iat":   now.Unix(),
				"exp":   now.Add(time.Hour).Unix(),
				"https://api.openai.com/auth": map[string]any{
					"chatgpt_account_id": "acct-xyz",
					"chatgpt_plan_type":  "plus",
				},
			})
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "siwc-access-1",
				"refresh_token": "siwc-refresh-1",
				"id_token":      idTok,
				"token_type":    "Bearer",
				"expires_in":    3600,
				"scope":         SIWCScopes,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	issuerURL = srv.URL

	cfg := Config{
		IssuerURL:  srv.URL,
		HTTPClient: srv.Client(),
	}
	sess, err := StartSIWCAuth(cfg, nil)
	if err != nil {
		t.Fatalf("StartSIWCAuth: %v", err)
	}
	currentNonce = sess.Nonce

	parsedAuth, err := url.Parse(sess.AuthURL)
	if err != nil {
		t.Fatalf("parse auth url: %v", err)
	}
	if got := parsedAuth.Query().Get("client_id"); got != SIWCDynamicClientID {
		t.Fatalf("client_id = %q, want %q", got, SIWCDynamicClientID)
	}
	if got := parsedAuth.Query().Get("resource"); got != SIWCResource {
		t.Fatalf("resource = %q, want %q", got, SIWCResource)
	}
	if !strings.Contains(parsedAuth.Query().Get("scope"), SIWCDirectScope) {
		t.Fatalf("scope missing %q: %q", SIWCDirectScope, parsedAuth.Query().Get("scope"))
	}
	if !strings.HasPrefix(parsedAuth.Query().Get("ext_agent_host_id"), "urn:uuid:") {
		t.Fatalf("invalid ext_agent_host_id: %q", parsedAuth.Query().Get("ext_agent_host_id"))
	}

	// State mismatch fails
	badURL := "http://127.0.0.1:1455/auth/callback?code=abc&state=wrong&client_id=app_issued_1"
	if _, err := CompleteSIWCAuth(context.Background(), cfg, sess, badURL); err == nil {
		t.Fatal("expected state mismatch error")
	}

	// Missing client_id on initial dynamic registration fails
	noClientURL := "http://127.0.0.1:1455/auth/callback?code=abc&state=" + url.QueryEscape(sess.State)
	if _, err := CompleteSIWCAuth(context.Background(), cfg, sess, noClientURL); err == nil {
		t.Fatal("expected missing client_id error on initial registration")
	}

	// 3P policy denied error surfaces clearly
	deniedURL := "http://127.0.0.1:1455/auth/callback?error_code=3p_delegated_access_policy_denied&state=" + url.QueryEscape(sess.State)
	if _, err := CompleteSIWCAuth(context.Background(), cfg, sess, deniedURL); err == nil || !strings.Contains(err.Error(), "3p_delegated_access_policy_denied") {
		t.Fatalf("expected 3p_delegated_access_policy_denied error, got %v", err)
	}

	// Valid callback succeeds
	goodURL := "http://127.0.0.1:1455/auth/callback?code=authcode_1&state=" + url.QueryEscape(sess.State) + "&client_id=app_issued_1"
	creds, err := CompleteSIWCAuth(context.Background(), cfg, sess, goodURL)
	if err != nil {
		t.Fatalf("CompleteSIWCAuth: %v", err)
	}
	if !creds.IsSIWC() {
		t.Fatal("expected creds.IsSIWC() == true")
	}
	if creds.ClientID != "app_issued_1" || creds.HostID != sess.HostID {
		t.Fatalf("unexpected client/host: %q / %q", creds.ClientID, creds.HostID)
	}
	if creds.Email != "alice@example.com" || creds.Subject != "user-sub-123" || creds.Plan != "plus" || creds.AccountID != "acct-xyz" {
		t.Fatalf("unexpected identity: %+v", creds)
	}
	if tokenForm.Get("resource") != SIWCResource || tokenForm.Get("code_verifier") != sess.Verifier {
		t.Fatalf("unexpected token form: %v", tokenForm)
	}

	// Reauthorization reuses client_id, host_id, login_hint, id_token_hint and allows omitted client_id in callback
	sess2, err := StartSIWCAuth(cfg, creds)
	if err != nil {
		t.Fatalf("StartSIWCAuth reauth: %v", err)
	}
	currentNonce = sess2.Nonce
	p2, _ := url.Parse(sess2.AuthURL)
	if p2.Query().Get("client_id") != "app_issued_1" {
		t.Fatalf("reauth client_id = %q, want app_issued_1", p2.Query().Get("client_id"))
	}
	if p2.Query().Get("login_hint") != "alice@example.com" || p2.Query().Get("id_token_hint") == "" {
		t.Fatalf("expected login_hint and id_token_hint on reauth: %v", p2.Query())
	}
	if sess2.HostID != creds.HostID {
		t.Fatalf("reauth host_id changed: %q vs %q", sess2.HostID, creds.HostID)
	}
	reauthCB := "http://127.0.0.1:1455/auth/callback?code=authcode_2&state=" + url.QueryEscape(sess2.State)
	creds2, err := CompleteSIWCAuth(context.Background(), cfg, sess2, reauthCB)
	if err != nil {
		t.Fatalf("CompleteSIWCAuth reauth: %v", err)
	}
	if creds2.ClientID != "app_issued_1" {
		t.Fatalf("reauth creds2.ClientID = %q", creds2.ClientID)
	}

	// Reauthorization rejecting mismatched subject prevents accidental account overwrite
	sess3, err := StartSIWCAuth(cfg, creds2)
	if err != nil {
		t.Fatalf("StartSIWCAuth reauth 3: %v", err)
	}
	currentNonce = sess3.Nonce
	currentSub = "other-user-sub-999"
	reauthSwapCB := "http://127.0.0.1:1455/auth/callback?code=authcode_3&state=" + url.QueryEscape(sess3.State)
	if _, err := CompleteSIWCAuth(context.Background(), cfg, sess3, reauthSwapCB); err == nil || !strings.Contains(err.Error(), "不一致") {
		t.Fatalf("expected subject mismatch error on reauth, got %v", err)
	}
}

func TestSIWCRefreshAndRevoke(t *testing.T) {
	var refreshCalls atomic.Int32
	var revokedToken, revokedClient string
	var forcePermanent atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		form, _ := url.ParseQuery(string(body))
		switch r.URL.Path {
		case "/api/accounts/oauth/token":
			refreshCalls.Add(1)
			if forcePermanent.Load() {
				w.WriteHeader(http.StatusBadRequest)
				_ = json.NewEncoder(w).Encode(map[string]any{"error": "invalid_client"})
				return
			}
			if form.Get("grant_type") != "refresh_token" || form.Get("client_id") != "app_siwc_1" || form.Get("resource") != SIWCResource {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "siwc-access-2",
				"refresh_token": "siwc-refresh-2",
				"token_type":    "Bearer",
				"expires_in":    3600,
				"scope":         SIWCScopes,
			})
		case "/api/accounts/oauth/revoke":
			revokedToken = form.Get("token")
			revokedClient = form.Get("client_id")
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	initial := &Credentials{
		AuthMode:     AuthModeSIWC,
		ClientID:     "app_siwc_1",
		HostID:       "urn:uuid:11111111-1111-4111-8111-111111111111",
		Subject:      "sub-1",
		Email:        "bob@example.com",
		Scopes:       strings.Fields(SIWCScopes),
		AccessToken:  "siwc-access-1",
		RefreshToken: "siwc-refresh-1",
		ExpiresAt:    time.Now().Add(-time.Minute).UTC(),
	}
	if err := SaveCredentials(dir, initial); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}

	cfg := Config{VolumeDir: dir, IssuerURL: srv.URL, HTTPClient: srv.Client()}
	tm := NewTokenManager(cfg)
	tok, _, err := tm.Token(context.Background(), false)
	if err != nil {
		t.Fatalf("Token refresh: %v", err)
	}
	if tok != "siwc-access-2" {
		t.Fatalf("got token %q, want siwc-access-2", tok)
	}
	if refreshCalls.Load() != 1 {
		t.Fatalf("expected 1 refresh call, got %d", refreshCalls.Load())
	}

	saved, err := LoadCredentials(dir)
	if err != nil || !saved.IsSIWC() || saved.RefreshToken != "siwc-refresh-2" || saved.ClientID != "app_siwc_1" {
		t.Fatalf("unexpected persisted creds: %+v, err=%v", saved, err)
	}

	// Revoke sends refresh_token + client_id
	if err := RevokeSIWC(context.Background(), cfg, saved); err != nil {
		t.Fatalf("RevokeSIWC: %v", err)
	}
	if revokedToken != "siwc-refresh-2" || revokedClient != "app_siwc_1" {
		t.Fatalf("unexpected revoke payload: token=%q client=%q", revokedToken, revokedClient)
	}

	// Permanent invalid_client wraps ErrAuthExpired
	forcePermanent.Store(true)
	_, _, err = tm.Token(context.Background(), true)
	if !errors.Is(err, ErrAuthExpired) {
		t.Fatalf("expected ErrAuthExpired on invalid_client, got %v", err)
	}
}

func TestSIWCWorkerHandlerForwardModelsUsageCompact(t *testing.T) {
	var whamCalled atomic.Bool
	var gotPath string
	var gotHeaders http.Header
	var gotBody map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/backend-api/wham/usage":
			whamCalled.Store(true)
			w.WriteHeader(http.StatusUnauthorized)
		case "/v1/models":
			if r.Header.Get("originator") != "" || r.Header.Get("chatgpt-account-id") != "" {
				t.Errorf("unexpected legacy codex headers on SIWC /v1/models: %v", r.Header)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models": []map[string]any{
					{"slug": "gpt-6-luna", "display_name": "GPT-6 Luna", "visibility": "list", "supported_reasoning_levels": []map[string]string{{"effort": "high"}}},
					{"slug": "gpt-hidden", "display_name": "Hidden", "visibility": "hide"},
				},
			})
		case "/v1/responses":
			gotPath = r.URL.Path
			gotHeaders = r.Header.Clone()
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotBody)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}],\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}\n\n")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	creds := &Credentials{
		AuthMode:     AuthModeSIWC,
		ClientID:     "app_siwc_1",
		HostID:       "urn:uuid:22222222-2222-4222-8222-222222222222",
		Subject:      "sub-2",
		Email:        "carol@example.com",
		Plan:         "plus",
		Scopes:       strings.Fields(SIWCScopes),
		AccessToken:  "siwc-live-token",
		RefreshToken: "siwc-refresh-token",
		ExpiresAt:    time.Now().Add(time.Hour).UTC(),
	}
	if err := SaveCredentials(dir, creds); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}

	h := NewWorkerHandler(Config{
		VolumeDir:      dir,
		HTTPClient:     srv.Client(),
		CodexBaseURL:   srv.URL + "/backend-api/codex",
		SIWCAPIBaseURL: srv.URL + "/v1",
	})
	mux := http.NewServeMux()
	h.Register(mux)

	// 1. /_internal/usage returns inference_only and NEVER hits /backend-api/wham/usage
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/_internal/usage", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("usage status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if whamCalled.Load() {
		t.Fatal("SIWC account must not call /backend-api/wham/usage")
	}
	if !strings.Contains(rec.Body.String(), `"usage_scope":"inference_only"`) {
		t.Fatalf("expected inference_only usage report, got %s", rec.Body.String())
	}

	// 2. /_internal/models calls /v1/models, filters hidden models, and supplements non-hidden live Codex models
	recordSharedCodexModels([]provider.ModelOption{
		{ID: "gpt-6-sol", Name: "GPT-6 Sol", Family: "gpt-6"},
		{ID: "gpt-hidden", Name: "Hidden", Family: "gpt-6"},
	})
	t.Cleanup(func() {
		sharedCodexModelsMu.Lock()
		sharedCodexModelsByAccount = nil
		sharedCodexModels = nil
		sharedCodexModelsMu.Unlock()
	})
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/_internal/models?refresh=1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("models status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"gpt-6-luna"`) || !strings.Contains(rec.Body.String(), `"gpt-6-sol"`) || strings.Contains(rec.Body.String(), `"gpt-hidden"`) {
		t.Fatalf("unexpected models response: %s", rec.Body.String())
	}

	// 3. /v1/responses forwards plain JSON to SIWCAPIBaseURL/responses without Codex headers, zstd, or applyCodexDefaults injections,
	// and strips client-side tool_search & programmatic_tool_calling per SIWC preview-limitations.
	reqBody := `{"model":"gpt-6-luna","instructions":"Stay concise.","input":"hello","stream":false,"tool_choice":{"type":"tool_search"},"tools":[{"type":"tool_search","execution":"client"},{"type":"programmatic_tool_calling"},{"type":"function","name":"read_file","parameters":{"type":"object","properties":{"path":{"type":"string"}}}}]}`
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody)))
	if rec.Code != http.StatusOK {
		t.Fatalf("responses status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if gotPath != "/v1/responses" {
		t.Fatalf("got path %q, want /v1/responses", gotPath)
	}
	if gotHeaders.Get("Authorization") != "Bearer siwc-live-token" {
		t.Fatalf("unexpected auth header: %q", gotHeaders.Get("Authorization"))
	}
	if gotHeaders.Get("Content-Encoding") != "" {
		t.Fatalf("expected plain JSON body for SIWC (no zstd), got Content-Encoding=%q", gotHeaders.Get("Content-Encoding"))
	}
	if gotHeaders.Get("originator") != "" || gotHeaders.Get("chatgpt-account-id") != "" || gotHeaders.Get("OpenAI-Beta") != "" {
		t.Fatalf("legacy Codex headers leaked onto SIWC request: %v", gotHeaders)
	}
	if gotBody["instructions"] != "Stay concise." {
		t.Fatalf("expected caller instructions preserved verbatim, got %#v", gotBody["instructions"])
	}
	if _, hasToolChoice := gotBody["tool_choice"]; hasToolChoice {
		t.Fatalf("SIWC request must strip tool_choice targeting removed tool_search and not inject default: %#v", gotBody)
	}
	if _, hasText := gotBody["text"]; hasText {
		t.Fatalf("SIWC request must not inject applyCodexDefaults text verbosity: %#v", gotBody)
	}
	toolsOut, _ := gotBody["tools"].([]any)
	if len(toolsOut) != 1 {
		t.Fatalf("expected only function tool preserved on SIWC, got %#v", gotBody["tools"])
	}
	if tm, _ := toolsOut[0].(map[string]any); tm["type"] != "function" || tm["name"] != "read_file" {
		t.Fatalf("unexpected remaining SIWC tool: %#v", toolsOut[0])
	}

	// 4. /v1/responses/compact returns clear 400 unsupported_endpoint on SIWC
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/responses/compact", strings.NewReader(reqBody)))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "unsupported_endpoint") {
		t.Fatalf("expected 400 unsupported_endpoint on compact, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestSIWCTransientJWKSAndProactiveRefreshFallback(t *testing.T) {
	priv, jwk := generateTestRSAKey(t)
	var issuerURL string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/jwks.json":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/api/accounts/oauth/token":
			now := time.Now().UTC()
			idTok := signTestJWT(t, priv, jwk.Kid, map[string]any{
				"iss":   issuerURL,
				"aud":   "app_siwc_transient",
				"sub":   "sub-live",
				"email": "live@example.com",
				"iat":   now.Unix(),
				"exp":   now.Add(time.Hour).Unix(),
			})
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "siwc-new-access",
				"refresh_token": "siwc-new-refresh",
				"id_token":      idTok,
				"token_type":    "Bearer",
				"expires_in":    3600,
				"scope":         SIWCScopes,
			})
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"revocation_endpoint": issuerURL + "/custom/revoke",
			})
		case "/custom/revoke":
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	issuerURL = srv.URL

	dir := t.TempDir()
	// Token expires in 1 minute (inside 3m refreshMargin, so proactive refresh runs, but token is still live).
	initial := &Credentials{
		AuthMode:     AuthModeSIWC,
		ClientID:     "app_siwc_transient",
		HostID:       "urn:uuid:33333333-3333-4333-8333-333333333333",
		Subject:      "sub-live",
		Email:        "live@example.com",
		Scopes:       strings.Fields(SIWCScopes),
		AccessToken:  "siwc-still-live-token",
		RefreshToken: "siwc-rt-1",
		ExpiresAt:    time.Now().Add(time.Minute).UTC(),
	}
	if err := SaveCredentials(dir, initial); err != nil {
		t.Fatalf("SaveCredentials: %v", err)
	}

	cfg := Config{VolumeDir: dir, IssuerURL: srv.URL, HTTPClient: srv.Client()}
	tm := NewTokenManager(cfg)

	// Proactive refresh hits 503 on JWKS -> must NOT fail with ErrAuthExpired and should fall back to still-live token.
	tok, _, err := tm.Token(context.Background(), false)
	if err != nil {
		t.Fatalf("expected fallback to live token on transient JWKS failure, got err=%v", err)
	}
	if tok != "siwc-still-live-token" {
		t.Fatalf("got token %q, want siwc-still-live-token", tok)
	}

	// Forced refresh hitting 503 on JWKS returns a transient error, NOT ErrAuthExpired.
	_, _, err = tm.Token(context.Background(), true)
	if err == nil {
		t.Fatal("expected error on forced refresh with unavailable JWKS")
	}
	if errors.Is(err, ErrAuthExpired) {
		t.Fatalf("transient JWKS 503 must not be classified as ErrAuthExpired: %v", err)
	}

	// RevokeSIWC honors OIDC discovery revocation_endpoint.
	if err := RevokeSIWC(context.Background(), cfg, initial); err != nil {
		t.Fatalf("RevokeSIWC via discovery: %v", err)
	}
}

func TestSharedCodexModelsUnionPreservesPaidModelsAfterFreeRefresh(t *testing.T) {
	t.Cleanup(func() {
		sharedCodexModelsMu.Lock()
		sharedCodexModelsByAccount = nil
		sharedCodexModels = nil
		sharedCodexModelsMu.Unlock()
	})

	recordSharedCodexModelsFor("/opt/apiary/volumes/hv-pro", []provider.ModelOption{
		{ID: "gpt-6.3-astra", Name: "GPT-6.3 Astra", Family: "gpt", Efforts: []string{"low", "medium", "high"}},
		{ID: "gpt-6-luna", Name: "GPT-6 Luna", Family: "gpt", Efforts: []string{"low", "medium", "high"}},
		{ID: "gpt-5.6-terra", Name: "GPT-5.6 Terra", Family: "gpt", Efforts: []string{"low", "high"}},
	})
	// Subsequent refresh from a Free account with a 2-model subset must NOT clobber Pro models.
	recordSharedCodexModelsFor("/opt/apiary/volumes/hv-free", []provider.ModelOption{
		{ID: "gpt-reserve", Name: "GPT Reserve", Family: "gpt", Efforts: []string{"low"}},
		{ID: "gpt-6-luna", Name: "GPT-6 Luna", Family: "gpt", Efforts: []string{"low", "xhigh"}},
	})

	got := SharedCodexModels()
	if len(got) != 4 {
		t.Fatalf("expected 4 unioned models, got %d: %+v", len(got), got)
	}
	byID := make(map[string]provider.ModelOption, len(got))
	for _, m := range got {
		byID[m.ID] = m
	}
	for _, id := range []string{"gpt-6.3-astra", "gpt-6-luna", "gpt-5.6-terra", "gpt-reserve"} {
		if _, ok := byID[id]; !ok {
			t.Fatalf("missing expected model %q in union: %+v", id, got)
		}
	}
	// Paid account's longer list anchors ordering (models[0] stays the flagship model),
	// and duplicate efforts are unioned in rank order.
	if got[0].ID != "gpt-6.3-astra" {
		t.Fatalf("expected flagship paid model first, got %+v", got)
	}
	wantEfforts := []string{"low", "medium", "high", "xhigh"}
	if gotEff := byID["gpt-6-luna"].Efforts; len(gotEff) != len(wantEfforts) || gotEff[3] != "xhigh" {
		t.Fatalf("expected merged sorted efforts %v, got %v", wantEfforts, gotEff)
	}

	ForgetSharedCodexModels("/opt/apiary/volumes/hv-free")
	afterForget := SharedCodexModels()
	if len(afterForget) != 3 {
		t.Fatalf("expected 3 models after forgetting free account, got %+v", afterForget)
	}
}
