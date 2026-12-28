package codexbridge

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"github.com/apiary-dev/apiary/internal/provider"
)

// SignInHeader is private to the local Worker socket. A bare 401 carries no
// evidence about the subscription (it could have come from an exit proxy).
const SignInHeader = "X-Apiary-Codex-Rejected"

var credentialLocks sync.Map

func credentialLock(dir string) *sync.Mutex {
	key, err := filepath.Abs(dir)
	if err != nil {
		key = filepath.Clean(dir)
	}
	m, _ := credentialLocks.LoadOrStore(key, new(sync.Mutex))
	return m.(*sync.Mutex)
}

func signInID(c *Credentials) string {
	var raw string
	if c.IsSIWC() {
		raw = AuthModeSIWC + "\x00" + c.ClientID + "\x00" + c.Subject + "\x00" + c.AccessToken + "\x00" + c.RefreshToken
	} else {
		raw = c.AccountID + "\x00" + c.AccessToken + "\x00" + c.RefreshToken
	}
	d := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(d[:])
}

// WithRejectedSignIn guards both the final check and the status transition
// against a simultaneous save by a local worker or an admin signing in.
func WithRejectedSignIn(dir, mark string, apply func() error) bool {
	if mark == "" {
		return false
	}
	mu := credentialLock(dir)
	mu.Lock()
	defer mu.Unlock()
	c, err := LoadCredentials(dir)
	return err == nil && signInID(c) == mark && apply() == nil
}

type rejectedSignIn struct{ mark string }

func (e *rejectedSignIn) Error() string { return ErrAuthExpired.Error() + "; please sign in again" }
func (e *rejectedSignIn) Unwrap() error { return ErrAuthExpired }

func setSignInHeader(w http.ResponseWriter, err error) {
	var gone *rejectedSignIn
	if errors.As(err, &gone) {
		w.Header().Set(SignInHeader, gone.mark)
	}
}

var staleToken = regexp.MustCompile(`(?i)\b(token_expired|token_revoked|token_invalidated|refresh_token_(reused|invalidated|expired)|invalid_grant|invalid_client|subscription_sharing_invalid_user|chatpass_v2_scope_not_authorized|chatpass_v2_invalid_authorization_context)\b|authentication token (is|has) expired|please try refreshing it|invalidated oauth token|(token|sign-in) (has been|was) revoked`)

func rejectedToken(status int, body []byte) bool {
	if status != http.StatusUnauthorized {
		return false
	}
	// Look only at the vendor error when a relay echoes a request beside it.
	if json.Valid(body) {
		e := provider.DecodeStreamError(body)
		if provider.IsPolicyRefusal(e.Code, e.Type, e.Message) {
			return false
		}
		return staleToken.MatchString(e.Code + " " + e.Type + " " + provider.ErrorWords(e.Message))
	}
	return staleToken.MatchString(provider.ErrorWords(string(body)))
}

func isPermanentCodexRefreshFailure(status int, body string) bool {
	var v struct {
		Error json.RawMessage
		Code  string
	}
	if json.Unmarshal([]byte(body), &v) != nil {
		return false
	}
	var code string
	if json.Unmarshal(v.Error, &code) != nil {
		var detail struct{ Code string }
		if json.Unmarshal(v.Error, &detail) == nil {
			code = detail.Code
		}
	}
	if strings.TrimSpace(code) == "" {
		code = v.Code
	}
	code = strings.ToLower(strings.TrimSpace(code))
	switch code {
	case "refresh_token_expired", "refresh_token_reused", "refresh_token_invalidated":
		return true
	case "invalid_grant":
		return status == 400 || status == 401
	}
	return status == 401 && code != ""
}

// fetchAccountJSON shares one forced refresh between concurrent readers of
// the same stale token. Only expiry or revocation warrants spending it.
func (tm *TokenManager) fetchAccountJSON(ctx context.Context, cfg Config, url string, limit int64, get func(*http.Client, *http.Request) (*http.Response, error), renew, includeOriginator bool) ([]byte, int, error) {
	var stale *Credentials
	for {
		var c *Credentials
		var err error
		if renew {
			c, err = tm.credentials(ctx, stale != nil, stale)
		} else {
			// Read-only prompt prefetch. Leave scheduled and forced renewals
			// (and any permanent refusal) to the actual generation.
			c, err = LoadCredentials(tm.cfg.VolumeDir)
			if err == nil && !c.usable() {
				return nil, 401, ErrAuthExpired
			}
		}
		if err != nil {
			if errors.Is(err, ErrAuthExpired) {
				return nil, 401, err
			}
			return nil, 502, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, 502, err
		}
		req.Header.Set("Authorization", "Bearer "+c.AccessToken)
		req.Header.Set("Accept", "application/json")
		if !c.IsSIWC() {
			if c.AccountID != "" {
				req.Header.Set("chatgpt-account-id", c.AccountID)
			}
			if includeOriginator {
				ApplyClientHeadersForAccount(req.Header, cfg.effectiveCodexVersion(), cfg.ClientKind, cfg.identitySeed())
			} else {
				ApplyAccountHeadersForAccount(req.Header, cfg.effectiveCodexVersion(), cfg.ClientKind, cfg.identitySeed())
			}
		}
		res, err := get(cfg.HTTPClient, req)
		if err != nil {
			return nil, 502, err
		}
		body, err := io.ReadAll(io.LimitReader(res.Body, limit))
		res.Body.Close()
		if err != nil {
			return nil, 502, err
		}
		if renew && rejectedToken(res.StatusCode, body) {
			if stale != nil {
				return nil, 401, &rejectedSignIn{signInID(c)}
			}
			stale = c
			continue
		}
		if res.StatusCode != http.StatusOK {
			return nil, res.StatusCode, fmt.Errorf("codex %s HTTP %d", req.URL.Path, res.StatusCode)
		}
		return body, res.StatusCode, nil
	}
}
