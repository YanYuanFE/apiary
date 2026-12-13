package agybridge

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// Mirrors Magpie packages/agy-tui/renewal.mjs (plugins#2304, #2305):
// A sign-in ends only when agy or Google explicitly refuses it (invalid_grant /
// revoked / missing refresh_token). When a proxy/network 5xx or timeout stalls
// OAuth token renewal, agy may surface a 401/unauthenticated error even though
// the stored refresh token is still valid; downgrade that transient failure to
// HTTP 503 so Apiary preserves the account's READY login state.
var (
	agyGlogPrefixRe  = regexp.MustCompile(`^\s*[IWEF]\d{4}\s+\d{2}:\d{2}:\d{2}\.\d+\s+\d+\s+[^\]]+\]\s*`)
	agyRenewingRe    = regexp.MustCompile(`(?i)\btoken refresh|\brefresh(?:ing)? (?:the )?(?:access |oauth )?token|keyringAuth|\bsaved token\b|oauth2\.googleapis\.com|\btoken source\b`)
	agyInTransitRe   = regexp.MustCompile(`(?i)\bbad gateway\b|\bservice unavailable\b|\bgateway time-?out\b|\binternal server error\b|\b50[0-4]\b|\btimed out\b|\btimeout\b|\bdeadline exceeded\b|\bno such host\b|\bconnection (?:refused|reset)\b|\bnetwork is unreachable\b|\bEOF\b|\bproxyconnect\b|\btls handshake\b|\bskipping keyring auth\b`)
	agyGoogleEndedRe = regexp.MustCompile(`(?i)\binvalid_grant\b|\b(?:invalid|unauthorized)_client\b|\brevoked\b`)
)

const agyRenewalStalledMsg = "agy couldn't renew its Google sign-in due to a transient network, proxy, or keyring failure; login state kept, retry shortly."

func agyRenewalStalledOutput(output string) bool {
	if strings.TrimSpace(output) == "" || agyGoogleEndedRe.MatchString(output) {
		return false
	}
	for _, raw := range strings.Split(output, "\n") {
		line := agyGlogPrefixRe.ReplaceAllString(raw, "")
		if agyRenewingRe.MatchString(line) && agyInTransitRe.MatchString(line) {
			return true
		}
	}
	return false
}

// agyCannotRenew reports whether the account's stored OAuth token file is
// readable JSON with no refresh_token (matching Magpie renewal.mjs cannotRenew).
func agyCannotRenew(homeDir string) bool {
	if strings.TrimSpace(homeDir) == "" {
		return false
	}
	raw, err := os.ReadFile(filepath.Join(homeDir, ".gemini", "antigravity-cli", "antigravity-oauth-token"))
	if err != nil {
		return false
	}
	var stored struct {
		Token *struct {
			RefreshToken string `json:"refresh_token"`
		} `json:"token"`
	}
	if json.Unmarshal(raw, &stored) != nil || stored.Token == nil {
		return false
	}
	return strings.TrimSpace(stored.Token.RefreshToken) == ""
}

func isAgyRenewalStalled(output, homeDir, also string) bool {
	if !agyRenewalStalledOutput(output) {
		return false
	}
	if agyGoogleEndedRe.MatchString(also) {
		return false
	}
	return !agyCannotRenew(homeDir)
}

func guardAgyAuthFailure(se *agyScreenError, homeDir, logText, rawOutput string) *agyScreenError {
	if se == nil || se.Status != http.StatusUnauthorized {
		return se
	}
	combined := logText
	if rawOutput != "" {
		combined += "\n" + rawOutput
	}
	if !isAgyRenewalStalled(combined, homeDir, rawOutput) {
		return se
	}
	return &agyScreenError{
		Status:  http.StatusServiceUnavailable,
		ErrType: "api_error",
		ErrCode: "agy_renewal_stalled",
		Message: agyRenewalStalledMsg,
	}
}
