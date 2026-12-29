package gateway

import (
	"encoding/json"
	"regexp"
	"strings"

	"github.com/apiary-dev/apiary/internal/provider"
)

// ForbiddenClass classifies an upstream HTTP 403 response following Magpie's routing.go
// semantics so transient/WAF/verification 403s never permanently ban healthy accounts.
type ForbiddenClass int

const (
	// ForbiddenPlain is a 403 without a recognized verification or account-restriction marker.
	// It may belong to the account or to the request itself (WAF/policy); treated with short
	// backoff and undone via OnUnforbid when a second account refuses the same request alike.
	ForbiddenPlain ForbiddenClass = iota
	// ForbiddenVerify indicates the vendor wants interactive account verification (e.g. Agy
	// "please verify your account in your browser"), mapped to a 30m rest (Magpie verifyRest).
	ForbiddenVerify
	// ForbiddenRestricted indicates explicit vendor account restriction/disablement (e.g.
	// Google ToS disabled, Claude org disabled, deactivated_workspace), mapped to a 2h rest
	// (Magpie restrictedRest) so lifted restrictions or misclassifications recover automatically.
	ForbiddenRestricted
	// ForbiddenNotEligible indicates an account is currently ineligible (e.g. Antigravity
	// eligibility/region check failure), mapped to a 24h rest so it stops waking up every 2h
	// without permanently pausing the account.
	ForbiddenNotEligible
)

var (
	forbiddenVerifyRe      = regexp.MustCompile(`(?i)verify your account in your browser|verification required|please verify your account`)
	forbiddenDisabledRe    = regexp.MustCompile(`(?i)` +
		`this service has been disabled in this account|` +
		`disabled in this account for violation of terms of service|` +
		`valid license of this product|` +
		`\(#3501\)|` +
		`this organization has been disabled|` +
		`organization has disabled claude subscription access|` +
		`deactivated_workspace|` +
		`account has been (?:suspended|banned|disabled)`)
	forbiddenNotEligibleRe = regexp.MustCompile(`(?i)eligibility check failed|not eligible for antigravity|not currently available in your location`)
	forbiddenRestrictedRe  = regexp.MustCompile(`(?i)` +
		`this service has been disabled in this account|` +
		`disabled in this account for violation of terms of service|` +
		`valid license of this product|` +
		`\(#3501\)|` +
		`this organization has been disabled|` +
		`account is on hold and can(?:'|` + "\u2019" + `|no)t use claude|` +
		`organization has disabled claude subscription access|` +
		`oauth authentication is currently not allowed for this organization|` +
		`account can(?:'|` + "\u2019" + `|no)t receive (?:replies|responses) from claude|` +
		`deactivated_workspace|` +
		`account has been (?:suspended|banned|disabled)`)
)

// IsAccountDisabled reports whether an upstream 4xx indicates an explicit account/service
// ban or permanent disablement (e.g. Google ToS ban, #3501 license invalid, deactivated workspace,
// org disabled) that should auto-pause the account rather than keep retrying every 2 hours.
func IsAccountDisabled(errCode, errMsg, rawBody string) bool {
	switch strings.ToLower(strings.TrimSpace(errCode)) {
	case "agy_account_disabled", "agy_license_invalid", "deactivated_workspace",
		"account_suspended", "account_banned", "account_deactivated", "account_disabled", "org_disabled":
		return true
	}
	combined := strings.TrimSpace(provider.ErrorWords(errMsg) + " " + provider.ErrorWords(rawBody))
	return combined != "" && forbiddenDisabledRe.MatchString(combined)
}

// ShouldAutoPauseForbidden reports whether an upstream 4xx restriction should
// automatically pause the account (permanent disablement OR account/location
// ineligibility such as agy_not_eligible / subscription_sharing_user_not_eligible),
// so it stops displaying as enabled and stops waking up background workers until
// the operator resolves the cause (e.g. switches egress proxy) and re-enables it.
func ShouldAutoPauseForbidden(errCode, errMsg, rawBody string) bool {
	return IsAccountDisabled(errCode, errMsg, rawBody) ||
		ClassifyForbidden(errCode, errMsg, rawBody) == ForbiddenNotEligible
}

// ClassifyForbidden inspects the error code, message, and raw upstream body of an upstream 4xx
// response to distinguish verification holds, eligibility holds, explicit account restrictions,
// and plain 403s.
func ClassifyForbidden(errCode, errMsg, rawBody string) ForbiddenClass {
	code := strings.ToLower(strings.TrimSpace(errCode))
	switch code {
	case "agy_verification_required":
		return ForbiddenVerify
	case "agy_not_eligible", "subscription_sharing_user_not_eligible", "subscription_sharing_v2_user_not_eligible":
		return ForbiddenNotEligible
	case "agy_account_disabled", "agy_license_invalid", "deactivated_workspace",
		"account_suspended", "account_banned", "account_deactivated", "account_disabled", "org_disabled",
		"3p_delegated_access_policy_denied":
		return ForbiddenRestricted
	}
	combined := strings.TrimSpace(provider.ErrorWords(errMsg) + " " + provider.ErrorWords(rawBody))
	if combined == "" {
		return ForbiddenPlain
	}
	if forbiddenVerifyRe.MatchString(combined) {
		return ForbiddenVerify
	}
	if forbiddenRestrictedRe.MatchString(combined) {
		return ForbiddenRestricted
	}
	if forbiddenNotEligibleRe.MatchString(combined) {
		return ForbiddenNotEligible
	}
	return ForbiddenPlain
}

// parseUpstreamErrorBody extracts a concise (code, message) pair from a bounded upstream error body
// (supporting Anthropic/OpenAI nested {"error":{...}}, FastAPI {"detail":{...}}, and plain text).
func parseUpstreamErrorBody(raw []byte) (errCode, errMsg string) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return "", ""
	}
	var obj map[string]any
	if json.Unmarshal(raw, &obj) == nil {
		if inner, ok := obj["error"].(map[string]any); ok {
			if c, _ := inner["code"].(string); c != "" {
				errCode = strings.TrimSpace(c)
			} else if t, _ := inner["type"].(string); t != "" {
				errCode = strings.TrimSpace(t)
			}
			if m, _ := inner["message"].(string); m != "" {
				errMsg = strings.TrimSpace(m)
			}
		} else if s, ok := obj["error"].(string); ok && strings.TrimSpace(s) != "" {
			errMsg = strings.TrimSpace(s)
		}
		if detail, ok := obj["detail"].(map[string]any); ok {
			if errCode == "" {
				if c, _ := detail["code"].(string); c != "" {
					errCode = strings.TrimSpace(c)
				}
			}
			if errMsg == "" {
				if m, _ := detail["message"].(string); m != "" {
					errMsg = strings.TrimSpace(m)
				}
			}
		} else if s, ok := obj["detail"].(string); ok && errMsg == "" {
			errMsg = strings.TrimSpace(s)
		}
		if errCode == "" {
			if c, _ := obj["code"].(string); c != "" {
				errCode = strings.TrimSpace(c)
			}
		}
		if errMsg == "" {
			if m, _ := obj["message"].(string); m != "" {
				errMsg = strings.TrimSpace(m)
			}
		}
	}
	if errMsg == "" {
		errMsg = strings.Join(strings.Fields(trimmed), " ")
	}
	if len(errMsg) > 512 {
		errMsg = errMsg[:512]
	}
	return errCode, errMsg
}
