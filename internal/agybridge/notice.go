package agybridge

import (
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
)

type agyScreenError struct {
	Status            int
	ErrType           string
	ErrCode           string
	Message           string
	RetryAfterSeconds int
}

var (
	agyANSIRe       = regexp.MustCompile(`\x1b(?:\[[0-9;?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|[@-Z\\-_])`)
	agySurveyLineRe = regexp.MustCompile(`^(?:How.s the CLI experience so far\?.*|(?:\[\d\]\s*[A-Za-z]+\s*){2,})$`)
	agyRuleLineRe   = regexp.MustCompile(`^\s*─{3,}`)
	agyLinkLineRe   = regexp.MustCompile(`^[A-Z][A-Za-z ]{0,40}: https://\S+$`)
	agyErrIDLineRe  = regexp.MustCompile(`^Error ID: [\w-]+$`)
	agyRetriesRe    = regexp.MustCompile(`^Output retries exhausted after \d+ attempts?\.?$`)
	agyResetRe      = regexp.MustCompile(`(?i)\b(?:Resets in|reset after)\s+(?:(\d+)d)?(?:(\d+)h)?(?:(\d+)m)?(?:(\d+(?:\.\d+)?)s)?`)
	agyQuotaRe      = regexp.MustCompile(`(?i)(?:third-party quota reached|quota reached|quota exceeded|resource_exhausted|rate[ -]?limit|too many requests|code 429|http 429)`)
	agyCreditsRe    = regexp.MustCompile(`(?i)ai credits balance is too low`)
	agyDisabledRe   = regexp.MustCompile(`(?i)(?:this service has been disabled in this account|valid license of this product|\(#3501\))`)
	agyVerifyRe     = regexp.MustCompile(`(?i)(?:please verify your account in your browser|verification required)`)
	agySafetyRe     = regexp.MustCompile(`(?i)blocked by content safety filters`)
	agyBusyRe       = regexp.MustCompile(`(?i)(?:no capacity|overloaded|unavailable \(code 503\)|http 503)`)
	agyAuthRe       = regexp.MustCompile(`(?i)(?:unauthenticated|authentication failed|code 401|http 401)`)
)

// parseAgyResetSeconds parses durations like "Resets in 152h20m17s" or "reset after 1d2h30m"
// (matching Magpie agy-tui's resetSeconds).
func parseAgyResetSeconds(text string) int {
	m := agyResetRe.FindStringSubmatch(text)
	if len(m) != 5 {
		return 0
	}
	var total float64
	if m[1] != "" {
		if v, err := strconv.ParseFloat(m[1], 64); err == nil {
			total += v * 86400
		}
	}
	if m[2] != "" {
		if v, err := strconv.ParseFloat(m[2], 64); err == nil {
			total += v * 3600
		}
	}
	if m[3] != "" {
		if v, err := strconv.ParseFloat(m[3], 64); err == nil {
			total += v * 60
		}
	}
	if m[4] != "" {
		if v, err := strconv.ParseFloat(m[4], 64); err == nil {
			total += v
		}
	}
	if total <= 0 {
		return 0
	}
	return int(math.Ceil(total))
}

func extractAgyWarningNotice(rawScreen string) string {
	clean := agyANSIRe.ReplaceAllString(rawScreen, "")
	clean = strings.ReplaceAll(clean, "\r\n", "\n")
	clean = strings.ReplaceAll(clean, "\r", "\n")
	rawLines := strings.Split(clean, "\n")

	lines := make([]string, 0, len(rawLines))
	for _, l := range rawLines {
		t := strings.TrimSpace(l)
		if t == "" || agySurveyLineRe.MatchString(t) {
			continue
		}
		lines = append(lines, t)
	}
	warnIdx := -1
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.HasPrefix(lines[i], "⚠") {
			warnIdx = i
			break
		}
	}
	if warnIdx < 0 {
		return ""
	}
	var parts []string
	for _, l := range lines[warnIdx:] {
		if agyRuleLineRe.MatchString(l) {
			break
		}
		if agyLinkLineRe.MatchString(l) || agyErrIDLineRe.MatchString(l) || agyRetriesRe.MatchString(l) {
			break
		}
		parts = append(parts, l)
	}
	joined := strings.Join(parts, " ")
	return strings.Join(strings.Fields(joined), " ")
}

// detectAgyScreenNotice inspects agy's PTY screen for terminal error notices (such as
// "⚠ ... Third-party quota reached. ... Resets in 152h20m17s") matching Magpie agy-tui's
// noticeFailure, so the worker can fail fast with the exact HTTP status and Retry-After
// instead of hanging until client/gateway timeout.
func detectAgyScreenNotice(rawScreen string) *agyScreenError {
	notice := extractAgyWarningNotice(rawScreen)
	if notice == "" {
		return nil
	}
	said := strings.TrimSpace(strings.TrimPrefix(notice, "⚠"))
	if said == "" {
		return nil
	}
	switch {
	case agyDisabledRe.MatchString(said):
		return &agyScreenError{Status: http.StatusForbidden, ErrType: "permission_error", ErrCode: "agy_account_disabled", Message: said}
	case agySafetyRe.MatchString(said):
		return &agyScreenError{Status: http.StatusBadRequest, ErrType: "invalid_request_error", ErrCode: "content_filter", Message: said}
	case agyQuotaRe.MatchString(said):
		return &agyScreenError{
			Status:            http.StatusTooManyRequests,
			ErrType:           "rate_limit_error",
			ErrCode:           "agy_quota_reached",
			Message:           "Antigravity quota reached: " + said,
			RetryAfterSeconds: parseAgyResetSeconds(said),
		}
	case agyCreditsRe.MatchString(said):
		return &agyScreenError{Status: http.StatusTooManyRequests, ErrType: "rate_limit_error", ErrCode: "agy_credits_low", Message: said}
	case agyVerifyRe.MatchString(said):
		return &agyScreenError{Status: http.StatusForbidden, ErrType: "permission_error", ErrCode: "agy_verification_required", Message: said}
	case agyBusyRe.MatchString(said):
		return &agyScreenError{Status: http.StatusServiceUnavailable, ErrType: "overloaded_error", ErrCode: "agy_overloaded", Message: said}
	case agyAuthRe.MatchString(said):
		return &agyScreenError{Status: http.StatusUnauthorized, ErrType: "authentication_error", ErrCode: "agy_auth_failed", Message: said}
	default:
		return nil
	}
}
