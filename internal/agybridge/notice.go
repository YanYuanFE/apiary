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
	agyANSIRe          = regexp.MustCompile(`\x1b(?:\[[0-9;?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|[@-Z\\-_])`)
	agySurveyLineRe    = regexp.MustCompile(`^(?:How.s the CLI experience so far\?.*|(?:\[\d\]\s*[A-Za-z]+\s*){2,})$`)
	agyRuleLineRe      = regexp.MustCompile(`^\s*─{3,}`)
	agyLinkLineRe      = regexp.MustCompile(`^[A-Z][A-Za-z ]{0,40}: https://\S+$`)
	agyErrIDLineRe     = regexp.MustCompile(`^Error ID: [\w-]+$`)
	agyRetriesRe       = regexp.MustCompile(`^Output retries exhausted after \d+ attempts?\.?$`)
	agyResetRe         = regexp.MustCompile(`(?i)\b(?:Resets in|reset after)\s+(?:(\d+)d)?(?:(\d+)h)?(?:(\d+)m)?(?:(\d+(?:\.\d+)?)s)?`)
	agyMalformedStatus = regexp.MustCompile(`\(code \d{4,}\)`)
	agyUsageLimitRe    = regexp.MustCompile(`(?i)^(?:\d+-(?:hour|day|week|month)\s+(?:[a-z-]+\s+){0,3}usage limit|(?:(?:weekly|daily)\s+)?(?:third-party\s+)?(?:usage|quota) limit) reached\b`)
	agyExecutorRe      = regexp.MustCompile(`(?i)^agent executor error:\s*(?:generating and executing:\s*)?`)
	agyLogQuotaRe      = regexp.MustCompile(`(?i)(?:RESOURCE_EXHAUSTED|QUOTA_EXHAUSTED|MODEL_CAPACITY_EXHAUSTED)[^\n]*(?:code 429|exhausted your capacity|quota will reset|usage limit)|\b(?:5-hour (?:third-party )?usage limit|Individual quota|Third-party quota|Usage limit|Quota limit) reached\b`)
	agyQuotaRe         = regexp.MustCompile(`(?i)quota[ _-](?:reached|exceeded|exhausted|(?:will )?reset)`)
	agyShortRateRe     = regexp.MustCompile(`(?i)\bper[ _-]?(?:sec(?:ond)?|min(?:ute)?)\b|\b[rt]p[ms]\b|每分钟|每秒`)
	agyRateRe          = regexp.MustCompile(`(?i)(?:resource_exhausted|model_capacity_exhausted|rate[ _-]?limit|too many requests|code 429|http 429)`)
	agyRetry429Re      = regexp.MustCompile(`(?i)\battempt\s+(\d+)\s+failed\b.*(?:resource_exhausted|resourceexhausted|model_capacity_exhausted|quota_exhausted|http 429|code 429)`)
	agyCreditsRe       = regexp.MustCompile(`(?i)ai credits balance is too low`)
	agyLicenseRe       = regexp.MustCompile(`(?i)(?:valid license of this product|\(#3501\))`)
	agyDisabledRe      = regexp.MustCompile(`(?i)(?:this service has been disabled in this account|valid license of this product|\(#3501\))`)
	agyVerifyRe        = regexp.MustCompile(`(?i)(?:please verify your account in your browser|verification required|verify your account to continue)`)
	agyEligibilityRe   = regexp.MustCompile(`(?i)(?:eligibility check failed|not eligible|unsupported (?:country|region)|does not support google tos|not currently available in your location)`)
	agyNetworkErrRe    = regexp.MustCompile(`(?i)\b(?:eof|timeout|timed out|deadline exceeded|no such host|connection (?:refused|reset)|network|proxy|tls|ssl|certificate)\b`)
	agyGlogLineRe      = regexp.MustCompile(`^\s*[IWEF]\d{4}\s+\d{2}:\d{2}:\d{2}\.\d+\s+\d+\s+[^\]]+\]`)
	agySafetyRe        = regexp.MustCompile(`(?i)blocked by content safety filters`)
	agyBusyRe          = regexp.MustCompile(`(?i)(?:our servers are experiencing high traffic right now|no capacity|overloaded|unavailable \(code 503\)|http 503)`)
	agyAuthRe          = regexp.MustCompile(`(?i)(?:authentication expired\.?\s*please log back in|unauthenticated|authentication failed|code 401|http 401)`)
	agyStatusLineRe    = regexp.MustCompile(`^([A-Z][A-Z0-9_]*)\s*\(code (\d{3})\):\s*(.*)$`)

	agyApprovalRe = regexp.MustCompile(`(?m)^[ \t>]*1\.\s+Yes\b[^\n]*\n(?:[^\n]*\n){0,8}?[ \t>]*\d+\.\s+No,\s*(?:deny|cancel)\b`)
	agyQuestionRe = regexp.MustCompile(`(?m)^[ \t]*Question \d+/\d+:`)
	agyTrustRe    = regexp.MustCompile(`Do you trust the contents of this project\?`)
	agyTrustOptRe = regexp.MustCompile(`^[ \t>]*(?:Yes, I trust this folder|No, exit)\b`)
	agySkipBackRe = regexp.MustCompile(`esc (?:Skip|Back)`)
	agyNavigateRe = regexp.MustCompile(`^\s*↑/↓ Navigate · `)
)

// stripAgyANSI strips ANSI CSI/OSC escape sequences and normalizes CR to LF.
func stripAgyANSI(raw string) string {
	clean := agyANSIRe.ReplaceAllString(raw, "")
	clean = strings.ReplaceAll(clean, "\r\n", "\n")
	return strings.ReplaceAll(clean, "\r", "\n")
}

// detectAgyPromptKind mirrors Magpie agy-tui's promptKind(screen), classifying
// interactive agy prompts ("trust", "approval", "question", "choice") so the
// worker can respond or fail fast instead of hanging until timeout.
func detectAgyPromptKind(rawScreen string) string {
	s := stripAgyANSI(rawScreen)
	if strings.Contains(s, readyMarker) {
		return ""
	}
	if agyApprovalRe.MatchString(s) {
		return "approval"
	}
	rawLines := strings.Split(s, "\n")
	var nonEmpty []string
	for _, l := range rawLines {
		if strings.TrimSpace(l) != "" {
			nonEmpty = append(nonEmpty, l)
		}
	}
	foot := nonEmpty
	if len(foot) > 4 {
		foot = foot[len(foot)-4:]
	}
	if agyQuestionRe.MatchString(s) {
		for _, l := range foot {
			if agySkipBackRe.MatchString(l) {
				return "question"
			}
		}
	}
	if agyTrustRe.MatchString(s) {
		for _, l := range foot {
			if agyTrustOptRe.MatchString(l) {
				return "trust"
			}
		}
	}
	if !strings.Contains(s, busyMarker) {
		return ""
	}
	for _, l := range foot {
		if agyNavigateRe.MatchString(l) && !strings.Contains(l, "tab Complete") {
			return "choice"
		}
	}
	return ""
}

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
	ended := false
	for _, l := range lines[warnIdx:] {
		if agyRuleLineRe.MatchString(l) || strings.Contains(l, readyMarker) {
			break
		}
		l = strings.TrimSpace(strings.TrimPrefix(l, "⎿"))
		if agyErrIDLineRe.MatchString(l) || agyRetriesRe.MatchString(l) {
			ended = true
			continue
		}
		if ended {
			return ""
		}
		if n := len(parts); n > 0 && strings.Contains(parts[n-1], "https://") && !strings.ContainsAny(l, " \t") {
			parts[n-1] += l
		} else {
			parts = append(parts, l)
		}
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
	said := agyExecutorRe.ReplaceAllString(strings.TrimSpace(strings.TrimPrefix(notice, "⚠")), "")
	if said == "" || agyMalformedStatus.MatchString(said) {
		return nil
	}
	switch {
	case agyLicenseRe.MatchString(said):
		return &agyScreenError{Status: http.StatusForbidden, ErrType: "permission_error", ErrCode: "agy_license_invalid", Message: said}
	case agyDisabledRe.MatchString(said):
		return &agyScreenError{Status: http.StatusForbidden, ErrType: "permission_error", ErrCode: "agy_account_disabled", Message: said}
	case agySafetyRe.MatchString(said):
		return &agyScreenError{Status: http.StatusBadRequest, ErrType: "invalid_request_error", ErrCode: "content_filter", Message: said}
	case agyCreditsRe.MatchString(said):
		return &agyScreenError{Status: http.StatusTooManyRequests, ErrType: "rate_limit_error", ErrCode: "agy_credits_low", Message: said}
	case (agyUsageLimitRe.MatchString(said) || agyQuotaRe.MatchString(said)) && !agyShortRateRe.MatchString(said):
		return &agyScreenError{
			Status:            http.StatusTooManyRequests,
			ErrType:           "rate_limit_error",
			ErrCode:           "agy_quota_reached",
			Message:           "Antigravity quota reached: " + said,
			RetryAfterSeconds: parseAgyResetSeconds(said),
		}
	case agyRateRe.MatchString(said) || agyQuotaRe.MatchString(said):
		// A generic 429 or model capacity error says nothing about remaining quota.
		return &agyScreenError{
			Status:            http.StatusTooManyRequests,
			ErrType:           "rate_limit_error",
			ErrCode:           "agy_rate_limited",
			Message:           said,
			RetryAfterSeconds: parseAgyResetSeconds(said),
		}
	case agyVerifyRe.MatchString(said):
		return &agyScreenError{Status: http.StatusForbidden, ErrType: "permission_error", ErrCode: "agy_verification_required", Message: said}
	case agyEligibilityRe.MatchString(said) && !agyNetworkErrRe.MatchString(said):
		return &agyScreenError{Status: http.StatusForbidden, ErrType: "permission_error", ErrCode: "agy_not_eligible", Message: said}
	case agyBusyRe.MatchString(said):
		return &agyScreenError{Status: http.StatusServiceUnavailable, ErrType: "overloaded_error", ErrCode: "agy_overloaded", Message: said}
	case agyAuthRe.MatchString(said):
		return &agyScreenError{Status: http.StatusUnauthorized, ErrType: "authentication_error", ErrCode: "agy_auth_failed", Message: said}
	default:
		if m := agyStatusLineRe.FindStringSubmatch(said); len(m) == 4 {
			code, _ := strconv.Atoi(m[2])
			if code == http.StatusUnauthorized {
				return &agyScreenError{Status: http.StatusUnauthorized, ErrType: "authentication_error", ErrCode: "agy_auth_failed", Message: said}
			}
			if code == http.StatusForbidden {
				return &agyScreenError{Status: http.StatusForbidden, ErrType: "permission_error", ErrCode: "agy_forbidden", Message: said}
			}
			status := code
			if status < 400 || status >= 600 {
				status = http.StatusBadGateway
			}
			errType := "api_error"
			switch {
			case status == http.StatusNotFound:
				errType = "not_found_error"
			case status == http.StatusRequestEntityTooLarge:
				errType = "request_too_large"
			case status == http.StatusServiceUnavailable || status == 529:
				errType = "overloaded_error"
			case status >= 400 && status < 500:
				errType = "invalid_request_error"
			}
			return &agyScreenError{Status: status, ErrType: errType, ErrCode: "agy_upstream_error", Message: said}
		}
		return nil
	}
}

func extractMatchingLine(clean string, re *regexp.Regexp, fallback string) string {
	for _, line := range strings.Split(clean, "\n") {
		t := strings.Join(strings.Fields(line), " ")
		if t != "" && re.MatchString(t) {
			if len(t) > 400 {
				return t[:400]
			}
			return t
		}
	}
	return summarizePTYOutput(fallback)
}

func stripAgyGlogDiagnostics(clean string) string {
	lines := strings.Split(clean, "\n")
	kept := make([]string, 0, len(lines))
	for _, line := range lines {
		if agyGlogLineRe.MatchString(line) {
			continue
		}
		kept = append(kept, line)
	}
	return strings.Join(kept, "\n")
}

// detectAgyStartupRefusal inspects agy's PTY screen or cli.log during startup (before `? for shortcuts`)
// so fatal 403/401 refusals such as #3501 license errors, region/eligibility refusals, or account
// verification prompts fail fast in seconds instead of hanging 90s until agy_start_timeout.
func detectAgyStartupRefusal(rawScreen string) *agyScreenError {
	if se := detectAgyScreenNotice(rawScreen); se != nil {
		return se
	}
	clean := stripAgyANSI(rawScreen)
	if clean == "" {
		return nil
	}
	collapsed := strings.Join(strings.Fields(clean), " ")
	switch {
	case agyLicenseRe.MatchString(collapsed):
		return &agyScreenError{Status: http.StatusForbidden, ErrType: "permission_error", ErrCode: "agy_license_invalid", Message: extractMatchingLine(clean, agyLicenseRe, rawScreen)}
	case agyDisabledRe.MatchString(collapsed):
		return &agyScreenError{Status: http.StatusForbidden, ErrType: "permission_error", ErrCode: "agy_account_disabled", Message: extractMatchingLine(clean, agyDisabledRe, rawScreen)}
	case agyVerifyRe.MatchString(collapsed):
		return &agyScreenError{Status: http.StatusForbidden, ErrType: "permission_error", ErrCode: "agy_verification_required", Message: extractMatchingLine(clean, agyVerifyRe, rawScreen)}
	case agyAuthRe.MatchString(collapsed):
		return &agyScreenError{Status: http.StatusUnauthorized, ErrType: "authentication_error", ErrCode: "agy_auth_failed", Message: extractMatchingLine(clean, agyAuthRe, rawScreen)}
	default:
		// Mirror Magpie agy-tui's agyRefusal: strip glog diagnostic lines before
		// classifying generic eligibility/region refusals, and ignore network errors.
		withoutDiag := stripAgyGlogDiagnostics(clean)
		withoutDiagCollapsed := strings.Join(strings.Fields(withoutDiag), " ")
		if agyEligibilityRe.MatchString(withoutDiagCollapsed) && !agyNetworkErrRe.MatchString(withoutDiagCollapsed) {
			return &agyScreenError{Status: http.StatusForbidden, ErrType: "permission_error", ErrCode: "agy_not_eligible", Message: extractMatchingLine(withoutDiag, agyEligibilityRe, rawScreen)}
		}
		return nil
	}
}

// detectAgyRetryRateLimit inspects newly appended cli.log lines from the current turn.
// agy's internal machine_generate loop retries HTTP 429 with exponential backoff for
// 140-160s before printing a terminal TUI notice, which causes upstream clients to
// cancel with 499. Once agy hits attempt >= 2 on a 429/ResourceExhausted (~5s), fail
// fast with 429 so the gateway can immediately cool down or fail over to another seat.
func detectAgyRetryRateLimit(logDelta string) *agyScreenError {
	if strings.TrimSpace(logDelta) == "" {
		return nil
	}
	for _, rawLine := range strings.Split(logDelta, "\n") {
		m := agyRetry429Re.FindStringSubmatch(rawLine)
		if len(m) < 2 {
			continue
		}
		attempt, err := strconv.Atoi(m[1])
		if err != nil || attempt < 2 {
			continue
		}
		line := strings.Join(strings.Fields(rawLine), " ")
		if idx := strings.Index(line, "] "); idx >= 0 && idx+2 < len(line) {
			line = strings.TrimSpace(line[idx+2:])
		}
		if len(line) > 400 {
			line = line[:400]
		}
		errCode := "agy_rate_limited"
		if agyQuotaRe.MatchString(line) && !agyShortRateRe.MatchString(line) {
			errCode = "agy_quota_reached"
		}
		return &agyScreenError{
			Status:            http.StatusTooManyRequests,
			ErrType:           "rate_limit_error",
			ErrCode:           errCode,
			Message:           line,
			RetryAfterSeconds: parseAgyResetSeconds(line),
		}
	}
	return nil
}

func (se *agyScreenError) accountRefused() bool {
	switch se.ErrCode {
	case "agy_license_invalid", "agy_account_disabled", "agy_verification_required", "agy_not_eligible":
		return se.Status == http.StatusForbidden
	default:
		return false
	}
}

func (se *agyScreenError) write(w http.ResponseWriter) {
	status := se.Status
	if status == 0 {
		status = http.StatusBadGateway
	}
	errType := se.ErrType
	if errType == "" {
		switch status {
		case http.StatusForbidden:
			errType = "permission_error"
		case http.StatusUnauthorized:
			errType = "authentication_error"
		case http.StatusTooManyRequests:
			errType = "rate_limit_error"
		case http.StatusBadRequest:
			errType = "invalid_request_error"
		default:
			errType = "api_error"
		}
	}
	if se.RetryAfterSeconds > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(se.RetryAfterSeconds))
	}
	if se.accountRefused() {
		w.Header().Set("X-Should-Retry", "false")
	}
	writeErr(w, status, errType, se.ErrCode, se.Message)
}
