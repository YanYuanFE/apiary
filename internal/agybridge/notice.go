package agybridge

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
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
	agyRuleLineRe      = regexp.MustCompile(`^\s*[─━]{3,}`)
	agyLinkLineRe      = regexp.MustCompile(`^[A-Z][A-Za-z0-9 ]{0,40}: https://\S+$`)
	agyLinkLabelRe     = regexp.MustCompile(`^[A-Z][A-Za-z0-9 ]{0,40}:$`)
	agyLinkURLRe       = regexp.MustCompile(`^https://\S+$`)
	agyErrIDLineRe     = regexp.MustCompile(`^Error ID: [\w-]+$`)
	agyRetriesRe       = regexp.MustCompile(`^Output retries exhausted after \d+ attempts?\.?$`)
	agyResetRelRe      = regexp.MustCompile(`(?i)\b(?:Resets in|reset after)\s+((?:(?:\d+(?:\.\d+)?)(?:ms|[dhms]))+)`)
	agyResetPartRe     = regexp.MustCompile(`(?i)(\d+(?:\.\d+)?)(ms|[dhms])`)
	agyResetAbsRe      = regexp.MustCompile(`(?i)\bResets (?:(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]* (\d{1,2})(?:,\s*(\d{4}))? |(today|tomorrow) )?(?:at )?(\d{1,2}):(\d{2})(?:\s*(AM|PM))?`)
	agyMalformedStatus = regexp.MustCompile(`\(code \d{4,}\)`)
	agyUsageLimitRe    = regexp.MustCompile(`(?i)^(?:\d+-(?:hour|day|week|month)\s+(?:[a-z-]+\s+){0,3}usage limit|(?:(?:weekly|daily)\s+)?(?:third-party\s+)?(?:usage|quota) limit) reached\b`)
	agyPlanBannerRe    = regexp.MustCompile(`(?i)\bYou(?:(?:'ve| have) reached your (?:[A-Za-z0-9.+_-]+ ){0,6}(?:quota|usage) limit|r (?:[A-Za-z0-9.+_-]+ ){0,6}(?:quota|usage) limit has been reached)\b`)
	agyExecutorRe      = regexp.MustCompile(`(?i)^agent executor error:\s*(?:generating and executing:\s*)?`)
	agyLogQuotaRe      = regexp.MustCompile(`(?i)(?:RESOURCE_EXHAUSTED|QUOTA_EXHAUSTED|MODEL_CAPACITY_EXHAUSTED)[^\n]*(?:code 429|exhausted your capacity|quota will reset|usage limit)|\b(?:5-hour (?:third-party )?usage limit|Individual quota|Third-party quota|Usage limit|Quota limit) reached\b|\bYou(?:(?:'ve| have) reached your (?:[A-Za-z0-9.+_-]+ ){0,6}(?:quota|usage) limit|r (?:[A-Za-z0-9.+_-]+ ){0,6}(?:quota|usage) limit has been reached)\b`)
	agyBareResourceRe  = regexp.MustCompile(`(?i)\bRESOURCE_EXHAUSTED\b`)
	agyBareCode429Re   = regexp.MustCompile(`(?i)\bcode 429\b`)
	agyHardQuotaTypeRe = regexp.MustCompile(`(?i)\b(?:QUOTA_EXHAUSTED|MODEL_CAPACITY_EXHAUSTED)\b`)
	agyExhaustedCapRe  = regexp.MustCompile(`(?i)\bexhausted\s+your\s+capacity\b`)
	agyExplicitQuotaRe = regexp.MustCompile(`(?i)\b(?:Individual|Third-party)\s+quota\b|\b(?:usage|quota)\s+limit\s+reached\b|\bswitch to gemini models\b`)
	agyQuotaRe         = regexp.MustCompile(`(?i)quota[ _-](?:reached|exceeded|exhausted|(?:will )?reset)|exhausted your capacity`)
	agyShortRateRe     = regexp.MustCompile(`(?i)\bper[ _-]?(?:sec(?:ond)?|min(?:ute)?)\b|\b[rt]p[ms]\b|每分钟|每秒`)
	agyRateRe          = regexp.MustCompile(`(?i)(?:resource_exhausted|model_capacity_exhausted|rate[ _-]?limit|too many requests|code 429|http 429)`)
	agyRetryAttemptRe  = regexp.MustCompile(`(?i)\]\s*(?:Run|CallWithRetry): attempt (\d+) failed \((.+)\), retrying in\b`)
	agyRetry429Re      = regexp.MustCompile(`(?i)\battempt\s+(\d+)\s+failed\b.*(?:resource_exhausted|resourceexhausted|model_capacity_exhausted|quota_exhausted|http 429|code 429)`)
	agyQuotaDetailRe   = regexp.MustCompile(`(?i)QUOTA_EXHAUSTED|RESOURCE_EXHAUSTED|MODEL_CAPACITY_EXHAUSTED|\bcode 429\b|\bhttp 429\b`)
	agyThirdPartyHasRe = regexp.MustCompile(`(?i)\bthird-party quota reached\b`)
	agyThirdPartyCueRe = regexp.MustCompile(`(?i)\b(?:5-hour third-party usage limit|third-party quota|switch to gemini models)\b`)
	agyIndividualCueRe = regexp.MustCompile(`(?i)\bindividual quota reached\b`)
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
	agyAuthExpiredRe   = regexp.MustCompile(`(?i)authentication expired\.?\s*please log back in`)
	agyStartupAuthRe   = regexp.MustCompile(`(?i)(?:\bunauthenticated\s*\(code 401\)|^\s*(?:[EWF]\d{4}\s+\d{2}:\d{2}:\d{2}\.\d+\s+\d+\s+[^\]]+\]\s*|Error:\s*).*(?:\bunauthenticated\b|authentication failed|\bcode 401\b|\bhttp 401\b))`)
	agyStatusLineRe    = regexp.MustCompile(`^([A-Z][A-Z0-9_]*)\s*\(code (\d{3})\):\s*(.*)$`)

	agyApprovalRe = regexp.MustCompile(`(?m)^[ \t>]*1\.\s+Yes\b[^\n]*\n(?:[^\n]*\n){0,8}?[ \t>]*\d+\.\s+No,\s*(?:deny|cancel)\b`)
	agyQuestionRe = regexp.MustCompile(`(?m)^[ \t]*Question \d+/\d+:`)
	agyTrustRe    = regexp.MustCompile(`Do you trust the contents of this project\?`)
	agyTrustOptRe = regexp.MustCompile(`^[ \t>]*(?:Yes, I trust this folder|No, exit)\b`)
	agySkipBackRe = regexp.MustCompile(`esc (?:Skip|Back)`)
	agyNavigateRe = regexp.MustCompile(`^\s*↑/↓ Navigate · `)

	// Silent model fallback / unresolved model flag detection (agy-tui 0.1.100 & 0.1.111).
	agyModelUnrecognizedRe   = regexp.MustCompile(`⎿ model (\S+) is not recognized as a known model or custom model in settings\. Using "([^"]+)" instead`)
	agyModelUnavailableRe    = regexp.MustCompile(`(?m)^[IWEF]\d{4} [\d:.]+ +\d+ [^\]]*\] ((?:Static|Inherited) model (.+?) is unavailable; falling back to default model ([^\n]+))`)
	agyModelFlagUnresolvedRe = regexp.MustCompile(`(?m)^[IWEF]\d{4} [\d:.]+ +\d+ [^\]]*\] (Failed to resolve model flag (\S+?):[^\n]*)`)
	agyModelSettledRe        = regexp.MustCompile(`(?m)^[IWEF]\d{4} [\d:.]+ +\d+ [^\]]*\] Propagating selected model override to backend: label="([^"\n]+)"`)
	agyModelFetchFailedRe    = regexp.MustCompile(`(?m)^[IWEF]\d{4} [\d:.]+ +\d+ [^\]]*\] [^\n]*loadCodeAssist[^\n]*`)
	agyModelNetFailRe        = regexp.MustCompile(`(?i)(EOF|connection reset|connection refused|i/o timeout|deadline exceeded|no such host|TLS handshake|UNAVAILABLE|50[234]\b)`)
	agyModelWordRe           = regexp.MustCompile(`[a-z0-9.]+`)
	agyModelDashVerRe        = regexp.MustCompile(`(\d)-(\d)`)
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

var agyMonthMap = map[string]time.Month{
	"jan": time.January, "feb": time.February, "mar": time.March,
	"apr": time.April, "may": time.May, "jun": time.June,
	"jul": time.July, "aug": time.August, "sep": time.September,
	"oct": time.October, "nov": time.November, "dec": time.December,
}

// parseAgyResetSeconds parses relative durations ("Resets in 152h20m17s", "reset after 1d2h30m")
// and agy 1.6.0 absolute local-clock reset timestamps ("Resets Dec 20 at 4:34 AM.",
// "Resets tomorrow at 10:00 AM.", "Resets 4:26 AM."), matching Magpie agy-tui 0.1.93 resetSeconds.
func parseAgyResetSeconds(text string) int {
	return parseAgyResetSecondsAt(text, time.Now())
}

func parseAgyResetSecondsAt(text string, now time.Time) int {
	if m := agyResetRelRe.FindStringSubmatch(text); len(m) == 2 {
		var total float64
		for _, p := range agyResetPartRe.FindAllStringSubmatch(m[1], -1) {
			if len(p) != 3 {
				continue
			}
			v, err := strconv.ParseFloat(p[1], 64)
			if err != nil {
				continue
			}
			switch strings.ToLower(p[2]) {
			case "ms":
				// Ignore milliseconds so "500ms" never parses as 500 minutes.
			case "d":
				total += v * 86400
			case "h":
				total += v * 3600
			case "m":
				total += v * 60
			case "s":
				total += v
			}
		}
		if total > 0 {
			return int(math.Ceil(total))
		}
	}

	if m := agyResetAbsRe.FindStringSubmatch(text); len(m) == 8 {
		monStr, dayStr, yearStr, relDay, hourStr, minStr, ampm := m[1], m[2], m[3], m[4], m[5], m[6], m[7]
		hour, err1 := strconv.Atoi(hourStr)
		minute, err2 := strconv.Atoi(minStr)
		if err1 != nil || err2 != nil || minute < 0 || minute > 59 {
			return 0
		}
		if ampm != "" {
			if hour < 1 || hour > 12 {
				return 0
			}
			if strings.EqualFold(ampm, "PM") && hour < 12 {
				hour += 12
			} else if strings.EqualFold(ampm, "AM") && hour == 12 {
				hour = 0
			}
		} else if hour < 0 || hour > 23 {
			return 0
		}

		loc := now.Location()
		var target time.Time
		if monStr != "" {
			mon, ok := agyMonthMap[strings.ToLower(monStr[:3])]
			day, err := strconv.Atoi(dayStr)
			if !ok || err != nil || day < 1 || day > 31 {
				return 0
			}
			year := now.Year()
			explicitYear := false
			if yearStr != "" {
				if y, err := strconv.Atoi(yearStr); err == nil {
					year = y
					explicitYear = true
				}
			}
			target = time.Date(year, mon, day, hour, minute, 0, 0, loc)
			if target.Month() != mon || target.Day() != day {
				return 0
			}
			if !explicitYear && !target.After(now) {
				target = time.Date(year+1, mon, day, hour, minute, 0, 0, loc)
			}
		} else {
			dayOffset := 0
			if strings.EqualFold(relDay, "tomorrow") {
				dayOffset = 1
			}
			target = time.Date(now.Year(), now.Month(), now.Day()+dayOffset, hour, minute, 0, 0, loc)
			if relDay == "" && !target.After(now) {
				target = target.AddDate(0, 0, 1)
			}
		}
		secs := int(math.Ceil(target.Sub(now).Seconds()))
		if secs > 0 && secs <= 366*86400 {
			return secs
		}
	}
	return 0
}

// agyQuotaWhy appends Magpie's pool/model scope cue so downstream Magpie relays rest only the
// affected pool or model rather than the whole account (matching agy-tui 0.1.92/0.1.93 thirdPartyWhy).
func agyQuotaWhy(why, notice string) string {
	if agyThirdPartyHasRe.MatchString(why) {
		return why
	}
	text := why + "\n" + notice
	hasThirdParty := strings.Contains(strings.ToLower(text), "third-party")
	if agyIndividualCueRe.MatchString(text) && !hasThirdParty {
		return why
	}
	if agyThirdPartyCueRe.MatchString(text) {
		return why + " (third-party quota reached)"
	}
	if agyPlanBannerRe.MatchString(text) {
		return why + " (individual quota reached)"
	}
	return why
}

func agyWarningLines(rawScreen string) ([]string, int) {
	clean := stripAgyANSI(rawScreen)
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
	return lines, warnIdx
}

func extractAgyWarningNotice(rawScreen string) string {
	lines, warnIdx := agyWarningLines(rawScreen)
	if warnIdx < 0 {
		return ""
	}
	// First join two-line links ("Upgrade to AI Ultra:\nhttps://...") and wrapped URL continuations.
	merged := make([]string, 0, len(lines)-warnIdx)
	linking := false
	for _, raw := range lines[warnIdx:] {
		if agyRuleLineRe.MatchString(raw) || strings.Contains(raw, readyMarker) {
			break
		}
		l := strings.TrimSpace(strings.TrimPrefix(raw, "⎿"))
		if l == "" {
			continue
		}
		if linking && !strings.ContainsAny(l, " \t") {
			merged[len(merged)-1] += l
			continue
		}
		if len(merged) > 0 && agyLinkLabelRe.MatchString(merged[len(merged)-1]) && agyLinkURLRe.MatchString(l) {
			merged[len(merged)-1] += " " + l
			linking = true
			continue
		}
		linking = agyLinkLineRe.MatchString(l) || agyLinkURLRe.MatchString(l)
		merged = append(merged, l)
	}

	var parts []string
	ended := false
	for _, l := range merged {
		if agyLinkLineRe.MatchString(l) || agyErrIDLineRe.MatchString(l) || agyRetriesRe.MatchString(l) {
			ended = true
			continue
		}
		if ended {
			return ""
		}
		parts = append(parts, l)
	}
	joined := strings.Join(parts, " ")
	return strings.Join(strings.Fields(joined), " ")
}

// extractAgyWarningTail returns the raw lines from the last ⚠ warning through the next rule/prompt,
// along with whether an "Error ID: ..." footer is present (matching agy-tui 0.1.90 hasNoticeID).
func extractAgyWarningTail(rawScreen string) (firstLine string, tail string, hasErrorID bool) {
	lines, warnIdx := agyWarningLines(rawScreen)
	if warnIdx < 0 {
		return "", "", false
	}
	var collected []string
	for _, raw := range lines[warnIdx:] {
		if agyRuleLineRe.MatchString(raw) || strings.Contains(raw, readyMarker) {
			break
		}
		l := strings.TrimSpace(strings.TrimPrefix(raw, "⎿"))
		if l == "" {
			continue
		}
		if agyErrIDLineRe.MatchString(l) {
			hasErrorID = true
		}
		collected = append(collected, l)
	}
	if len(collected) == 0 {
		return "", "", false
	}
	return collected[0], strings.Join(collected, "\n"), hasErrorID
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
	case (agyUsageLimitRe.MatchString(said) || agyPlanBannerRe.MatchString(said) || agyQuotaRe.MatchString(said)) && !agyShortRateRe.MatchString(said):
		return &agyScreenError{
			Status:            http.StatusTooManyRequests,
			ErrType:           "rate_limit_error",
			ErrCode:           "agy_quota_reached",
			Message:           agyQuotaWhy("Antigravity quota reached: "+said, said),
			RetryAfterSeconds: parseAgyResetSeconds(said),
		}
	case agyRateRe.MatchString(said) || agyQuotaRe.MatchString(said):
		// A bare RESOURCE_EXHAUSTED / code 429 with no reset duration avoids "quota" wording
		// so downstream treats it as a short rate-limit backoff rather than quota exhaustion (agy-tui 0.1.109).
		reset := parseAgyResetSeconds(said)
		if reset == 0 && isBareResourceExhausted(said) {
			return bareRateLimited("")
		}
		// A generic 429 or model capacity error says nothing about remaining quota.
		return &agyScreenError{
			Status:            http.StatusTooManyRequests,
			ErrType:           "rate_limit_error",
			ErrCode:           "agy_rate_limited",
			Message:           said,
			RetryAfterSeconds: reset,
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

func matchAgyLine(clean string, re *regexp.Regexp) string {
	for _, line := range strings.Split(clean, "\n") {
		t := strings.Join(strings.Fields(line), " ")
		if t != "" && re.MatchString(t) {
			if len(t) > 400 {
				return t[:400]
			}
			return t
		}
	}
	return ""
}

func extractMatchingLine(clean string, re *regexp.Regexp, fallback string) string {
	if line := matchAgyLine(clean, re); line != "" {
		return line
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
	case agyAuthExpiredRe.MatchString(collapsed):
		return &agyScreenError{Status: http.StatusUnauthorized, ErrType: "authentication_error", ErrCode: "agy_auth_failed", Message: extractMatchingLine(clean, agyAuthExpiredRe, rawScreen)}
	default:
		if line := matchAgyLine(clean, agyStartupAuthRe); line != "" {
			return &agyScreenError{Status: http.StatusUnauthorized, ErrType: "authentication_error", ErrCode: "agy_auth_failed", Message: line}
		}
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
// agy's internal machine_generate loop retries HTTP 429 with exponential backoff for up to 9
// attempts before printing a terminal TUI notice. As soon as attempt 1 logs a 429/quota retry
// (or a quota line appears while the screen shows a retry countdown), fail fast with 429 so
// the gateway can immediately cool down the affected pool or fail over to another seat
// (matching Magpie agy-tui 0.1.87 retryQuotaFailure).
func detectAgyRetryRateLimit(logDelta string, retrying bool) *agyScreenError {
	if strings.TrimSpace(logDelta) == "" {
		return nil
	}
	var lastDetail string
	for _, rawLine := range strings.Split(logDelta, "\n") {
		if m := agyRetryAttemptRe.FindStringSubmatch(rawLine); len(m) == 3 {
			detail := strings.TrimSpace(m[2])
			if agyQuotaDetailRe.MatchString(detail) {
				lastDetail = detail
				continue
			}
		}
		if agyRetry429Re.MatchString(rawLine) {
			line := strings.Join(strings.Fields(rawLine), " ")
			if idx := strings.Index(line, "] "); idx >= 0 && idx+2 < len(line) {
				line = strings.TrimSpace(line[idx+2:])
			}
			lastDetail = line
		}
	}
	if lastDetail == "" && retrying {
		for _, rawLine := range strings.Split(logDelta, "\n") {
			if agyLogQuotaRe.MatchString(rawLine) {
				line := strings.TrimSpace(agyGlogLineRe.ReplaceAllString(rawLine, ""))
				line = strings.Join(strings.Fields(line), " ")
				if line != "" {
					lastDetail = line
				}
			}
		}
	}
	if lastDetail == "" {
		return nil
	}
	if len(lastDetail) > 1000 {
		lastDetail = lastDetail[:1000]
	}
	reset := parseAgyResetSeconds(lastDetail)
	if reset == 0 && isBareResourceExhausted(lastDetail) {
		return bareRateLimited("")
	}
	errCode := "agy_rate_limited"
	if (agyQuotaRe.MatchString(lastDetail) || agyUsageLimitRe.MatchString(lastDetail) || agyPlanBannerRe.MatchString(lastDetail)) && !agyShortRateRe.MatchString(lastDetail) {
		errCode = "agy_quota_reached"
	}
	return &agyScreenError{
		Status:            http.StatusTooManyRequests,
		ErrType:           "rate_limit_error",
		ErrCode:           errCode,
		Message:           agyQuotaWhy(lastDetail, lastDetail),
		RetryAfterSeconds: reset,
	}
}

// bareRateLimited builds a 429 for a bare RESOURCE_EXHAUSTED refusal with no reset duration.
// Its wording intentionally avoids "quota" / "limit reached" so downstream classifies it as a
// short rate-limit backoff rather than quota exhaustion (agy-tui 0.1.109).
func bareRateLimited(safeNote string) *agyScreenError {
	msg := "Antigravity rate limited (RESOURCE_EXHAUSTED, no reset given)"
	if safeNote != "" {
		msg += " (" + safeNote + ")"
	}
	return &agyScreenError{
		Status:  http.StatusTooManyRequests,
		ErrType: "rate_limit_error",
		ErrCode: "agy_rate_limited",
		Message: msg,
	}
}

func isBareResourceExhausted(text string) bool {
	return (agyBareResourceRe.MatchString(text) || agyBareCode429Re.MatchString(text)) &&
		!agyHardQuotaTypeRe.MatchString(text) &&
		!agyExhaustedCapRe.MatchString(text) &&
		!agyExplicitQuotaRe.MatchString(text) &&
		!agyPlanBannerRe.MatchString(text)
}

// detectAgyRetryAbortFailure classifies a turn aborted after agy stayed stuck in an upstream
// retry countdown before first output (agy-tui 0.1.109 retryAbortFailure).
func detectAgyRetryAbortFailure(rawScreen, stepLog string, secs int) *agyScreenError {
	recent := stepLog[max(0, len(stepLog)-16384):]
	notice := extractAgyWarningNotice(rawScreen)
	signalText := recent
	if strings.HasPrefix(notice, "⚠") {
		signalText = notice + "\n" + recent
	}
	if agyLogQuotaRe.MatchString(recent) || agyQuotaDetailRe.MatchString(signalText) {
		reset := parseAgyResetSeconds(signalText)
		if reset > 0 {
			return &agyScreenError{
				Status:            http.StatusTooManyRequests,
				ErrType:           "rate_limit_error",
				ErrCode:           "agy_quota_reached",
				Message:           agyQuotaWhy(fmt.Sprintf("Antigravity quota or rate limit reached (aborted upstream retry after %ds)", secs), signalText),
				RetryAfterSeconds: reset,
			}
		}
		if isBareResourceExhausted(signalText) {
			return bareRateLimited(fmt.Sprintf("aborted upstream retry after %ds", secs))
		}
		errCode := "agy_rate_limited"
		if (agyQuotaRe.MatchString(signalText) || agyUsageLimitRe.MatchString(signalText) || agyPlanBannerRe.MatchString(signalText)) && !agyShortRateRe.MatchString(signalText) {
			errCode = "agy_quota_reached"
		}
		return &agyScreenError{
			Status:  http.StatusTooManyRequests,
			ErrType: "rate_limit_error",
			ErrCode: errCode,
			Message: agyQuotaWhy(fmt.Sprintf("Antigravity quota or rate limit reached (aborted upstream retry after %ds)", secs), signalText),
		}
	}
	msg := fmt.Sprintf("Antigravity upstream unavailable (aborted retry after %ds)", secs)
	if tail := summarizePTYOutput(rawScreen); tail != "" {
		msg += ": " + tail
	}
	return &agyScreenError{
		Status:  http.StatusServiceUnavailable,
		ErrType: "overloaded_error",
		ErrCode: "agy_retry_aborted",
		Message: msg,
	}
}

type agyModelSwap struct {
	Asked     string
	Used      string
	Said      string
	Transient bool
}

func sameAgyModelName(a, b string) bool {
	return strings.EqualFold(strings.Join(strings.Fields(a), " "), strings.Join(strings.Fields(b), " "))
}

// namesAgyModel reports whether agy's backend label (e.g. "Gemini Neon (High)") can refer
// to the requested model ID when the account's model list isn't cached (agy-tui 0.1.111).
func namesAgyModel(label, id string) bool {
	lowID := strings.ToLower(id)
	// Replace digit-digit dashes (e.g. "5-5" -> "5.5") repeatedly for multi-segment versions.
	dottedID := lowID
	for {
		next := agyModelDashVerRe.ReplaceAllString(dottedID, "$1.$2")
		if next == dottedID {
			break
		}
		dottedID = next
	}
	own := make(map[string]bool)
	for _, w := range agyModelWordRe.FindAllString(lowID, -1) {
		own[w] = true
	}
	for _, w := range agyModelWordRe.FindAllString(dottedID, -1) {
		own[w] = true
	}
	said := agyModelWordRe.FindAllString(strings.ToLower(label), -1)
	if len(said) == 0 {
		return false
	}
	for _, w := range said {
		if !own[w] {
			return false
		}
	}
	return true
}

func agyModelFetchFailed(logText string) bool {
	for _, line := range agyModelFetchFailedRe.FindAllString(logText, -1) {
		if agyModelNetFailRe.MatchString(line) {
			return true
		}
	}
	return false
}

// detectAgyModelSwap checks agy's startup screen and turn log for silent model fallback
// or unresolved --model flags (agy-tui 0.1.100 & 0.1.111 modelSwapOf).
func detectAgyModelSwap(rawScreen, logText, name string, listed bool) *agyModelSwap {
	if rawScreen != "" {
		collapsed := strings.Join(strings.Fields(stripAgyANSI(rawScreen)), " ")
		if m := agyModelUnrecognizedRe.FindStringSubmatch(collapsed); len(m) == 3 {
			return &agyModelSwap{
				Asked: strings.TrimSpace(m[1]),
				Used:  strings.TrimSpace(m[2]),
				Said:  strings.TrimSpace(strings.TrimPrefix(m[0], "⎿")),
			}
		}
	}
	if logText == "" {
		return nil
	}
	var matchIdx []int
	var isFlag bool
	if loc := agyModelUnavailableRe.FindStringSubmatchIndex(logText); loc != nil {
		matchIdx = loc
	} else if loc := agyModelFlagUnresolvedRe.FindStringSubmatchIndex(logText); loc != nil {
		matchIdx = loc
		isFlag = true
	}
	if matchIdx == nil {
		return nil
	}
	said := strings.TrimSpace(logText[matchIdx[2]:matchIdx[3]])
	asked := strings.TrimSpace(logText[matchIdx[4]:matchIdx[5]])
	used := ""
	if !isFlag && len(matchIdx) >= 8 && matchIdx[6] >= 0 {
		used = strings.TrimSpace(logText[matchIdx[6]:matchIdx[7]])
	}
	settled := ""
	if matches := agyModelSettledRe.FindAllStringSubmatch(logText[matchIdx[0]:], -1); len(matches) > 0 {
		settled = strings.TrimSpace(matches[len(matches)-1][1])
	}
	if settled != "" {
		if (name != "" && sameAgyModelName(settled, name)) || (name == "" && namesAgyModel(settled, asked)) {
			return nil
		}
	}
	if isFlag && settled == "" && (listed || agyModelFetchFailed(logText)) {
		return &agyModelSwap{
			Asked:     asked,
			Used:      "",
			Said:      said,
			Transient: true,
		}
	}
	if used == "" {
		used = settled
	}
	return &agyModelSwap{
		Asked: asked,
		Used:  used,
		Said:  said,
	}
}

func agyModelUnservedErr(model, why string) *agyScreenError {
	return &agyScreenError{
		Status:  http.StatusBadRequest,
		ErrType: "invalid_request_error",
		ErrCode: "agy_model_unserved",
		Message: fmt.Sprintf("agy-tui: model %s is not available to this agy account: %s", model, why),
	}
}

func agyModelFailure(model string, swap *agyModelSwap) (*agyScreenError, bool) {
	if swap == nil {
		return nil, false
	}
	settling := swap.Used == ""
	if swap.Transient {
		return &agyScreenError{
			Status:  http.StatusServiceUnavailable,
			ErrType: "api_error",
			ErrCode: "agy_model_unresolved",
			Message: fmt.Sprintf("agy-tui: model %s could not be resolved by agy: %s; retry shortly.", model, swap.Said),
		}, settling
	}
	instead := "its default model"
	if swap.Used != "" {
		instead = fmt.Sprintf("%q", swap.Used)
	}
	return agyModelUnservedErr(model, fmt.Sprintf("agy runs %s instead (agy: %s)", instead, swap.Said)), settling
}

func unlistedAgyModel(agyModel string, rawModels []provider.ModelOption) string {
	if agyModel == "" || len(rawModels) == 0 {
		return ""
	}
	for _, m := range rawModels {
		if m.ID == agyModel {
			return ""
		}
	}
	return "this account's models (agy models) don't include it; fetch the account's models again if that has changed"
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
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	errObj := map[string]any{
		"type":    errType,
		"code":    se.ErrCode,
		"message": se.Message,
	}
	if se.RetryAfterSeconds > 0 {
		errObj["resets_in_seconds"] = se.RetryAfterSeconds
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"error": errObj})
}
