package claudebridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
)

// UsageWindow describes one normalized rate-limit window reported by `claude -p /usage`.
type UsageWindow struct {
	Name        string  `json:"name"`
	Key         string  `json:"key"`
	Model       string  `json:"model,omitempty"`
	Utilization float64 `json:"utilization"`
	ResetsAt    string  `json:"resets_at,omitempty"`
}

// UsageReport is returned by `GET /_internal/usage` inside a Hive Pod and `GET /api/v1/hives/{id}/usage`.
type UsageReport struct {
	UsageScope     string        `json:"usage_scope"` // "full" | "inference_only" | "no_limits"
	Quota5hUsedPct float64       `json:"quota_5h_used_pct"`
	Quota7dUsedPct float64       `json:"quota_7d_used_pct"`
	Reset5hAt      string        `json:"reset_5h_at,omitempty"`
	Reset7dAt      string        `json:"reset_7d_at,omitempty"`
	HasCredits     bool          `json:"has_credits,omitempty"`
	CreditsBalance string        `json:"credits_balance,omitempty"`
	Windows        []UsageWindow `json:"windows"`
}

var (
	usageLineRe       = regexp.MustCompile(`^Current (session|week(?: \(([^)]+)\))?):\s*([0-9.]+)% used(?:\s*·\s*resets (.+))?$`)
	usageExtraLineRe  = regexp.MustCompile(`^Extra usage: ([0-9.]+) / ([0-9.]+) ([A-Za-z]{3}) spent$`)
	usageCountsRe     = regexp.MustCompile(`(?: · )?Last [0-9]+[a-z]+ · [0-9][0-9,]* requests? · [0-9][0-9,]* sessions?`)
	usageNotYourLimRe = regexp.MustCompile(`(?i)\(not your usage limit\)`)
	usageDeniedRe     = regexp.MustCompile(`(?i)^(?:(?:http(?: status)?|error|status)[: ]+)?(401|403)\b|not (logged|signed) in|signed out|sign-in (has )?expired|unauthorized|forbidden|authentication (failed|required)|invalid (access )?token`)
	usageLimitRe      = regexp.MustCompile(`(?i)(session|usage) limit|hit your limit`)
	usageOveragesRe   = regexp.MustCompile(`(?i)using your overages`)
)

const (
	claudeNoLimitsLine = "Usage report: no meters on this plan"
	claudeNoWindowLine = "No usage window has started"
	claudeResetSlack   = 2 * time.Hour
)

func readConfigDirSetupToken(cfgDir string) string {
	if strings.TrimSpace(cfgDir) == "" {
		return ""
	}
	// If a full .credentials.json is present, OAuth sign-in takes precedence.
	if _, err := os.Stat(filepath.Join(cfgDir, ".credentials.json")); err == nil {
		return ""
	}
	if b, err := os.ReadFile(filepath.Join(cfgDir, ".setup_token")); err == nil {
		if tok := strings.TrimSpace(string(b)); strings.HasPrefix(tok, "sk-ant-oat") {
			return tok
		}
	}
	if b, err := os.ReadFile(filepath.Join(cfgDir, "settings.json")); err == nil {
		var parsed struct {
			Env map[string]string `json:"env"`
		}
		if json.Unmarshal(b, &parsed) == nil && parsed.Env != nil {
			if tok := strings.TrimSpace(parsed.Env["CLAUDE_CODE_OAUTH_TOKEN"]); strings.HasPrefix(tok, "sk-ant-oat") {
				return tok
			}
		}
	}
	return ""
}

func isUsageBasedOrg(cfgDir string) bool {
	if strings.TrimSpace(cfgDir) == "" {
		return false
	}
	b, err := os.ReadFile(filepath.Join(cfgDir, ".claude.json"))
	if err != nil {
		return false
	}
	var p struct {
		Account *struct {
			SeatTier    string `json:"seatTier"`
			BillingType string `json:"billingType"`
		} `json:"oauthAccount"`
	}
	if json.Unmarshal(b, &p) != nil || p.Account == nil {
		return false
	}
	return p.Account.SeatTier == "enterprise_usage_based" || p.Account.BillingType == "usage_based"
}

func (h *WorkerHandler) handleUsage(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	cfgDir := claudeConfigDirFromEnv()
	if readConfigDirSetupToken(cfgDir) != "" {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(UsageReport{
			UsageScope: "inference_only",
			Windows:    []UsageWindow{},
		})
		return
	}

	claudeBin := h.resolveClaudeBin()
	if claudeBin == "" {
		writeWorkerErr(w, http.StatusServiceUnavailable, "api_error", "claude_binary_missing", "official claude binary not staged in /runtimes/claude")
		return
	}

	runCtx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
	defer cancel()

	releaseProc, err := h.tuiPool.AcquireProcessSlot(runCtx, 5*time.Second)
	if err != nil {
		writeWorkerErr(w, http.StatusServiceUnavailable, "api_error", "hive_room_full", err.Error())
		return
	}
	defer releaseProc()

	cwd, err := os.MkdirTemp("", "apiary-usage-*")
	if err != nil {
		writeWorkerErr(w, http.StatusInternalServerError, "api_error", "tempdir_error", err.Error())
		return
	}
	defer os.RemoveAll(cwd)

	args := []string{
		"--tools", "",
		"--strict-mcp-config",
		"--setting-sources", "",
		"--dangerously-skip-permissions",
		"--no-session-persistence",
		"--output-format", "json",
		"--verbose",
		"-p", "/usage",
	}
	cmd := exec.CommandContext(runCtx, claudeBin, args...)
	cmd.Dir = cwd
	cmd.Env = cleanTUIEnv()

	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	runErr := cmd.Run()

	combined := strings.TrimSpace(outBuf.String())
	if combined == "" {
		combined = strings.TrimSpace(errBuf.String())
	} else if es := strings.TrimSpace(errBuf.String()); es != "" {
		combined = combined + "\n" + es
	}

	rep, statusCode, perr := ParseClaudeCLIUsageOutput(combined, time.Now())
	if perr != nil {
		if statusCode == http.StatusServiceUnavailable && isUsageBasedOrg(cfgDir) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(UsageReport{
				UsageScope: "no_limits",
				Windows:    []UsageWindow{},
			})
			return
		}
		if runErr != nil && statusCode == 0 {
			statusCode = inferUpstreamStatusFromText(combined)
		}
		if statusCode < 400 {
			statusCode = http.StatusBadGateway
		}
		writeWorkerErr(w, statusCode, "api_error", "usage_error", perr.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rep)
}

// ParseClaudeCLIUsageOutput parses raw `claude -p /usage` output (both `--output-format json --verbose`
// and plain text) into a structured UsageReport.
func ParseClaudeCLIUsageOutput(raw string, now time.Time) (*UsageReport, int, error) {
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "[") || strings.HasPrefix(trimmed, "{") {
		if rep, code, err, handled := parseClaudeUsageJSON([]byte(trimmed), now); handled {
			return rep, code, err
		}
	}
	clean := strings.TrimSpace(ansiEscapeRe.ReplaceAllString(raw, ""))
	if strings.HasPrefix(clean, "{") {
		var direct UsageReport
		if json.Unmarshal([]byte(clean), &direct) == nil && (direct.UsageScope != "" || len(direct.Windows) > 0) {
			if direct.UsageScope == "" {
				direct.UsageScope = "full"
			}
			if direct.Windows == nil {
				direct.Windows = []UsageWindow{}
			}
			return &direct, http.StatusOK, nil
		}
	}

	lines := strings.Split(clean, "\n")
	var limitMessage string
	for _, line := range lines {
		withoutCounts := usageCountsRe.ReplaceAllString(line, "")
		withoutBenign := strings.TrimSpace(usageNotYourLimRe.ReplaceAllString(withoutCounts, ""))
		if usageDeniedRe.MatchString(withoutBenign) {
			trimmed := strings.TrimSpace(line)
			low := strings.ToLower(trimmed)
			code := http.StatusBadGateway
			switch {
			case strings.Contains(low, "401") || strings.Contains(low, "unauthorized") || strings.Contains(low, "not logged in") || strings.Contains(low, "not signed in") || strings.Contains(low, "signed out") || strings.Contains(low, "expired") || strings.Contains(low, "invalid"):
				code = http.StatusUnauthorized
			case strings.Contains(low, "403") || strings.Contains(low, "forbidden"):
				code = http.StatusForbidden
			}
			return nil, code, errors.New("claude /usage refused: " + clipUsageText(trimmed, 180))
		}
		if usageLimitRe.MatchString(withoutBenign) {
			limitMessage = withoutBenign
		}
	}

	const weekSpan = 7 * 24 * time.Hour
	var (
		windows  []UsageWindow
		q5h, q7d float64
		r5h, r7d string
		has7dAll bool
	)

	for _, line := range lines {
		m := usageLineRe.FindStringSubmatch(strings.TrimSpace(line))
		if m == nil {
			continue
		}
		used, err := strconv.ParseFloat(m[3], 64)
		if err != nil {
			continue
		}
		win := UsageWindow{
			Name:        "5 hours",
			Key:         "five_hour",
			Utilization: used,
		}
		span := 5 * time.Hour
		if m[1] != "session" {
			span = weekSpan
			scope := strings.TrimSpace(m[2])
			if s, ok := strings.CutSuffix(strings.ToLower(scope), " only"); ok && s != "" {
				scope = strings.TrimSpace(scope[:len(s)])
			}
			if scope == "" || strings.EqualFold(scope, "all models") {
				win.Name = "7 days"
				win.Key = "seven_day"
			} else {
				win.Name = "7 days · " + scope
				lowScope := strings.ToLower(scope)
				switch {
				case strings.Contains(lowScope, "sonnet"):
					win.Key = "seven_day_sonnet"
					win.Model = "sonnet"
				case strings.Contains(lowScope, "opus"):
					win.Key = "seven_day_opus"
					win.Model = "opus"
				case strings.Contains(lowScope, "haiku"):
					win.Key = "seven_day_haiku"
					win.Model = "haiku"
				case strings.Contains(lowScope, "fable") || strings.Contains(lowScope, "overage"):
					win.Key = "seven_day_fable"
					win.Model = "fable"
				default:
					win.Key = "seven_day_" + strings.ReplaceAll(lowScope, " ", "_")
					win.Model = lowScope
				}
			}
		}
		if slices.ContainsFunc(windows, func(x UsageWindow) bool { return x.Key == win.Key }) {
			continue
		}
		if t, ok := parseClaudeResetTimestamp(m[4], now, span); ok && !t.IsZero() {
			win.ResetsAt = t.UTC().Format(time.RFC3339)
		}
		switch win.Key {
		case "five_hour":
			q5h = win.Utilization
			r5h = win.ResetsAt
		case "seven_day":
			q7d = win.Utilization
			r7d = win.ResetsAt
			has7dAll = true
		default:
			if !has7dAll && strings.HasPrefix(win.Key, "seven_day_") && win.Utilization > q7d {
				q7d = win.Utilization
				r7d = win.ResetsAt
			}
		}
		windows = append(windows, win)
	}

	if slices.ContainsFunc(lines, usageOveragesRe.MatchString) {
		var latestReset string
		for _, w := range windows {
			if w.Utilization >= 100 && w.ResetsAt != "" && w.ResetsAt > latestReset {
				latestReset = w.ResetsAt
			}
		}
		windows = append(windows, UsageWindow{
			Name:        "Extra usage",
			Key:         "extra_usage",
			Utilization: 100,
			ResetsAt:    latestReset,
		})
	}

	for _, line := range lines {
		if m := usageExtraLineRe.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			spent, err1 := strconv.ParseFloat(m[1], 64)
			limit, err2 := strconv.ParseFloat(m[2], 64)
			if err1 == nil && err2 == nil && limit > 0 {
				windows = append(windows, UsageWindow{
					Name:        "Usage credits",
					Key:         "usage_credits",
					Utilization: math.Min(100, spent/limit*100),
				})
				break
			}
		}
	}

	if len(windows) == 0 {
		if limitMessage != "" {
			return nil, http.StatusTooManyRequests, errors.New("claude /usage refused: " + clipUsageText(limitMessage, 180))
		}
		if slices.ContainsFunc(lines, func(l string) bool { return strings.TrimSpace(l) == claudeNoLimitsLine }) {
			return &UsageReport{
				UsageScope: "no_limits",
				Windows:    []UsageWindow{},
			}, http.StatusOK, nil
		}
		if clean == claudeNoWindowLine {
			return &UsageReport{
				UsageScope: "full",
				Windows:    []UsageWindow{},
			}, http.StatusOK, nil
		}
		if clean == "" || slices.ContainsFunc(lines, func(l string) bool {
			return strings.TrimSuffix(strings.TrimSpace(l), ".") == "You are currently using your subscription to power your Claude Code usage"
		}) {
			return nil, http.StatusServiceUnavailable, errors.New("claude /usage temporarily unavailable")
		}
		var said []string
		for _, l := range lines {
			l = strings.TrimSpace(usageCountsRe.ReplaceAllString(l, ""))
			if l != "" {
				said = append(said, l)
			}
		}
		return nil, http.StatusBadGateway, fmt.Errorf("claude /usage showed no usage figures: %s", clipUsageText(strings.Join(said, " · "), 300))
	}

	return &UsageReport{
		UsageScope:     "full",
		Quota5hUsedPct: q5h,
		Quota7dUsedPct: q7d,
		Reset5hAt:      r5h,
		Reset7dAt:      r7d,
		Windows:        windows,
	}, http.StatusOK, nil
}

func clipUsageText(s string, limit int) string {
	r := []rune(s)
	if len(r) > limit {
		return string(r[:limit]) + "…"
	}
	return s
}

func parseClaudeResetTimestamp(s string, now time.Time, span time.Duration) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t, true
	}
	loc := time.UTC
	if time.Local != nil {
		loc = time.Local
	}
	if i := strings.LastIndex(s, "("); i >= 0 && strings.HasSuffix(s, ")") {
		if l, err := time.LoadLocation(s[i+1 : len(s)-1]); err == nil {
			loc = l
		}
		s = strings.TrimSpace(s[:i])
	}
	s = strings.ReplaceAll(strings.ReplaceAll(s, "AM", "am"), "PM", "pm")
	ref := now.In(loc)
	latest := ref.Add(span + claudeResetSlack)

	for _, layout := range []string{
		"Jan 2 at 3:04pm", "Jan 2 at 3pm", "Jan 2, 2006 at 3:04pm", "Jan 2, 2006 at 3pm",
		"Jan 2, 3:04pm", "Jan 2, 3pm", "Jan 2, 2006, 3:04pm", "Jan 2, 2006, 3pm",
	} {
		t, err := time.ParseInLocation(layout, s, loc)
		if err != nil {
			continue
		}
		if t.Year() != 0 {
			return t, true
		}
		var past time.Time
		for y := ref.Year() - 1; y <= ref.Year()+1; y++ {
			d := time.Date(y, t.Month(), t.Day(), t.Hour(), t.Minute(), 0, 0, loc)
			if r, ok := nextZoneReading(d, ref, ref.Add(-24*time.Hour)); ok && !r.After(latest) {
				return r, true
			}
			if d.Before(ref) {
				past = d
			}
		}
		return past, !past.IsZero()
	}

	for _, layout := range []string{"3:04pm", "3pm"} {
		c, err := time.ParseInLocation(layout, s, loc)
		if err != nil {
			continue
		}
		for d := 0; d <= 2; d++ {
			t := time.Date(ref.Year(), ref.Month(), ref.Day()+d, c.Hour(), c.Minute(), 0, 0, loc)
			if t.Hour() != c.Hour() || t.Minute() != c.Minute() {
				continue
			}
			if r, ok := nextZoneReading(t, ref, ref); ok {
				if !r.After(latest) {
					return r, true
				}
				break
			}
		}
		for d := 0; d >= -2; d-- {
			t := time.Date(ref.Year(), ref.Month(), ref.Day()+d, c.Hour(), c.Minute(), 0, 0, loc)
			if t.Hour() == c.Hour() && t.Minute() == c.Minute() && t.Before(ref) {
				return t, true
			}
		}
		return time.Time{}, false
	}
	return time.Time{}, false
}

func nextZoneReading(t, ref, lim time.Time) (time.Time, bool) {
	first, last := t, t
	start, end := t.ZoneBounds()
	_, off := t.Zone()
	if !start.IsZero() {
		_, prev := start.Add(-time.Second).Zone()
		if e := t.Add(time.Duration(off-prev) * time.Second); prev > off && e.Before(start) {
			first = e
		}
	}
	if !end.IsZero() {
		_, next := end.Zone()
		if l := t.Add(time.Duration(off-next) * time.Second); next < off && !l.Before(end) {
			last = l
		}
	}
	for _, from := range []time.Time{ref, lim} {
		for _, r := range []time.Time{first, last} {
			if !r.Before(from) {
				return r, true
			}
		}
	}
	return time.Time{}, false
}

// parseClaudeUsageJSON parses `claude -p /usage --output-format json --verbose` output
// (aligning with Magpie claude_warmup.go:255-315), supporting Claude Code 2.1.x's nested
// usage_report.rate_limits.{limits[], extra_usage} schema as well as legacy flat fields.
func parseClaudeUsageJSON(raw []byte, now time.Time) (*UsageReport, int, error, bool) {
	type jsonWin struct {
		Utilization float64 `json:"utilization"`
		ResetsAt    string  `json:"resets_at"`
	}
	type extraUsage struct {
		IsEnabled    bool     `json:"is_enabled"`
		UsedCredits  *float64 `json:"used_credits"`
		MonthlyLimit *float64 `json:"monthly_limit"`
		Currency     string   `json:"currency"`
	}
	type limitRow struct {
		Kind     string   `json:"kind"`
		Percent  *float64 `json:"percent"`
		ResetsAt *string  `json:"resets_at"`
		Scope    *struct {
			Model *struct {
				DisplayName string `json:"display_name"`
			} `json:"model"`
		} `json:"scope"`
	}
	type rateLimitsObj struct {
		Limits     json.RawMessage `json:"limits"`
		ExtraUsage *extraUsage     `json:"extra_usage"`
	}
	type usageReportObj struct {
		RateLimits              *rateLimitsObj `json:"rate_limits"`
		NoLimits                bool           `json:"no_limits"`
		FiveHour                *jsonWin       `json:"five_hour"`
		SevenDay                *jsonWin       `json:"seven_day"`
		SevenDaySonnet          *jsonWin       `json:"seven_day_sonnet"`
		SevenDayOpus            *jsonWin       `json:"seven_day_opus"`
		SevenDayHaiku           *jsonWin       `json:"seven_day_haiku"`
		SevenDayOverageIncluded *jsonWin       `json:"seven_day_overage_included"`
		ExtraUsage              *extraUsage    `json:"extra_usage"`
	}
	type cliEvent struct {
		Type        string          `json:"type"`
		Result      string          `json:"result"`
		IsError     bool            `json:"is_error"`
		UsageReport *usageReportObj `json:"usage_report"`
	}

	var events []cliEvent
	if bytes.HasPrefix(bytes.TrimSpace(raw), []byte("[")) {
		if err := json.Unmarshal(raw, &events); err != nil {
			return nil, 0, nil, false
		}
	} else {
		var single cliEvent
		if err := json.Unmarshal(raw, &single); err != nil {
			return nil, 0, nil, false
		}
		events = []cliEvent{single}
	}

	var ur *usageReportObj
	var resultText string
	var isErr bool
	for i := range events {
		if events[i].UsageReport != nil {
			ur = events[i].UsageReport
		}
		if s := strings.TrimSpace(events[i].Result); s != "" {
			resultText = s
			isErr = events[i].IsError
		}
	}

	applyExtra := func(rep *UsageReport, ex *extraUsage) {
		if ex == nil || !ex.IsEnabled || ex.MonthlyLimit == nil || *ex.MonthlyLimit <= 0 {
			return
		}
		used := 0.0
		if ex.UsedCredits != nil {
			used = *ex.UsedCredits
		}
		limit := *ex.MonthlyLimit
		// Claude Code reports cents on flat legacy or currency units/cents depending on version;
		// both spent/limit ratio and remaining > 0 work identically in either unit.
		pct := math.Min(100, math.Max(0, used/limit*100))
		rep.Windows = append(rep.Windows, UsageWindow{
			Name:        "Usage credits",
			Key:         "usage_credits",
			Utilization: pct,
		})
		if rem := limit - used; rem > 0 {
			rep.HasCredits = true
			if limit >= 100 && strings.TrimSpace(ex.Currency) == "" {
				// Legacy cents format (e.g. 5000 = $50.00)
				rep.CreditsBalance = fmt.Sprintf("%.2f", rem/100.0)
			} else {
				rep.CreditsBalance = fmt.Sprintf("%.2f", rem)
			}
		}
	}

	if ur != nil {
		// 1. Real Claude Code 2.1.x schema: usage_report.rate_limits.{limits[], extra_usage}
		if ur.RateLimits != nil {
			rep := &UsageReport{UsageScope: "full", Windows: []UsageWindow{}}
			var rows []limitRow
			parsedRows := json.Unmarshal(ur.RateLimits.Limits, &rows) == nil && rows != nil
			if parsedRows && len(rows) == 0 {
				rep.UsageScope = "no_limits"
			}
			for _, row := range rows {
				if row.Percent == nil {
					continue
				}
				pct := math.Max(0, math.Min(100, *row.Percent))
				resetsAt := ""
				if row.ResetsAt != nil {
					resetsAt = strings.TrimSpace(*row.ResetsAt)
				}
				var win UsageWindow
				switch strings.ToLower(strings.TrimSpace(row.Kind)) {
				case "session":
					win = UsageWindow{Name: "5 hours", Key: "five_hour", Utilization: pct, ResetsAt: resetsAt}
					rep.Quota5hUsedPct = pct
					rep.Reset5hAt = resetsAt
				case "weekly_all":
					win = UsageWindow{Name: "7 days", Key: "seven_day", Utilization: pct, ResetsAt: resetsAt}
					rep.Quota7dUsedPct = pct
					rep.Reset7dAt = resetsAt
				case "weekly_scoped":
					disp := ""
					if row.Scope != nil && row.Scope.Model != nil {
						disp = strings.TrimSpace(row.Scope.Model.DisplayName)
					}
					low := strings.ToLower(disp)
					key, model := "seven_day_scoped", low
					switch {
					case strings.Contains(low, "sonnet"):
						key, model = "seven_day_sonnet", "sonnet"
					case strings.Contains(low, "opus"):
						key, model = "seven_day_opus", "opus"
					case strings.Contains(low, "haiku"):
						key, model = "seven_day_haiku", "haiku"
					case strings.Contains(low, "fable") || strings.Contains(low, "overage"):
						key, model = "seven_day_fable", "fable"
					}
					name := "7 days"
					if disp != "" {
						name = "7 days · " + disp
					}
					win = UsageWindow{Name: name, Key: key, Model: model, Utilization: pct, ResetsAt: resetsAt}
				default:
					continue
				}
				rep.Windows = append(rep.Windows, win)
			}
			applyExtra(rep, ur.RateLimits.ExtraUsage)
			if parsedRows || len(rep.Windows) > 0 || rep.HasCredits {
				return rep, http.StatusOK, nil, true
			}
		}

		// 2. Legacy flat usage_report fallback
		if ur.NoLimits {
			return &UsageReport{UsageScope: "no_limits", Windows: []UsageWindow{}}, http.StatusOK, nil, true
		}
		rep := &UsageReport{UsageScope: "full", Windows: []UsageWindow{}}
		addWin := func(key, name, model string, w *jsonWin) {
			if w == nil {
				return
			}
			uw := UsageWindow{
				Name:        name,
				Key:         key,
				Model:       model,
				Utilization: math.Max(0, math.Min(100, w.Utilization)),
				ResetsAt:    strings.TrimSpace(w.ResetsAt),
			}
			rep.Windows = append(rep.Windows, uw)
			switch key {
			case "five_hour":
				rep.Quota5hUsedPct = uw.Utilization
				rep.Reset5hAt = uw.ResetsAt
			case "seven_day":
				rep.Quota7dUsedPct = uw.Utilization
				rep.Reset7dAt = uw.ResetsAt
			}
		}
		addWin("five_hour", "5 hours", "", ur.FiveHour)
		addWin("seven_day", "7 days", "", ur.SevenDay)
		addWin("seven_day_sonnet", "7 days · Sonnet", "sonnet", ur.SevenDaySonnet)
		addWin("seven_day_opus", "7 days · Opus", "opus", ur.SevenDayOpus)
		addWin("seven_day_haiku", "7 days · Haiku", "haiku", ur.SevenDayHaiku)
		addWin("seven_day_fable", "7 days · Fable", "fable", ur.SevenDayOverageIncluded)
		applyExtra(rep, ur.ExtraUsage)
		if len(rep.Windows) > 0 || rep.HasCredits {
			return rep, http.StatusOK, nil, true
		}
	}

	if resultText != "" {
		if isErr {
			code := inferUpstreamStatusFromText(resultText)
			return nil, code, errors.New(clipUsageText(resultText, 200)), true
		}
		if !strings.HasPrefix(strings.TrimSpace(resultText), "{") && !strings.HasPrefix(strings.TrimSpace(resultText), "[") {
			rep, code, err := ParseClaudeCLIUsageOutput(resultText, now)
			return rep, code, err, true
		}
	}
	return nil, 0, nil, false
}
