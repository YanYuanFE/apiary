package agybridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

// FetchUsage executes `agy usage --output-format json` inside homeDir (with browser launching
// blocked) and parses the multi-pool quota windows (Claude & GPT, Gemini, Gemini 4 Argon).
func FetchUsage(ctx context.Context, agyBin, homeDir string) (*provider.UsageReport, error) {
	return FetchUsageWithProxy(ctx, agyBin, homeDir, "")
}

// UsageRefusalError reports a deterministic 403/401 refusal discovered while polling `agy usage`
// (e.g. #3501 license missing, Google eligibility verification required, or auth expired).
type UsageRefusalError struct {
	Status  int
	ErrType string
	ErrCode string
	Message string
}

func (e *UsageRefusalError) Error() string { return e.Message }

// FetchUsageWithProxy is FetchUsage with an optional HTTP/SOCKS5 proxy URL applied to the agy subprocess.
func FetchUsageWithProxy(ctx context.Context, agyBin, homeDir, proxyURL string) (*provider.UsageReport, error) {
	return FetchUsageWithIdentity(ctx, agyBin, homeDir, proxyURL, DeviceIdentity{})
}

// FetchUsageWithIdentity is FetchUsageWithProxy bound to the account's persistent
// DeviceIdentity (bwrap machine-id/hostname + XDG/TZ/LANG).
func FetchUsageWithIdentity(ctx context.Context, agyBin, homeDir, proxyURL string, id DeviceIdentity) (*provider.UsageReport, error) {
	if strings.TrimSpace(agyBin) == "" {
		return nil, errors.New("agy binary not configured")
	}
	if signedOut(homeDir) {
		return nil, &UsageRefusalError{Status: 401, ErrType: "authentication_error", ErrCode: "agy_auth_failed", Message: "agy is signed out; sign in again"}
	}
	tmpDir, err := os.MkdirTemp("", "ws-u-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	// Block any browser launch attempt during headless usage reads.
	for _, name := range []string{"open", "xdg-open"} {
		_ = os.WriteFile(filepath.Join(tmpDir, name), []byte("#!/bin/sh\nexit 1\n"), 0o700)
	}

	// Ensure installation_id & XDG dirs exist before usageOnlyDir symlinks them.
	_, _ = EnsureDeviceIdentity(homeDir, id)

	logsBefore := snapshotAgyLogs(homeDir)
	runCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()

	env := AgyEnvWithIdentity(homeDir, os.Environ(), id)
	env = append(env,
		"PATH="+tmpDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"BROWSER="+filepath.Join(tmpDir, "open"),
	)
	if p := strings.TrimSpace(proxyURL); p != "" {
		env = append(env, "HTTP_PROXY="+p, "HTTPS_PROXY="+p, "ALL_PROXY="+p, "http_proxy="+p, "https_proxy="+p, "all_proxy="+p)
	}
	var stdout, stderr bytes.Buffer
	run := func(args ...string) error {
		stdout.Reset()
		stderr.Reset()
		cmd := agyCommand(runCtx, agyBin, homeDir, id, args...)
		cmd.Dir = tmpDir
		cmd.Env = env
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		return cmd.Run()
	}
	args := []string{"usage", "--output-format", "json"}
	var earlier string
	if dir := usageOnlyDir(homeDir, tmpDir, time.Now()); dir != "" {
		probeErr := run(append([]string{"--gemini_dir", dir}, args...)...)
		if runCtx.Err() != nil {
			return nil, runCtx.Err()
		}
		if report, err := ParseUsageJSON(stdout.Bytes()); probeErr == nil && err == nil && len(report.Windows) > 0 {
			return report, nil
		}
		earlier = stderr.String()
	}
	runErr := run(args...)
	rawOut := strings.TrimSpace(stdout.String())
	if rawOut == "" {
		if se := detectAgyStartupRefusal(stderr.String()); se != nil {
			se = guardAgyAuthFailure(se, homeDir, readAgyTurnLogs(homeDir, tmpDir, logsBefore), earlier+"\n"+stderr.String())
			return nil, &UsageRefusalError{Status: se.Status, ErrType: se.ErrType, ErrCode: se.ErrCode, Message: se.Message}
		}
		if se := detectAgyLogRefusal(homeDir, tmpDir, logsBefore); se != nil {
			return nil, &UsageRefusalError{Status: se.Status, ErrType: se.ErrType, ErrCode: se.ErrCode, Message: se.Message}
		}
		if runErr != nil {
			return nil, fmt.Errorf("agy usage failed: %w (%s)", runErr, strings.TrimSpace(stderr.String()))
		}
		return nil, errors.New("agy usage returned empty output")
	}
	if runErr != nil {
		return nil, fmt.Errorf("agy usage failed: %w", runErr)
	}
	return ParseUsageJSON([]byte(rawOut))
}

var (
	agyPoolModelsSuffixRe = regexp.MustCompile(`(?i)\s+models$`)
	agyPoolAndRe          = regexp.MustCompile(`(?i)\s+and\s+`)
	agy5hExactRe          = regexp.MustCompile(`(?i)^(?:5h|five[_ -]?hours?|five_hour|session)$`)
	agy5hLooseRe          = regexp.MustCompile(`(?i)(?:5h|five[ _-]hour|session)`)
	agy7dExactRe          = regexp.MustCompile(`(?i)^(?:weekly|week|7d|seven[_ -]?days?)$`)
	agy7dLooseRe          = regexp.MustCompile(`(?i)(?:weekly|week|7d)`)
)

type agyRawBucketRemaining struct {
	Case                   string   `json:"case"`
	Value                  *float64 `json:"value"`
	RemainingFraction      *float64 `json:"remainingFraction"`
	RemainingFractionSnake *float64 `json:"remaining_fraction"`
}

type agyRawBucket struct {
	BucketID               string                 `json:"bucketId"`
	BucketIDSnake          string                 `json:"bucket_id"`
	ID                     string                 `json:"id"`
	DisplayName            string                 `json:"displayName"`
	DisplayNameSnake       string                 `json:"display_name"`
	Name                   string                 `json:"name"`
	Window                 string                 `json:"window"`
	Disabled               bool                   `json:"disabled"`
	RemainingFraction      *float64               `json:"remainingFraction"`
	RemainingFractionSnake *float64               `json:"remaining_fraction"`
	Remaining              *agyRawBucketRemaining `json:"remaining"`
	ResetTime              any                    `json:"resetTime"`
	ResetTimeSnake         any                    `json:"reset_time"`
}

type agyRawGroup struct {
	DisplayName      string         `json:"displayName"`
	DisplayNameSnake string         `json:"display_name"`
	Name             string         `json:"name"`
	Buckets          []agyRawBucket `json:"buckets"`
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func parseAgyResetTime(val any) string {
	if val == nil {
		return ""
	}
	switch v := val.(type) {
	case string:
		s := strings.TrimSpace(v)
		if s == "" {
			return ""
		}
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t.UTC().Format(time.RFC3339)
		}
		if f, err := strconv.ParseFloat(s, 64); err == nil && f > 0 {
			return parseAgyResetUnix(f)
		}
	case float64:
		if v > 0 {
			return parseAgyResetUnix(v)
		}
	case json.Number:
		if f, err := v.Float64(); err == nil && f > 0 {
			return parseAgyResetUnix(f)
		}
	}
	return ""
}

func parseAgyResetUnix(n float64) string {
	if math.IsNaN(n) || math.IsInf(n, 0) || n <= 0 {
		return ""
	}
	ms := n
	if n < 1e11 {
		ms = n * 1000
	}
	if ms > 253402300799999 {
		return ""
	}
	return time.UnixMilli(int64(ms)).UTC().Format(time.RFC3339)
}

func agyBucketRemainingFraction(b agyRawBucket) (float64, bool) {
	candidates := []*float64{b.RemainingFraction, b.RemainingFractionSnake}
	if b.Remaining != nil {
		candidates = append(candidates, b.Remaining.RemainingFraction, b.Remaining.RemainingFractionSnake)
		if b.Remaining.Case == "remainingFraction" {
			candidates = append(candidates, b.Remaining.Value)
		}
	}
	for _, c := range candidates {
		if c != nil && !math.IsNaN(*c) && !math.IsInf(*c, 0) && *c >= 0 && *c <= 1 {
			return *c, true
		}
	}
	return 0, false
}

func agyBucketCadence(window, id, label string) (name string, key string, span int64) {
	win := strings.TrimSpace(window)
	combined := win
	if combined == "" {
		combined = strings.TrimSpace(id + " " + label)
	}
	if agy5hExactRe.MatchString(combined) || (win == "" && agy5hLooseRe.MatchString(combined)) {
		return "5 hours", "5h", 5 * 3600
	}
	if agy7dExactRe.MatchString(combined) || (win == "" && agy7dLooseRe.MatchString(combined)) {
		return "7 days", "7d", 7 * 24 * 3600
	}
	return firstNonEmpty(label, id, "Quota"), "7d", 0
}

// ParseUsageJSON parses `agy usage --output-format json`:
// - Official agy >= 1.5.22 format: {"status":"SUCCESS","command":{"name":"usage","data":{"groups":[...]}}}
// - Legacy / flat format: {"status":"SUCCESS","windows":[...]}
func ParseUsageJSON(raw []byte) (*provider.UsageReport, error) {
	var parsed struct {
		Status   string `json:"status"`
		Error    string `json:"error"`
		Response string `json:"response"`
		Command  *struct {
			Name string `json:"name"`
			Data struct {
				Groups []agyRawGroup `json:"groups"`
			} `json:"data"`
		} `json:"command"`
		Windows []struct {
			Name     string   `json:"name"`
			Model    string   `json:"model"`
			Family   string   `json:"family"`
			Pool     string   `json:"pool"`
			Models   []string `json:"models"`
			Used     *float64 `json:"used"`
			Span     int64    `json:"span"`
			ResetsAt string   `json:"resetsAt"`
			Aside    bool     `json:"aside"`
		} `json:"windows"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode agy usage json: %w", err)
	}
	if parsed.Status != "" && !strings.EqualFold(parsed.Status, "SUCCESS") {
		msg := firstNonEmpty(parsed.Error, parsed.Response)
		return nil, fmt.Errorf("agy usage status=%s: %s", parsed.Status, msg)
	}

	rep := &provider.UsageReport{
		UsageScope: "full",
		Windows:    make([]provider.UsageWindow, 0),
	}

	trackSummary := func(key string, used float64, resetsAt string) {
		if key == "5h" && used >= rep.Quota5hUsedPct {
			rep.Quota5hUsedPct = used
			if resetsAt != "" {
				rep.Reset5hAt = resetsAt
			}
		}
		if key == "7d" && used >= rep.Quota7dUsedPct {
			rep.Quota7dUsedPct = used
			if resetsAt != "" {
				rep.Reset7dAt = resetsAt
			}
		}
	}

	// Official `agy usage --output-format json` format: command.data.groups[].buckets[].
	if parsed.Command != nil {
		if parsed.Command.Name != "usage" || parsed.Status != "SUCCESS" {
			return nil, errors.New("not a successful agy usage report")
		}
		for _, g := range parsed.Command.Data.Groups {
			pool := firstNonEmpty(g.DisplayName, g.DisplayNameSnake, g.Name, "Quota")
			pool = agyPoolModelsSuffixRe.ReplaceAllString(pool, "")
			pool = agyPoolAndRe.ReplaceAllString(pool, " & ")
			pool = strings.TrimSpace(pool)
			for _, b := range g.Buckets {
				id := firstNonEmpty(b.BucketID, b.BucketIDSnake, b.ID)
				if id == "" || b.Disabled {
					continue
				}
				frac, ok := agyBucketRemainingFraction(b)
				if !ok {
					continue
				}
				used := math.Round((1-frac)*1e8) / 1e6
				if used < 0 {
					used = 0
				}
				if used > 100 {
					used = 100
				}
				label := firstNonEmpty(b.DisplayName, b.DisplayNameSnake, b.Name)
				periodName, key, span := agyBucketCadence(b.Window, id, label)
				resetsAt := parseAgyResetTime(b.ResetTime)
				if resetsAt == "" {
					resetsAt = parseAgyResetTime(b.ResetTimeSnake)
				}
				uw := provider.UsageWindow{
					Name:        pool + " · " + periodName,
					Key:         key,
					Pool:        pool,
					Utilization: used,
					SpanSeconds: span,
					ResetsAt:    resetsAt,
				}
				rep.Windows = append(rep.Windows, uw)
				trackSummary(key, used, resetsAt)
			}
		}
		if len(rep.Windows) == 0 {
			return nil, errors.New("agy usage has no measurable buckets")
		}
		return rep, nil
	}

	// Fallback: flat windows format.
	for _, w := range parsed.Windows {
		if w.Used == nil || *w.Used < 0 || *w.Used > 100 || firstNonEmpty(w.Pool, w.Name, w.Model, w.Family) == "" {
			continue
		}
		key := "7d"
		if w.Span > 0 && w.Span < 24*3600 {
			key = "5h"
		}
		uw := provider.UsageWindow{
			Name:        w.Name,
			Key:         key,
			Model:       w.Model,
			Family:      w.Family,
			Pool:        w.Pool,
			Models:      w.Models,
			Utilization: *w.Used,
			SpanSeconds: w.Span,
			ResetsAt:    w.ResetsAt,
		}
		rep.Windows = append(rep.Windows, uw)
		trackSummary(key, *w.Used, w.ResetsAt)
	}
	if len(rep.Windows) == 0 {
		return nil, errors.New("agy usage has no measurable windows")
	}
	return rep, nil
}

// Quota reads need the sign-in, never a second backend scanning live conversations.
// Leave renewal in the account directory so an atomic token replacement persists.
func usageOnlyDir(home, work string, now time.Time) string {
	raw, err := readToken(home)
	if err != nil {
		return ""
	}
	cred, err := parseCredential(raw)
	if err != nil || cred.Token == nil {
		return ""
	}
	expiry, err := time.Parse(time.RFC3339Nano, cred.Token.Expiry)
	if err != nil || expiry.Sub(now) < 15*time.Minute {
		return ""
	}
	dir := filepath.Join(work, "usage")
	if os.MkdirAll(filepath.Join(dir, "antigravity-cli"), 0700) != nil {
		return ""
	}
	base, err := filepath.Abs(filepath.Join(home, ".gemini"))
	if err != nil {
		return ""
	}
	for _, name := range []string{"config", "antigravity-cli/antigravity-oauth-token", "antigravity-cli/antigravity-oauth-token-unified", "antigravity-cli/antigravity-oauth-token-unified-session", "antigravity-cli/settings.json", "antigravity-cli/installation_id", "antigravity-cli/jetski_state.pbtxt"} {
		src := filepath.Join(base, name)
		if _, err := os.Stat(src); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil || os.Symlink(src, filepath.Join(dir, name)) != nil {
			return ""
		}
	}
	return dir
}

// Only a confirmed quota notice can supply a missing pool reset.
func QuotaReport(model, code string, secs int) *provider.UsageReport {
	if code != "agy_quota_reached" || secs <= 0 {
		return nil
	}
	pool := provider.ModelPool(provider.ProviderAgy, model)
	if pool == "" {
		return nil
	}
	until := time.Now().UTC().Add(time.Duration(min(secs, 7*24*3600)) * time.Second)
	return &provider.UsageReport{UsageScope: "partial", Windows: []provider.UsageWindow{{Name: pool, Pool: pool, Utilization: 100, ResetsAt: until.Format(time.RFC3339)}}}
}
