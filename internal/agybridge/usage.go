package agybridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

// FetchUsage executes `agy usage --output-format json` inside homeDir (with browser launching
// blocked) and parses the multi-pool quota windows (Claude & GPT, Gemini, Gemini 4 Argon).
func FetchUsage(ctx context.Context, agyBin, homeDir string) (*provider.UsageReport, error) {
	if strings.TrimSpace(agyBin) == "" {
		return nil, errors.New("agy binary not configured")
	}
	tmpDir, err := os.MkdirTemp("", "apiary-agy-usage-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	// Block any browser launch attempt during headless usage reads.
	for _, name := range []string{"open", "xdg-open"} {
		_ = os.WriteFile(filepath.Join(tmpDir, name), []byte("#!/bin/sh\nexit 1\n"), 0o700)
	}

	runCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()

	cmd := exec.CommandContext(runCtx, agyBin, "usage", "--output-format", "json")
	cmd.Dir = tmpDir
	env := AgyEnv(homeDir, os.Environ())
	env = append(env,
		"PATH="+tmpDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"BROWSER="+filepath.Join(tmpDir, "open"),
	)
	cmd.Env = env

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	runErr := cmd.Run()

	rawOut := strings.TrimSpace(stdout.String())
	if rawOut == "" {
		if runErr != nil {
			return nil, fmt.Errorf("agy usage failed: %w (%s)", runErr, strings.TrimSpace(stderr.String()))
		}
		return nil, errors.New("agy usage returned empty output")
	}
	return ParseUsageJSON([]byte(rawOut))
}

// ParseUsageJSON parses `agy usage --output-format json` (both raw windows and wrapped status=SUCCESS).
func ParseUsageJSON(raw []byte) (*provider.UsageReport, error) {
	var parsed struct {
		Status  string `json:"status"`
		Error   string `json:"error"`
		Windows []struct {
			Name     string   `json:"name"`
			Model    string   `json:"model"`
			Family   string   `json:"family"`
			Pool     string   `json:"pool"`
			Models   []string `json:"models"`
			Used     float64  `json:"used"`
			Span     int64    `json:"span"`
			ResetsAt string   `json:"resetsAt"`
			Aside    bool     `json:"aside"`
		} `json:"windows"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode agy usage json: %w", err)
	}
	if parsed.Status != "" && !strings.EqualFold(parsed.Status, "SUCCESS") {
		return nil, fmt.Errorf("agy usage status=%s: %s", parsed.Status, parsed.Error)
	}

	rep := &provider.UsageReport{
		UsageScope: "full",
		Windows:    make([]provider.UsageWindow, 0, len(parsed.Windows)),
	}
	for _, w := range parsed.Windows {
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
			Utilization: w.Used,
			SpanSeconds: w.Span,
			ResetsAt:    w.ResetsAt,
		}
		rep.Windows = append(rep.Windows, uw)
		// Track worst-case top-level 5h/7d for quick overview cards while keeping per-pool windows intact.
		if key == "5h" && w.Used >= rep.Quota5hUsedPct {
			rep.Quota5hUsedPct = w.Used
			if w.ResetsAt != "" {
				rep.Reset5hAt = w.ResetsAt
			}
		}
		if key == "7d" && w.Used >= rep.Quota7dUsedPct {
			rep.Quota7dUsedPct = w.Used
			if w.ResetsAt != "" {
				rep.Reset7dAt = w.ResetsAt
			}
		}
	}
	return rep, nil
}

// ResolveAgyModel maps a requested model + optional reasoning_effort into agy's model flag
// (aligning with opencode-agy-tui-auth's efforts.mjs: default high when effort omitted).
func ResolveAgyModel(model, effort string) string {
	m := strings.TrimSpace(model)
	if m == "" {
		m = "claude-sonnet-5-5"
	}
	// If caller already specified an explicit variant suffix, keep it.
	low := strings.ToLower(m)
	for _, suf := range []string{"-low", "-medium", "-high", "-xhigh"} {
		if strings.HasSuffix(low, suf) {
			return m
		}
	}
	eff := strings.ToLower(strings.TrimSpace(effort))
	if eff == "" {
		eff = "high"
	}
	switch eff {
	case "minimal":
		eff = "low"
	case "max":
		eff = "high"
	}
	if strings.Contains(low, "gpt-oss") {
		return m + "-medium"
	}
	if eff == "xhigh" && !strings.Contains(low, "hydrogen") {
		eff = "high"
	}
	return m + "-" + eff
}
