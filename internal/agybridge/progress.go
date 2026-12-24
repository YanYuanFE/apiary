package agybridge

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

func agyDuration(name string, fallback time.Duration) time.Duration {
	if ms, err := strconv.ParseInt(os.Getenv(name), 10, 64); err == nil && ms > 0 && ms <= int64((1<<63-1)/time.Millisecond) {
		return time.Duration(ms) * time.Millisecond
	}
	return fallback
}

// agyExperimentsTimeout returns how long a turn waits for agy to refresh experiments
// after showing its prompt: 20s for tool/PDF turns (which fail 503 without them),
// 10s otherwise, overridable via AGY_TUI_EXPERIMENTS_MS (agy-tui 0.1.107).
func agyExperimentsTimeout(needsWorkspace bool) time.Duration {
	fallback := 10 * time.Second
	if needsWorkspace {
		fallback = 20 * time.Second
	}
	return agyDuration("AGY_TUI_EXPERIMENTS_MS", fallback)
}

const defaultAgyRetryTimeout = 20 * time.Second

// agyRetryTimeout returns how long agy may stay in an upstream retry countdown before
// first model output. AGY_TUI_RETRY_TIMEOUT_MS=0 disables early retry abort (agy-tui 0.1.109).
func agyRetryTimeout() time.Duration {
	raw := strings.TrimSpace(os.Getenv("AGY_TUI_RETRY_TIMEOUT_MS"))
	if raw == "" {
		return defaultAgyRetryTimeout
	}
	ms, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return defaultAgyRetryTimeout
	}
	if ms == 0 {
		return 0
	}
	if ms > 0 && ms <= int64((1<<63-1)/time.Millisecond) {
		return time.Duration(ms) * time.Millisecond
	}
	return defaultAgyRetryTimeout
}

func agyRetryRecover(retryDur time.Duration) time.Duration {
	half := retryDur / 2
	if half < 250*time.Millisecond {
		half = 250 * time.Millisecond
	}
	if half > 3*time.Second {
		half = 3 * time.Second
	}
	return half
}

type turnProgress struct {
	at, quiet                    time.Time
	bytes, pulsed, text, thought int
}

func (p *turnProgress) observe(step *LiveStep, now time.Time) bool {
	if step.PayloadBytes > p.bytes || len(step.Text) > p.text || len(step.Thinking) > p.thought {
		p.at = now
		p.bytes = max(step.PayloadBytes, p.bytes)
		p.text = max(len(step.Text), p.text)
		p.thought = max(len(step.Thinking), p.thought)
		return true
	}
	return false
}
func (p *turnProgress) timeout(cfg Config, now, drawnAt time.Time) *agyScreenError {
	limit, what, code := cfg.IdleTimeout, "progress", "agy_idle_timeout"
	since := p.at
	if p.text+p.thought > 0 {
		limit, what, code = cfg.StreamIdleTimeout, "stream progress", "agy_stream_idle_timeout"
		if drawnAt.After(since) {
			since = drawnAt
		}
	}
	if now.Sub(since) < limit {
		return nil
	}
	return &agyScreenError{Status: 504, ErrType: "api_error", ErrCode: code, Message: fmt.Sprintf("agy timed out waiting for %s after %s", what, limit)}
}

func (p *parkedAgyTurn) screen() string {
	if p.term != nil && p.term.screenMu != nil {
		return p.term.screen()
	}
	if p.screenMu == nil || p.screenBuf == nil {
		return ""
	}
	p.screenMu.Lock()
	defer p.screenMu.Unlock()
	return p.screenBuf.String()
}

// Take these cursors before sending any input, including a tool result.
// A previously visible warning or a previous step's 429 must stay behind it.
func (p *parkedAgyTurn) markStart(home string) {
	screen := p.screen()
	p.warningBefore = extractAgyWarningNotice(screen)
	p.warningTailBefore, _, _ = extractAgyWarningTail(screen)
	p.transcriptOffset = 0
	if info, err := os.Stat(transcriptFile(home, p.dbPath)); err == nil {
		p.transcriptOffset = info.Size()
	}
	p.transcriptSize = p.transcriptOffset
	p.transcriptUpdated = time.Time{}
	p.transcriptStat = time.Time{}
	if p.term != nil {
		p.term.clearRetrying()
		p.logOffsets = snapshotAgyLogOffsets(home, p.workDir, p.term.logsBefore)
	}
	p.lastLogRead = time.Time{}
	p.eligibility = eligibilityCheck{}
}

func retryLogPollInterval() time.Duration {
	d := agyDuration("AGY_TUI_RETRY_LOG_POLL_MS", time.Second)
	if d < 50*time.Millisecond {
		return 50 * time.Millisecond
	}
	return d
}

func (p *parkedAgyTurn) failure(home, screen string, ending bool) *agyScreenError {
	warning := extractAgyWarningNotice(screen)
	if warning != p.warningBefore {
		p.warningBefore = ""
	} else {
		warning = ""
	}
	var notice *agyScreenError
	if warning != "" {
		notice = detectAgyScreenNotice(screen)
	}
	pending := p.eligibility.pending(screen, notice, time.Now())
	if notice != nil && (!pending || ending) {
		return notice
	}

	// agy 1.6.0 unrecognized ⚠ notice carrying an Error ID: fall back to the turn log
	// to check whether it was caused by a quota/rate-limit error (agy-tui 0.1.90).
	var fallbackWarn, fallbackTail string
	if warning == "" {
		firstLine, tail, hasID := extractAgyWarningTail(screen)
		if firstLine != p.warningTailBefore {
			p.warningTailBefore = ""
			if hasID && firstLine != "" {
				fallbackWarn = firstLine
				fallbackTail = tail
			}
		}
	}

	if p.term == nil || (!ending && time.Since(p.lastLogRead) < retryLogPollInterval() && warning == "" && fallbackWarn == "") {
		return nil
	}
	p.lastLogRead = time.Now()
	logs := readAgyLogDelta(home, p.workDir, p.term.logsBefore, p.logOffsets)
	logTail := logs[max(0, len(logs)-16384):]
	if warn := firstNonEmpty(warning, fallbackWarn); warn != "" && agyLogQuotaRe.MatchString(logTail) {
		resetText := warn + "\n" + logs
		if fallbackTail != "" {
			resetText = fallbackTail + "\n" + logs
		}
		reset := parseAgyResetSeconds(resetText)
		if reset == 0 && isBareResourceExhausted(logTail) {
			return bareRateLimited("")
		}
		said := strings.TrimSpace(strings.TrimPrefix(warn, "⚠"))
		return &agyScreenError{
			Status:            429,
			ErrType:           "rate_limit_error",
			ErrCode:           "agy_quota_reached",
			Message:           agyQuotaWhy("Antigravity quota or rate limit reached: "+said, resetText),
			RetryAfterSeconds: reset,
		}
	}
	_, retrying := p.term.drawState()
	if se := detectAgyRetryRateLimit(logs, retrying); se != nil {
		return se
	}
	if se := detectAgyStartupRefusal(logs); se != nil && (ending || !pending && se.ErrCode != "agy_not_eligible") {
		return guardAgyAuthFailure(se, home, logs, "")
	}
	return nil
}

func turnTimeoutError() *agyScreenError {
	return &agyScreenError{Status: 504, ErrType: "api_error", ErrCode: "agy_turn_timeout", Message: "agy timed out waiting for an answer"}
}

func waitAgy(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// A terminal can stop repainting even after the planner committed its last
// answer. Read only the transcript appended since this request began.
func (p *parkedAgyTurn) transcriptAnswer(home, screen string, progress *turnProgress) string {
	if p.dbPath == "" {
		return ""
	}
	info, err := os.Stat(transcriptFile(home, p.dbPath))
	if err != nil || info.Size() <= p.transcriptOffset {
		return ""
	}
	now := time.Now()
	if info.Size() != p.transcriptSize || !info.ModTime().Equal(p.transcriptStat) {
		p.transcriptSize = info.Size()
		p.transcriptStat = info.ModTime()
		p.transcriptUpdated = now
		progress.at = now
		if p.term != nil {
			p.term.clearRetrying()
		}
	}
	ready := strings.Contains(screen, readyMarker) && !strings.Contains(screen, busyMarker)
	if !ready && now.Sub(p.transcriptUpdated) < agyDuration("AGY_TUI_STILL_MS", 10*time.Second) {
		return ""
	}
	row := lastPlanner(home, p.dbPath, p.transcriptOffset, true)
	if row == nil || len(row.Calls) != 0 || strings.TrimSpace(row.Content) == "" {
		return ""
	}
	if step, _ := p.currentReply(home); step != nil {
		if !step.Done {
			return ""
		}
		if step.Text != "" {
			return ""
		} // let the store also publish thinking and usage
	}
	if !ready {
		p.onCompleted = nil
	}
	return row.Content
}

// An MCP callback can arrive before either persistent store has published
// its planner step. Until the transcript catches up, a delayed DONE in
// SQLite may still be the message that requested the tool.
func (p *parkedAgyTurn) currentReply(home string) (*LiveStep, error) {
	if p.awaitPlanner {
		row := lastPlanner(home, p.dbPath, p.transcriptOffset, false)
		if row == nil || row.Index == nil {
			return nil, nil
		}
		if len(row.Calls) > 0 {
			p.stepBase = max(p.stepBase, *row.Index)
		} else {
			p.stepBase = max(p.stepBase, *row.Index-1)
		}
		p.awaitPlanner = false
	}
	return ReadLiveReplyWithCursors(p.dbPath, p.stepBase, p.genMetaBase)
}
