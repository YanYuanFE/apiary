package agybridge

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/hinshun/vt10x"
)

const eligibilityGrace = 8 * time.Second

var (
	agySpinnerPrefixRe   = regexp.MustCompile(`^[⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏⣾⣽⣻⢿⡿⣟⣯⣷]\s`)
	agyRetryingSpinnerRe = regexp.MustCompile(`(?i)^[⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏⣾⣽⣻⢿⡿⣟⣯⣷]\s+.*\bretrying in (?:\d+(?:\.\d+)?(?:h|ms|m|s|µs|us|ns))+`)
	agyTipLineRe         = regexp.MustCompile(`(?i)^└\s*Tip:`)
	agyHorizRuleRe       = regexp.MustCompile(`^[─━]{4,}`)
)

// retryingDraw detects agy's active upstream retry countdown spinner (e.g.
// "⠋ Model unavailable (attempt 1/9), retrying in 1m4s...") while ignoring Tip footers and
// queued-steer lines so retry animations do not extend the stream idle timeout
// (matching Magpie agy-tui 0.1.86 retryingDraw).
func retryingDraw(rawScreen string) bool {
	s := stripAgyANSI(rawScreen)
	lines := strings.Split(s, "\n")
	end := -1
	rules := 0
	for i := len(lines) - 1; i >= 0; i-- {
		if agyHorizRuleRe.MatchString(strings.TrimSpace(lines[i])) {
			rules++
			if rules == 2 {
				end = i
				break
			}
		}
	}
	if end < 0 {
		for i := len(lines) - 1; i >= 0; i-- {
			if strings.Contains(lines[i], busyMarker) {
				end = i
				break
			}
		}
	}
	if end <= 0 {
		return false
	}
	var pending []string
	seen := 0
	for i := end - 1; i >= 0 && seen < 16; i-- {
		raw := lines[i]
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			if len(pending) > 0 {
				break
			}
			continue
		}
		seen++
		if agyTipLineRe.MatchString(trimmed) ||
			trimmed == "Press up to edit queued messages" ||
			sendingLine.MatchString(trimmed) {
			pending = nil
			continue
		}
		if strings.HasPrefix(trimmed, "▸ ") {
			pending = nil
			continue
		}
		if agySpinnerPrefixRe.MatchString(trimmed) {
			joined := trimmed
			if len(pending) > 0 {
				joined = trimmed + " " + strings.Join(pending, " ")
			}
			return agyRetryingSpinnerRe.MatchString(joined)
		}
		if strings.HasPrefix(raw, "  ") && len(pending) < 4 {
			pending = append([]string{trimmed}, pending...)
			continue
		}
		return false
	}
	return false
}

type eligibilityCheck struct{ since time.Time }

// Only a visible Eligibility Check is provisional. A verification or
// license refusal outside this transient startup banner remains immediate.
func (c *eligibilityCheck) pending(screen string, se *agyScreenError, now time.Time) bool {
	if se == nil || se.Status != 403 || !strings.HasPrefix(extractAgyWarningNotice(screen), "⚠ Eligibility Check ") {
		c.since = time.Time{}
		return false
	}
	if c.since.IsZero() {
		c.since = now
	}
	return now.Sub(c.since) < eligibilityGrace
}

func startupNotice(screen string) bool {
	return !strings.Contains(screen, readyMarker) && !strings.Contains(screen, busyMarker) && strings.Contains(strings.ToLower(screen), "auto is now the default agent mode")
}

// Read the rendered terminal. A cleared banner, a previous tool's error or
// an echoed queue status must not remain in the next prompt's state.
func (term *agyLiveTerminal) readScreen() {
	vt := vt10x.New(vt10x.WithSize(200, 50))
	buf := make([]byte, 8192)
	used := 0
	for {
		n, err := term.ptmx.Read(buf[used:])
		if n > 0 {
			answerTerminalQueries(term.ptmx, string(buf[used:used+n]))
			used += n
			end := used
			for i := used - 1; i >= 0 && i >= used-utf8.UTFMax; i-- {
				if utf8.RuneStart(buf[i]) {
					if !utf8.FullRune(buf[i:used]) {
						end = i
					}
					break
				}
			}
			_, _ = vt.Write(buf[:end])
			used = copy(buf, buf[end:used])
			next := vt.String()
			term.screenMu.Lock()
			prev := term.screenBuf.String()
			if next != prev {
				term.screenBuf.Reset()
				term.screenBuf.WriteString(next)
				if strings.Contains(next, busyMarker) {
					if retryingDraw(next) {
						term.retryingScreen = true
					} else if !term.retryingScreen {
						term.drawnAt = time.Now()
					}
				} else {
					term.retryingScreen = false
				}
			}
			term.screenMu.Unlock()
			select {
			case term.redraw <- struct{}{}:
			default:
			}
		}
		if err != nil {
			term.alive.Store(false)
			term.exitedCh <- err
			return
		}
	}
}

func (term *agyLiveTerminal) screen() string {
	term.screenMu.Lock()
	defer term.screenMu.Unlock()
	return term.screenBuf.String()
}

func (term *agyLiveTerminal) drawState() (time.Time, bool) {
	if term == nil || term.screenMu == nil {
		return time.Time{}, false
	}
	term.screenMu.Lock()
	defer term.screenMu.Unlock()
	return term.drawnAt, term.retryingScreen
}

func (term *agyLiveTerminal) clearRetrying() {
	if term == nil || term.screenMu == nil {
		return
	}
	term.screenMu.Lock()
	term.retryingScreen = false
	term.screenMu.Unlock()
}

func (term *agyLiveTerminal) waitForPrompt(ctx context.Context, home string) {
	defer close(term.bootDone)
	defer term.cancelBoot()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var eligibility eligibilityCheck
	var lastEsc, lastPoll, readySince time.Time
	experimentWait := agyDuration("AGY_TUI_EXPERIMENTS_MS", 10*time.Second)
	dismissed := 0
	trusted := false
	fail := func(se *agyScreenError) {
		term.bootScreenErr = se
		term.bootStatus = se.Status
		term.bootErrCode = se.ErrCode
		term.bootErr = fmt.Errorf("%s", se.Message)
		term.cleanup()
	}
	for {
		exited, deadline := false, false
		select {
		case <-term.redraw:
		case <-tick.C:
		case <-term.exitedCh:
			exited = true
		case <-ctx.Done():
			deadline = true
		}
		raw := term.screen()
		now := time.Now()
		ready := strings.Contains(raw, readyMarker)
		se := detectAgyScreenNotice(raw)
		if !ready && se == nil {
			se = detectAgyStartupRefusal(raw)
		}
		pending := eligibility.pending(raw, se, now)
		if se != nil && (!pending || deadline || exited) {
			fail(se)
			return
		}
		if exited || deadline || now.Sub(lastPoll) >= 500*time.Millisecond {
			lastPoll = now
			if refusal := detectAgyLogRefusal(home, term.workDir, term.logsBefore); refusal != nil {
				if exited || deadline || (!pending && refusal.ErrCode != "agy_not_eligible") {
					fail(refusal)
					return
				}
			}
		}
		if exited || deadline {
			se := &agyScreenError{Status: 502, ErrType: "api_error", ErrCode: "agy_exited_early", Message: "agy exited before showing prompt"}
			if deadline {
				se = &agyScreenError{Status: 504, ErrType: "api_error", ErrCode: "agy_start_timeout", Message: "timed out waiting for agy TUI prompt"}
			}
			if snippet := summarizePTYOutput(raw); snippet != "" {
				se.Message += ": " + snippet
			}
			fail(se)
			return
		}
		if pending {
			continue
		}
		if !trusted && detectAgyPromptKind(raw) == "trust" {
			trusted = true
			_, _ = term.ptmx.Write([]byte("\r"))
			continue
		}
		if startupNotice(raw) && dismissed < 5 && now.Sub(lastEsc) >= time.Second {
			_, _ = term.ptmx.Write([]byte("\x1b"))
			dismissed++
			lastEsc = now
			continue
		}
		if !ready {
			continue
		}
		if readySince.IsZero() {
			readySince = now
		}
		if now.Sub(readySince) >= experimentWait || agyExperimentsReady(home, term.workDir, term.logsBefore) {
			return
		}
	}
}

// A warm terminal may have drawn an eligibility overlay since boot.
func (term *agyLiveTerminal) beforePaste(ctx context.Context) *agyScreenError {
	var check eligibilityCheck
	for {
		screen := term.screen()
		se := detectAgyScreenNotice(screen)
		if !check.pending(screen, se, time.Now()) {
			return se
		}
		select {
		case <-ctx.Done():
			return se
		case <-term.exitedCh:
			return se
		case <-time.After(100 * time.Millisecond):
		}
	}
}
