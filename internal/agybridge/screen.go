package agybridge

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/hinshun/vt10x"
)

const eligibilityGrace = 8 * time.Second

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
			term.screenMu.Lock()
			term.screenBuf.Reset()
			term.screenBuf.WriteString(vt.String())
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
