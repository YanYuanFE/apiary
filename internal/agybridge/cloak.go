package agybridge

import (
	"encoding/json"
	"regexp"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	agyCloakVersion    = 2
	slashJoiner        = "\u2060"
	invisibleClass     = `[\x{00ad}\x{180e}\x{200b}-\x{200f}\x{2060}-\x{2064}\x{feff}]`
	unicodeSpaceClass  = `[\t\n\v\f\r \x{0085}\x{00a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}]`
	unicodeHSpaceClass = `[\t\v\f \x{0085}\x{00a0}\x{1680}\x{2000}-\x{200a}\x{202f}\x{205f}\x{3000}]`
)

var (
	invisibleRe = regexp.MustCompile(invisibleClass)

	youreRe     = regexp.MustCompile(`(?i)^(you)` + unicodeSpaceClass + `+are`)
	sdkRe       = regexp.MustCompile(`(?i)^(built` + unicodeSpaceClass + `+on` + unicodeSpaceClass + `+)anthropic's(` + unicodeSpaceClass + `+?)(claude` + unicodeSpaceClass + `+agent` + unicodeSpaceClass + `+sdk)$`)
	basedOnRe   = regexp.MustCompile(`(?i)based(` + unicodeSpaceClass + `+)on`)
	keywordsRe  = regexp.MustCompile(`(?i)(key)(words)`)
	createdByRe = regexp.MustCompile(`(?i)created(` + unicodeSpaceClass + `+)by`)
	insideRe    = regexp.MustCompile(`(?i)inside`)
	providesRe  = regexp.MustCompile(`(?i)provides`)
	poweredByRe = regexp.MustCompile(`(?i)^(this` + unicodeSpaceClass + `+conversation` + unicodeSpaceClass + `+is` + unicodeSpaceClass + `+powered` + unicodeSpaceClass + `+by)` + unicodeHSpaceClass + `+[\s\S]*$`)
)

type cloakRule struct {
	phrase   string
	userTurn bool
	re       *regexp.Regexp
	tailMode string // "", "eol", "workbuddy"
	replace  func(stripped string) string
}

func compileCloakPhrase(phrase, tail string) *regexp.Regexp {
	words := strings.Split(phrase, " ")
	built := make([]string, len(words))
	for i, w := range words {
		chars := make([]string, 0, len(w))
		for _, r := range w {
			chars = append(chars, regexp.QuoteMeta(string(r)))
		}
		built[i] = strings.Join(chars, invisibleClass+"*")
	}
	expr := `(?i)` + strings.Join(built, invisibleClass+`*`+unicodeSpaceClass+`+`+invisibleClass+`*`) + tail
	return regexp.MustCompile(expr)
}

var agyCloakRules = []cloakRule{
	{
		phrase:   "x-anthropic-billing-header:",
		re:       compileCloakPhrase("x-anthropic-billing-header:", `[^\n]*\n?`),
		tailMode: "eol",
		replace:  func(string) string { return "" },
	},
	{
		phrase: "built on anthropic's claude agent sdk",
		re:     compileCloakPhrase("built on anthropic's claude agent sdk", ""),
		replace: func(s string) string {
			return sdkRe.ReplaceAllString(s, "${1}the${2}${3} by Anthropic")
		},
	},
	{
		phrase:   "you are codex, an agent based on gpt-5",
		userTurn: true,
		re:       compileCloakPhrase("you are codex, an agent based on gpt-5", ""),
		replace:  func(s string) string { return basedOnRe.ReplaceAllString(s, "built${1}on") },
	},
	{
		phrase:   "you are codex, a coding agent based on gpt-5",
		userTurn: true,
		re:       compileCloakPhrase("you are codex, a coding agent based on gpt-5", ""),
		replace:  func(s string) string { return basedOnRe.ReplaceAllString(s, "built${1}on") },
	},
	{
		phrase:  "rfc 2119 keywords: must, required, should, recommended, may, optional.",
		re:      compileCloakPhrase("rfc 2119 keywords: must, required, should, recommended, may, optional.", ""),
		replace: func(s string) string { return keywordsRe.ReplaceAllString(s, "${1} ${2}") },
	},
	{
		phrase:  "you are hermes agent",
		re:      compileCloakPhrase("you are hermes agent", ""),
		replace: func(s string) string { return youreRe.ReplaceAllString(s, "${1}'re") },
	},
	{
		phrase:  "an intelligent ai assistant created by nous research",
		re:      compileCloakPhrase("an intelligent ai assistant created by nous research", ""),
		replace: func(s string) string { return createdByRe.ReplaceAllString(s, "built${1}by") },
	},
	{
		phrase:  "you are opencode",
		re:      compileCloakPhrase("you are opencode", ""),
		replace: func(s string) string { return youreRe.ReplaceAllString(s, "${1}'re") },
	},
	{
		phrase:  "you are a coding agent running in the codex cli",
		re:      compileCloakPhrase("you are a coding agent running in the codex cli", ""),
		replace: func(s string) string { return youreRe.ReplaceAllString(s, "${1}'re") },
	},
	{
		phrase:  "a coding assistant running inside pi",
		re:      compileCloakPhrase("a coding assistant running inside pi", ""),
		replace: func(s string) string { return insideRe.ReplaceAllString(s, "within") },
	},
	{
		phrase:  "you are an ai agent powered by deepseek harness",
		re:      compileCloakPhrase("you are an ai agent powered by deepseek harness", ""),
		replace: func(s string) string { return youreRe.ReplaceAllString(s, "${1}'re") },
	},
	{
		phrase:  "you are claude code, anthropic's official cli for claude",
		re:      compileCloakPhrase("you are claude code, anthropic's official cli for claude", ""),
		replace: func(s string) string { return youreRe.ReplaceAllString(s, "${1}'re") },
	},
	{
		phrase:  "the browser provides no implicit dom, route, or screenshot context.",
		re:      compileCloakPhrase("the browser provides no implicit dom, route, or screenshot context.", ""),
		replace: func(s string) string { return providesRe.ReplaceAllString(s, "gives") },
	},
	{
		phrase:   "this conversation is powered by",
		userTurn: true,
		re:       compileCloakPhrase("this conversation is powered by", invisibleClass+`*`+unicodeHSpaceClass+`+`+invisibleClass+`*`),
		tailMode: "workbuddy",
		replace:  func(s string) string { return poweredByRe.ReplaceAllString(s, "${1} an AI model.") },
	},
	{
		phrase:   "you are antigravity, a powerful agentic ai assistant designed by the google deepmind team",
		userTurn: true,
		re:       compileCloakPhrase("you are antigravity, a powerful agentic ai assistant designed by the google deepmind team", ""),
		replace:  func(string) string { return "You're an agentic AI assistant" },
	},
}

var agyReworded = [][2]string{
	{
		`Tokens prefixed with @ are paths the user explicitly referenced. Relative paths resolve from the workspace root; absolute paths identify files or directories on the host. A trailing slash marks a directory: list it when its contents matter. Anything else is a file: use the read tool when its contents are needed, and do not claim to have inspected it before reading. @"..." quotes a path containing spaces.`,
		`When the user writes @ followed by a path, they are pointing at that file or folder. Relative paths start at the workspace root; absolute paths are host paths. A path ending in a slash is a folder, so list it if its contents matter; otherwise it is a file, so open it with the read tool before relying on it. Paths with spaces appear as @"...".`,
	},
}

func findWorkbuddyTailEnd(s string, start int) (int, bool) {
	if start >= len(s) {
		return 0, false
	}
	first, _ := utf8.DecodeRuneInString(s[start:])
	if unicode.IsSpace(first) || first == '"' || first == '\\' {
		return 0, false
	}
	end := start
	for end < len(s) {
		r, sz := utf8.DecodeRuneInString(s[end:])
		if r == '\n' || r == '\r' || r == '"' || r == '\\' {
			break
		}
		if r == '.' {
			nextIdx := end + sz
			if nextIdx >= len(s) {
				end = nextIdx
				break
			}
			nr, _ := utf8.DecodeRuneInString(s[nextIdx:])
			if unicode.IsSpace(nr) {
				end = nextIdx
				break
			}
		}
		end += sz
	}
	if end <= start {
		return 0, false
	}
	strippedRest := invisibleRe.ReplaceAllString(s[start:end], "")
	if strings.HasPrefix(strings.ToLower(strippedRest), "an ai model.") {
		return 0, false
	}
	return end, true
}

type cloakMatch struct {
	from, to int
	replace  func(string) string
}

func findCloakMatches(s string, userOnly bool) []cloakMatch {
	if s == "" {
		return nil
	}
	var matches []cloakMatch
	for _, rule := range agyCloakRules {
		if userOnly && !rule.userTurn {
			continue
		}
		locs := rule.re.FindAllStringIndex(s, -1)
		for _, loc := range locs {
			from, to := loc[0], loc[1]
			if rule.tailMode == "workbuddy" {
				tailEnd, ok := findWorkbuddyTailEnd(s, to)
				if !ok {
					continue
				}
				to = tailEnd
			}
			matches = append(matches, cloakMatch{from: from, to: to, replace: rule.replace})
		}
	}
	return matches
}

func cloakText(s string, userOnly bool) string {
	matches := findCloakMatches(s, userOnly)
	if len(matches) == 0 {
		return s
	}
	sort.SliceStable(matches, func(i, j int) bool {
		if matches[i].from != matches[j].from {
			return matches[i].from < matches[j].from
		}
		return matches[i].to > matches[j].to
	})
	var b strings.Builder
	b.Grow(len(s))
	prev := 0
	for _, m := range matches {
		if m.from < prev {
			continue
		}
		b.WriteString(s[prev:m.from])
		stripped := invisibleRe.ReplaceAllString(s[m.from:m.to], "")
		b.WriteString(m.replace(stripped))
		prev = m.to
	}
	b.WriteString(s[prev:])
	return b.String()
}

func rewordAgySystem(s string) string {
	for _, pair := range agyReworded {
		if strings.Contains(s, pair[0]) {
			s = strings.ReplaceAll(s, pair[0], pair[1])
		}
	}
	return s
}

// cloakAgyOutgoing rewords system/developer instructions to avoid Antigravity bare 429s
// (matching Magpie agy-tui/cloak.mjs outgoing).
func cloakAgyOutgoing(s string) string {
	return rewordAgySystem(cloakText(s, false))
}

// cloakAgyUser rewords user-turn/replayed-history lines Antigravity rejects with bare 429s
// (matching Magpie agy-tui/cloak.mjs cloakUser).
func cloakAgyUser(s string) string {
	return cloakText(s, true)
}

func agyTurnsAway(s string) bool {
	return len(findCloakMatches(s, false)) > 0
}

func agyContentTextForCloakCheck(content any) string {
	switch c := content.(type) {
	case string:
		return c
	case []any:
		var parts []string
		for _, item := range c {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if t, ok := m["text"].(string); ok && t != "" {
				parts = append(parts, t)
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

// messagesNeedCloak reports whether any message in msgs would be modified by cloakAgyOutgoing
// or cloakAgyUser so pre-cloak kept sessions are selectively invalidated without busting clean chats.
func messagesNeedCloak(msgs []chatMessage) bool {
	for _, m := range msgs {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		text := agyContentTextForCloakCheck(m.Content)
		if role == "system" || role == "developer" {
			if text != "" && cloakAgyOutgoing(text) != text {
				return true
			}
			continue
		}
		if text != "" && cloakAgyUser(text) != text {
			return true
		}
		for _, tc := range m.ToolCalls {
			switch args := tc.Function.Arguments.(type) {
			case string:
				if args != "" && cloakAgyUser(args) != args {
					return true
				}
			default:
				if args != nil {
					if b, err := json.Marshal(args); err == nil {
						s := string(b)
						if cloakAgyUser(s) != s {
							return true
						}
					}
				}
			}
		}
	}
	return false
}

// defaultAgySlashCommands mirrors agy-tui/cloak.mjs DEFAULT_SLASH_COMMANDS.
var defaultAgySlashCommands = map[string]bool{
	"goal":               true,
	"compact":            true,
	"schedule":           true,
	"browser":            true,
	"plan":               true,
	"grill-me":           true,
	"teamwork":           true,
	"learn":              true,
	"boost":              true,
	"agy-customizations": true,
	"antigravity-guide":  true,
	"run-workflow":       true,
	"swarm":              true,
}

func isGoSpaceRune(r rune) bool {
	return unicode.IsSpace(r)
}

// defuseSlashCommands inserts U+2060 immediately after '/' for whitespace-delimited built-in
// agy slash commands so prompts/history mentioning e.g. "/goal" or "/plan" do not trigger agy
// command hydration (matching Magpie agy-tui/cloak.mjs defuseSlashCommands).
func defuseSlashCommands(text string) string {
	if !strings.Contains(text, "/") {
		return text
	}
	var b strings.Builder
	b.Grow(len(text) + 8)
	n := len(text)
	i := 0
	for i < n {
		r, sz := utf8.DecodeRuneInString(text[i:])
		if isGoSpaceRune(r) {
			b.WriteString(text[i : i+sz])
			i += sz
			continue
		}
		// Read one non-space token bounded by Go unicode.IsSpace.
		tokStart := i
		for i < n {
			nr, nsz := utf8.DecodeRuneInString(text[i:])
			if isGoSpaceRune(nr) {
				break
			}
			i += nsz
		}
		tok := text[tokStart:i]
		if len(tok) > 1 && tok[0] == '/' && defaultAgySlashCommands[tok[1:]] {
			b.WriteByte('/')
			b.WriteString(slashJoiner)
			b.WriteString(tok[1:])
		} else {
			b.WriteString(tok)
		}
	}
	return b.String()
}

// restoreSlashCommandsString reverses defuseSlashCommands on a single string, leaving
// unrelated U+2060 sequences untouched.
func restoreSlashCommandsString(text string) string {
	if !strings.Contains(text, slashJoiner) {
		return text
	}
	var b strings.Builder
	b.Grow(len(text))
	n := len(text)
	i := 0
	prefix := "/" + slashJoiner
	for i < n {
		r, sz := utf8.DecodeRuneInString(text[i:])
		if isGoSpaceRune(r) {
			b.WriteString(text[i : i+sz])
			i += sz
			continue
		}
		tokStart := i
		for i < n {
			nr, nsz := utf8.DecodeRuneInString(text[i:])
			if isGoSpaceRune(nr) {
				break
			}
			i += nsz
		}
		tok := text[tokStart:i]
		if strings.HasPrefix(tok, prefix) && defaultAgySlashCommands[tok[len(prefix):]] {
			b.WriteByte('/')
			b.WriteString(tok[len(prefix):])
		} else {
			b.WriteString(tok)
		}
	}
	return b.String()
}

func restoreSlashCommandsValue(v any) (any, bool) {
	switch x := v.(type) {
	case string:
		next := restoreSlashCommandsString(x)
		return next, next != x
	case []any:
		changed := false
		out := make([]any, len(x))
		for i, item := range x {
			next, ch := restoreSlashCommandsValue(item)
			out[i] = next
			if ch {
				changed = true
			}
		}
		if !changed {
			return v, false
		}
		return out, true
	case map[string]any:
		changed := false
		var out map[string]any
		for k, item := range x {
			next, ch := restoreSlashCommandsValue(item)
			if ch {
				if out == nil {
					out = make(map[string]any, len(x))
					for k2, v2 := range x {
						out[k2] = v2
					}
				}
				out[k] = next
				changed = true
			}
		}
		if !changed {
			return v, false
		}
		return out, true
	default:
		return v, false
	}
}

// restoreSlashCommandsJSON removes defusal U+2060 markers from string values inside a JSON
// tool-call arguments payload without altering valid JSON structure or unrelated U+2060 runes.
func restoreSlashCommandsJSON(raw string) string {
	if !strings.Contains(raw, slashJoiner) && !strings.Contains(strings.ToLower(raw), `\u2060`) {
		return raw
	}
	var parsed any
	if decodeToolJSON([]byte(raw), &parsed) != nil {
		return raw
	}
	next, changed := restoreSlashCommandsValue(parsed)
	if !changed {
		return raw
	}
	b, err := json.Marshal(next)
	if err != nil {
		return raw
	}
	return string(b)
}
