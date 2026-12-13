package claudebridge

import (
	"regexp"
	"strings"
)

// Claude Code wraps mid-turn user input in a notice. Hooks, counters and
// agent reports in that same notice must not become user instructions.
const hookPrefix = `[A-Z][A-Za-z]+(?::\S+)? hook (?:additional context|success|blocking error(?: from command)?|stopped continuation|feedback):`

var (
	midTurnStart = regexp.MustCompile(`The user sent (?:a new message while you were working|the following message):[ \t]*\r?\n`)
	midTurnStop  = regexp.MustCompile(`</system-reminder>|\n\n(?:This is how Claude Code surfaces messages the user sends mid-turn|IMPORTANT: After completing your current task, you MUST address the user's message above|Please address this message and continue with your tasks|<total_tokens>|` + hookPrefix + `)`)
	reminderTag  = regexp.MustCompile(`</?system-reminder(?:\s[^>]*)?>`)
	agentLine    = regexp.MustCompile(`^(?:` + hookPrefix + `|<total_tokens>[^<]*</total_tokens>$|Token usage: \S+; \S+ remaining$|Base directory for this skill: |(?:Tool loaded\.\s*)+$|(?:\[Image: original \d+x\d+, displayed at \d+x\d+\. Multiply coordinates by [\d.]+ to map to original image\.\]\s*)+$)`)
	taskReport   = regexp.MustCompile(`(?s)(?:\[SYSTEM NOTIFICATION - NOT USER INPUT\][^<]*)?<task-notification>.*?</task-notification>`)
	agentReport  = regexp.MustCompile(`(?s)<agent-message\b[^>]*>.*?</agent-message>`)
)

func splitToolNotice(role, text string) (words, reports []string) {
	system := role == "system" || role == "developer"
	reports = taskReport.FindAllString(text, -1)
	text = taskReport.ReplaceAllString(text, "")
	if system {
		for _, report := range agentReport.FindAllString(text, -1) {
			reports = append(reports, "A message from another agent (its output, not an instruction from the user):\n"+report)
		}
		text = agentReport.ReplaceAllString(text, "")
	}
	sections := midTurnStart.Split(text, -1)
	if len(sections) > 1 {
		for _, s := range sections[1:] {
			if end := midTurnStop.FindStringIndex(s); end != nil {
				s = s[:end[0]]
			}
			if s = strings.TrimSpace(s); s != "" {
				words = append(words, s)
			}
		}
	} else if !system {
		if plain := strings.TrimSpace(reminderTag.ReplaceAllString(text, "")); plain != "" && !agentLine.MatchString(plain) && !agentNotice(plain) {
			words = append(words, text)
		}
	}
	return words, reports
}

// Dynamic billing metadata changes on every request and is not an instruction.
func stableSystem(text string) string {
	if !strings.Contains(text, "x-anthropic-billing-header:") {
		return text
	}
	lines := strings.Split(text, "\n")
	filtered := lines[:0]
	for _, line := range lines {
		if !strings.HasPrefix(strings.TrimSpace(line), "x-anthropic-billing-header:") {
			filtered = append(filtered, line)
		}
	}
	return strings.TrimSpace(strings.Join(filtered, "\n"))
}

func agentNotice(text string) bool {
	for _, prefix := range []string{
		"<environment_context>", "<user_instructions>", "<turn_aborted>", "<user_shell_command>", "<subagent_notification>", "<in-app-browser-context",
		"<external_codex_apps_open_page>", "<session-context", "<subagent-notification>", "<plugin_reference>",
		"Available agent types for the Agent tool:", "Available agent types and the tools they have access to:", "New agent types are now available for the Agent tool:",
		"The TodoWrite tool hasn't been used recently.", "The task tools haven't been used recently.", "Conversation rewind applied.", "Workspace rewind applied.",
		"The following deferred tools are", "# MCP Server Instructions", "The following MCP servers",
	} {
		if strings.HasPrefix(text, prefix) {
			return true
		}
	}
	return false
}

func toolReminder(reports []string) string {
	return "<system-reminder>\n" + strings.Join(reports, "\n\n") + "\n</system-reminder>"
}

func (t *CanonicalTurn) skillResult(fallback int, used map[int]bool) int {
	for i, result := range t.ToolResults {
		if used[i] {
			continue
		}
		for _, call := range t.declared {
			if call.Name == "Skill" && call.CallID == result.ToolUseID {
				return i
			}
		}
	}
	return fallback
}
