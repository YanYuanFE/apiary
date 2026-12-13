package claudebridge

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	"github.com/apiary-dev/apiary/internal/provider"
)

const mcpPrefix = "mcp__apiary_tools__"

var invalidToolChar = regexp.MustCompile("[^a-zA-Z0-9_-]")
var reservedToolSuffix = regexp.MustCompile("_[0-9a-f]{12}$")

// Claude Code qualifies each name before sending it. Reserve our suffix
// for aliases, so a legal tool name cannot collide with an encoded one.
func toolAlias(name string) string {
	const limit = 64 - len(mcpPrefix)
	if len(name) <= limit && !invalidToolChar.MatchString(name) && !reservedToolSuffix.MatchString(name) {
		return name
	}
	safe := invalidToolChar.ReplaceAllString(name, "_")
	digest := sha256.Sum256([]byte(name))
	return fmt.Sprintf("%s_%x", safe[:min(len(safe), limit-13)], digest[:6])
}

func (turn *CanonicalTurn) configureTools(choice any) {
	mode, _ := choice.(string)
	name := ""
	single := false
	if obj, ok := choice.(map[string]any); ok {
		mode, _ = obj["type"].(string)
		single, _ = obj["disable_parallel_tool_use"].(bool)
		name, _ = obj["name"].(string)
		if fn, ok := obj["function"].(map[string]any); ok && name == "" {
			name, _ = fn["name"].(string)
		}
	}
	named := mode == "tool" || mode == "function"
	if mode == "none" {
		turn.Tools = []mcpTool{}
		return
	}
	if turn.Tools == nil && mode == "" {
		return
	}
	offered := make([]mcpTool, 0, len(turn.Tools))
	names := make(map[string]bool)
	for _, tool := range turn.Tools {
		if tool.webSearch {
			turn.WebSearch = !named || name == "web_search"
			continue
		}
		if tool.Name == "" || named && name != tool.Name {
			continue
		}
		tool.clientName = tool.Name
		tool.Name = toolAlias(tool.Name)
		if names[tool.Name] {
			turn.ToolError = "duplicate tool name: " + tool.clientName
			return
		}
		names[tool.Name] = true
		var ps map[string]any
		if json.Unmarshal(tool.InputSchema, &ps) != nil || ps == nil {
			turn.ToolError = "expected object input schema for " + tool.clientName
			return
		}
		if provider.ObjectRoot(ps) {
			b, err := json.Marshal(ps)
			if err != nil {
				turn.ToolError = "invalid schema for " + tool.clientName
				return
			}
			tool.InputSchema = b
		}
		offered = append(offered, tool)
	}
	turn.Tools = offered
	switch {
	case named && turn.WebSearch:
		if len(offered) != 0 {
			turn.ToolError = "ambiguous web_search declaration"
			return
		}
		turn.toolInstruction = "Call WebSearch for this turn."
	case named:
		if len(offered) != 1 {
			turn.ToolError = "tool_choice must name one declared tool"
			return
		}
		turn.toolInstruction = "Call the tool " + mcpPrefix + offered[0].Name + " for this turn."
	case mode == "any" || mode == "required":
		if len(offered) == 0 && !turn.WebSearch {
			turn.ToolError = "tool_choice requires a declared tool"
			return
		}
		turn.toolInstruction = "Call at least one of the supplied tools for this turn."
	}
	if single && (len(offered) > 0 || turn.WebSearch) {
		turn.toolInstruction = strings.TrimSpace(turn.toolInstruction + " Call only one tool at a time.")
	}
}

func (s *TUISession) setToolNames(tools []mcpTool) {
	names := make(map[string]string, len(tools))
	for _, t := range tools {
		if t.internal {
			continue
		}
		orig := t.clientName
		if orig == "" {
			orig = t.Name
		}
		names[t.Name] = orig
	}
	s.mu.Lock()
	s.toolNames = names
	s.mu.Unlock()
}
func (s *TUISession) clientToolName(alias string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.toolNames == nil {
		return alias, true
	}
	name, ok := s.toolNames[alias]
	if !ok {
		name, ok = s.toolNames[strings.TrimPrefix(alias, mcpPrefix)]
	}
	return name, ok
}
