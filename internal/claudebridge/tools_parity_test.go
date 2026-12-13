package claudebridge

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestToolPolicyAndMCPSchema(t *testing.T) {
	mk := func(choice string) CanonicalTurn {
		return parseCanonicalTurn("/v1/messages", []byte(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"hello"}],"tools":[{"name":"get.data","input_schema":{"oneOf":[{"type":"object","properties":{"query":{"type":"string"}},"required":["query"]},{"type":"object","properties":{"query":{"type":"string"},"limit":{"type":"number"}},"required":["query","limit"]}]}},{"name":"get_data","input_schema":{"type":"object"}}],"tool_choice":`+choice+`}`))
	}
	none := mk(`{"type":"none"}`)
	if len(none.Tools) != 0 {
		t.Fatal("none still offers tools")
	}
	named := mk(`{"type":"tool","name":"get.data"}`)
	if len(named.Tools) != 1 {
		t.Fatal("wrong tool count")
	}
	a := named.Tools[0]
	if a.Name == "get_data" || strings.Contains(a.Name, ".") || len("mcp__apiary_tools__"+a.Name) > 64 {
		t.Fatal(a.Name)
	}
	var schema struct {
		Type       string
		Properties map[string]any
		Required   []string
	}
	if json.Unmarshal(a.InputSchema, &schema) != nil || schema.Type != "object" || len(schema.Properties) != 2 || !reflect.DeepEqual(schema.Required, []string{"query"}) {
		t.Fatal(string(a.InputSchema))
	}
	var sess TUISession
	sess.setToolNames(named.Tools)
	if got, ok := sess.clientToolName(mcpPrefix + a.Name); !ok || got != "get.data" {
		t.Fatalf("bad reverse alias %q", got)
	}
	if _, ok := sess.clientToolName("get_data"); ok {
		t.Fatal("undeclared tool accepted")
	}
	if mk(`{"type":"tool","name":"missing"}`).ToolError == "" {
		t.Fatal("missing tool accepted")
	}
	sess.UpdateTools(none.Tools)
	if _, ok := sess.clientToolName(a.Name); ok {
		t.Fatal("revoked tool still available")
	}
	auto := mk(`{"type":"auto"}`)
	if len(auto.Tools) != 2 || auto.Tools[0].Name != a.Name || auto.Tools[1].Name != "get_data" {
		t.Fatal(auto.Tools)
	}
}

func TestMCPImageResultAndUserFollowUp(t *testing.T) {
	turn := parseCanonicalTurn("/v1/messages", []byte(`{"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"c","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"YWJj"}}]},{"type":"text","text":"explain the image"}]}]}`))
	if len(turn.Images) != 1 || len(turn.ToolResults) != 1 || !strings.Contains(turn.Prompt, "explain the image") {
		t.Fatal(turn)
	}
	payload := string(turn.ToolResults[0].Payload)
	if !strings.Contains(payload, `"mimeType":"image/png"`) || strings.Contains(payload, "explain the image") || turn.latest != "explain the image" {
		t.Fatal(payload)
	}
}

func TestWebSearchOptInAndReuse(t *testing.T) {
	turn := func(tools, choice string) CanonicalTurn {
		return parseCanonicalTurn("/v1/messages", []byte(`{"messages":[{"role":"user","content":"ask"}],"tools":[`+tools+`],"tool_choice":`+choice+`}`))
	}
	const search = `{"type":"web_search_20250305","name":"web_search"}`
	const fn = `{"name":"WebSearch","input_schema":{"type":"object"}}`
	web := turn(search, `{"type":"auto"}`)
	plain := turn("", `{"type":"auto"}`)
	if !web.WebSearch || len(web.Tools) != 0 || web.prefix("k", "c") == plain.prefix("k", "c") || new(TUISession).follows(web) {
		t.Fatal(web)
	}
	if turn(search, `{"type":"none"}`).WebSearch || turn(fn, `{"type":"auto"}`).WebSearch || turn(search+","+fn, `{"type":"tool","name":"WebSearch"}`).WebSearch {
		t.Fatal("unexpected native search")
	}
	if required := turn(search, `{"type":"any"}`); required.ToolError != "" || !required.WebSearch {
		t.Fatal(required)
	}
	for _, mode := range []RunMode{ModeInteractiveTUI, ModePrintFallback} {
		for _, enabled := range []bool{true, false} {
			args := claudeArgs(mode, "sonnet", "", enabled)
			want := ""
			if enabled {
				want = "WebSearch"
			}
			if args[0] != "--tools" || args[1] != want {
				t.Fatal(args)
			}
		}
	}
}

func TestPrintWebSearchIsInternal(t *testing.T) {
	wire := `{"type":"assistant","message":{"stop_reason":"tool_use","content":[{"type":"text","text":"Checking. "},{"type":"tool_use","name":"WebSearch","input":{"query":"go"}}],"usage":{"input_tokens":10,"output_tokens":5}}}
{"type":"user","message":{"content":[{"type":"tool_result","content":"source"}]}}
{"type":"assistant","message":{"stop_reason":"end_turn","content":[{"type":"text","text":"Answer"}],"usage":{"input_tokens":30,"output_tokens":7}}}
{"type":"result","is_error":false,"result":"Answer"}
`
	got := parsePrintStreamOutput(t.Context(), strings.NewReader(wire), nil)
	if got.Text != "Checking. Answer" || len(got.ToolCalls) != 0 || got.StopReason != "end_turn" || got.Usage.OutputTokens != 12 {
		t.Fatal(got)
	}
}
