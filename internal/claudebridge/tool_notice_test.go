package claudebridge

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestClaudeSystemAfterToolResult(t *testing.T) {
	turn := parseCanonicalTurn("/v1/messages", []byte(`{"system":"base","messages":[{"role":"user","content":"ask"},{"role":"assistant","content":[{"type":"tool_use","name":"read","id":"a","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"ok"},{"type":"text","text":"PreToolUse:Read hook additional context: tool info"}]},{"role":"system","content":"The user sent a new message while you were working:\nnext\n\n<total_tokens>99</total_tokens>"},{"role":"developer","content":[{"type":"text","text":"<task-notification>task</task-notification>"},{"type":"text","text":"<agent-message from=\"other\">agent</agent-message>"}]}]}`))
	if len(turn.ToolResults) != 1 || turn.System != "base" || turn.latest != "next" || !strings.Contains(string(turn.ToolResults[0].Payload), "task-notification") || !strings.Contains(string(turn.ToolResults[0].Payload), "agent-message") {
		t.Fatalf("%+v", turn)
	}
}
func TestClaudeCompactedOpening(t *testing.T) {
	turn := func(first, later string) CanonicalTurn {
		return parseCanonicalTurn("/v1/messages", []byte(`{"messages":[{"role":"user","content":"`+first+`"},{"role":"assistant","content":"reply"},{"role":"user","content":"`+later+`"},{"role":"assistant","content":[{"type":"tool_use","id":"a","name":"t","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"ok"}]}]}`))
	}
	before := turn("first", "second")
	s := TUISession{opening: before.opening, heard: before.beforeTools, parkScope: turnKey{1}}
	branch, compact := turn("first", "edit"), turn("summary", "second")
	branch.parkScope, compact.parkScope = s.parkScope, s.parkScope
	if s.compactedBy(branch) || !s.compactedBy(compact) {
		t.Fatal("failed to distinguish a branch from compaction")
	}
	compact.parkScope = turnKey{2}
	if s.compactedBy(compact) {
		t.Fatal("different conversation superseded original")
	}
}

func TestWorkerMapsOnlyMatchingToolResults(t *testing.T) {
	first := parseCanonicalTurn("/v1/messages", []byte(`{"model":"m","messages":[{"role":"user","content":"ask"}]}`))
	first.setScope("key", "conversation")
	s := &TUISession{heard: first.heard, parkScope: first.parkScope}
	s.match = first.matchFor(first.heard, []ToolCallEvent{{CallID: "a", Name: "read", Arguments: []byte(`{"x":1,"v":2}`)}, {CallID: "b", Name: "read", Arguments: []byte(`{"x":2}`)}})
	turn := parseCanonicalTurn("/v1/messages", []byte(`{"model":"m","messages":[{"role":"user","content":"ask"},{"role":"assistant","content":[{"type":"tool_use","name":"read","id":"TU-a","input":{"v":2,"x":1}},{"type":"tool_use","name":"read","id":"TU-b","input":{"x":2}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"TU-b","content":"second"},{"type":"tool_result","tool_use_id":"TU-a","content":"first"}]}]}`))
	turn.setScope("key", "conversation")
	s.remapResults(&turn)
	if !s.follows(turn) || turn.ToolResults[0].ToolUseID != "b" || turn.ToolResults[1].ToolUseID != "a" || !strings.Contains(turn.ReplayPrompt, "TU-b") {
		t.Fatalf("%+v", turn)
	}
}

func TestClaudeHistoryRenamedHistory(t *testing.T) {
	conv := func(id string) CanonicalTurn {
		return parseCanonicalTurn("/v1/messages", []byte(fmt.Sprintf(`{"messages":[{"role":"user","content":"read a and b"},{"role":"assistant","content":[{"type":"tool_use","name":"read","input":{},"id":"%[1]s1"},{"type":"tool_use","name":"read","input":{},"id":"%[1]s2"}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"%[1]s1","content":"A"},{"type":"tool_result","tool_use_id":"%[1]s2","content":"B"}]}]}`, id)))
	}
	if conv("TU-").heard != conv("toolu_").heard {
		t.Fatal("IDs in prior tool rounds change the history key")
	}
}
func TestClaudeHistoryInterleaving(t *testing.T) {
	rec := httptest.NewRecorder()
	sw := newSSEWriter(rec, EndpointMessages, "m", "s")
	sw.WriteTextDelta("hello")
	sw.WriteThinkingDelta("hmm")
	sw.WriteSignatureDelta("sig")
	sw.WriteTextDelta("world")
	sw.Finish("s", &TurnResult{Text: "helloworld", Thinking: "hmm", ThinkingSig: "sig", StopReason: "end_turn"})
	expected := 0
	open := false
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var v struct {
			Type  string
			Index int
		}
		if json.Unmarshal([]byte(line[6:]), &v) != nil {
			continue
		}
		switch v.Type {
		case "content_block_start":
			if open || v.Index != expected {
				t.Errorf("unexpected start, index=%d, wanted=%d, open=%v", v.Index, expected, open)
			}
			open = true
		case "content_block_delta":
			if !open || v.Index != expected {
				t.Errorf("delta without start, index=%d", v.Index)
			}
		case "content_block_stop":
			if !open || v.Index != expected {
				t.Errorf("stop without start, index=%d", v.Index)
			}
			open = false
			expected++
		}
	}
	if expected != 3 {
		t.Errorf("expected 3 blocks, got %d", expected)
	}
}
func TestClaudeHistoryPrompt(t *testing.T) {
	const query = `{"role":"user","content":"ask"}`
	const a = `,{"role":"assistant","content":[{"type":"tool_use","id":"a","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"one"}]},{"role":"system","content":"The user sent a new message while you were working:\nnew goal\n\n<total_tokens>99</total_tokens>"}`
	const b = `,{"role":"assistant","content":[{"type":"tool_use","id":"b","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"b","content":"two"}]}`
	p := func(extra string) CanonicalTurn {
		return parseCanonicalTurn("/v1/messages", []byte(`{"system":"base","messages":[`+query+extra+`]}`))
	}
	a1, a2 := p(a), p(a+b)
	if a1.latest != "new goal" || !strings.Contains(a1.ReplayPrompt, "new goal") {
		t.Errorf("steer lost on cold replay. latest=%q replay=%q", a1.latest, a1.ReplayPrompt)
	}
	s := &TUISession{heard: a1.heard, parkSystem: turnKey{}.append(a1.System)}
	if !s.follows(a2) {
		t.Errorf("same history with trailing notice no longer matches, system1=%q system2=%q", a1.System, a2.System)
	}
	if k := a1.prefix("user", "id"); k == (turnKey{}) {
		t.Errorf("tool result w/ full history does not get a continuation key")
	}
}
func TestClaudeHistoryBilling(t *testing.T) {
	parse := func(hdr, extra string) CanonicalTurn {
		return parseCanonicalTurn("/v1/messages", []byte(`{"system":[{"type":"text","text":"x-anthropic-billing-header: cc_version=2.1; cch=`+hdr+`; "},{"type":"text","text":"base"}],"messages":[{"role":"user","content":"hi"}`+extra+`]}`))
	}
	fst := parse("first", "")
	fst.prefixKey = fst.prefix("key", "conv")
	prev := new(TUISession)
	prev.remember(fst, &TurnResult{Text: "Looking at it:Here"})
	for _, tc := range []struct{ id, extra string }{
		{"second", `,{"role":"assistant","content":"Looking at it:Here"},{"role":"user","content":"next"}`},
		{"first", `,{"role":"assistant","content":[{"type":"text","text":"Looking at it:"},{"type":"thinking","thinking":"hmm","signature":"sig"},{"type":"text","text":"Here"}]},{"role":"user","content":"next"}`},
	} {
		next := parse(tc.id, tc.extra)
		if next.prefix("key", "conv") != prev.continuation() {
			t.Errorf("prefix mismatch cch=%q, history=%q", tc.id, next.history)
		}
	}
}

func TestOmittedSystemInvalidatesFullHistory(t *testing.T) {
	first := parseCanonicalTurn("/v1/messages", []byte(`{"system":"first instructions","tools":[{"name":"old","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":[{"type":"text","text":"hello"}]}]}`))
	next := parseCanonicalTurn("/v1/messages", []byte(`{"messages":[{"role":"user","content":[{"type":"text","text":"hello"}]},{"role":"assistant","content":[{"type":"tool_use","id":"u1","name":"old","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"u1","content":"ok"}]}]}`))
	first.setScope("k", "conv")
	next.setScope("k", "conv")
	s := &TUISession{parkScope: first.parkScope, parkSystem: turnKey{}.append(first.System), heard: first.heard}
	s.setToolNames(first.interactiveTools())
	if s.follows(next) {
		s.UpdateTools(next.interactiveTools())
		_, ok := s.clientToolName("old")
		t.Errorf("continued session with omitted system %q, old tool still offered=%v", first.System, ok)
	}
}

func TestSkillBodyAndFollowupAfterParallelResults(t *testing.T) {
	turn := parseCanonicalTurn("/v1/messages", []byte(`{"messages":[{"role":"user","content":"ask"},{"role":"assistant","content":[{"type":"tool_use","id":"a","name":"Skill","input":{}},{"type":"tool_use","id":"b","name":"Read","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"launching"},{"type":"tool_result","tool_use_id":"b","content":"ok"},{"type":"text","text":"<system-reminder>Base directory for this skill: /dir\n\nContents</system-reminder>"},{"type":"text","text":"The following deferred tools are now available via ToolSearch."},{"type":"text","text":"new goal"}]}]}`))
	if len(turn.ToolResults) != 2 || !strings.Contains(string(turn.ToolResults[0].Payload), "Contents") || strings.Contains(string(turn.ToolResults[1].Payload), "Contents") || turn.latest != "new goal" || strings.Count(turn.ReplayPrompt, "new goal") != 1 {
		t.Fatalf("%+v", turn)
	}
	turn.prefixKey = turn.prefix("key", "conversation")
	s := new(TUISession)
	s.remember(turn, &TurnResult{Text: "answer"})
	next := turn
	next.history = append(next.history, "[assistant]\nanswer")
	next.ToolResults = nil
	next.latest = "next"
	if s.continuation() == (turnKey{}) || s.continuation() != next.prefix("key", "conversation") {
		t.Fatal("cannot continue after tool results")
	}
}
