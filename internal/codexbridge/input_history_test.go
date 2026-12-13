package codexbridge

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestCodexHistoryShape(t *testing.T) {
	long := "call_" + strings.Repeat("a", 81)
	items := []any{map[string]any{"type": "message", "role": "assistant", "id": "msg_1", "status": "completed"}, map[string]any{"role": "user", "status": "completed"}, map[string]any{"type": "reasoning", "id": "opaque", "status": "completed"}}
	for _, call := range []string{"function_call", "custom_tool_call", "tool_search_call", "local_shell_call"} {
		result := call + "_output"
		if call == "tool_search_call" {
			result = "tool_search_output"
		}
		items = append(items, map[string]any{"type": call, "call_id": long + call, "status": "completed"}, map[string]any{"type": result, "call_id": long + call})
	}
	out := sanitizeCodexInputCalls(items)
	if len(out) != 11 {
		t.Fatal(out)
	}
	for i := 0; i < 3; i++ {
		m := out[i].(map[string]any)
		if m["id"] != nil || m["status"] != nil {
			t.Error(m)
		}
	}
	for i := 3; i < len(out); i += 2 {
		c := out[i].(map[string]any)
		if c["status"] != "completed" || len(c["call_id"].(string)) != 64 || c["call_id"] != out[i+1].(map[string]any)["call_id"] {
			t.Error(out)
		}
	}
}
func TestCodexRequestDefaultsAndHistoricalSearch(t *testing.T) {
	h := WorkerHandler{modelsFetched: time.Now()}
	for _, extra := range []string{"", `{"type":"additional_tools","tools":[]},`} {
		b, _, _, err := h.prepareResponsesBody(t.Context(), []byte(`{"model":"gpt-5","input":[`+extra+`{"type":"web_search_call","id":"ws_1"}],"service_tier":"fast","reasoning":{"effort":"ultra"},"max_completion_tokens":100}`))
		var m map[string]any
		if err != nil || json.Unmarshal(b, &m) != nil || m["service_tier"] != "priority" || m["tool_choice"] != "none" || m["max_completion_tokens"] != nil || m["parallel_tool_calls"] != true || !strings.Contains(string(b), `"external_web_access":false`) || !strings.Contains(string(b), `"effort":"max"`) || !strings.Contains(string(b), "reasoning.encrypted_content") || extra != "" && m["tools"] != nil {
			t.Error(err, string(b))
		}
	}
}

func TestCodexClientSearchAndNestedStrictTools(t *testing.T) {
	h := WorkerHandler{modelsFetched: time.Now()}
	p, err := h.prepareResponsesRequest(t.Context(), "scope", []byte(`{"model":"gpt-5.5","input":[{"type":"additional_tools","tools":[{"type":"function","name":"read:doc"}]},{"type":"tool_search_output","call_id":"q","tools":[{"type":"function","name":"t","strict":true,"parameters":{"type":"object","properties":{"x":{"type":"string"}}}}]}],"tools":[{"type":"tool_search","execution":"client"},{"type":"tool_search"},{"type":"namespace","name":"n","tools":[{"type":"function","name":"read:doc","strict":true,"parameters":{"type":"object","required":["oneOf"],"additionalProperties":false,"properties":{"oneOf":{"oneOf":[{"type":"string"},{"type":"number"}]}}}}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	body := string(p.body)
	alias := codexToolName("read:doc")
	if strings.Count(body, `"type":"tool_search"`) != 1 || strings.Contains(body, "read:doc") || strings.Count(body, alias) != 2 || strings.Count(body, `"strict":false`) != 2 || !strings.Contains(body, `"strict":true`) || !strings.Contains(body, `"oneOf":{"anyOf"`) {
		t.Fatal(body)
	}
	e := responseEvent{data: `{"item":{"type":"function_call","name":"` + alias + `"},"response":{"output":[{"type":"function_call","name":"` + alias + `","arguments":"` + alias + `"}]}}`}
	e.restoreToolNames([]*preparedResponses{p})
	if strings.Count(e.data, "read:doc") != 2 || strings.Count(e.data, alias) != 1 || !strings.Contains(string(e.Response), "read:doc") {
		t.Fatal(e.data)
	}
}
