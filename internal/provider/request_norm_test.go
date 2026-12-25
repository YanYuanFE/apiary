package provider

import "testing"

func TestNormalizeEffort(t *testing.T) {
	cases := []struct {
		in   string
		want string
		ok   bool
	}{
		{"MINIMAL", "minimal", true},
		{"  High ", "high", true},
		{"NONE", "none", true},
		{"xhigh", "xhigh", true},
		{"MAX", "max", true},
		{"disabled", "disabled", true},
		{"ultrafast", "", false},
		{"ultra", "", false},
		{"", "", false},
	}
	for _, tc := range cases {
		got, ok := NormalizeEffort(tc.in)
		if got != tc.want || ok != tc.ok {
			t.Errorf("NormalizeEffort(%q) = (%q, %v), want (%q, %v)", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

func TestSanitizeResponsesStreamOptions(t *testing.T) {
	m1 := map[string]any{"stream_options": map[string]any{"include_usage": true}}
	if !SanitizeResponsesStreamOptions(m1) {
		t.Fatal("expected include_usage-only stream_options to be modified")
	}
	if _, exists := m1["stream_options"]; exists {
		t.Fatalf("expected empty stream_options removed, got %#v", m1["stream_options"])
	}

	m2 := map[string]any{"stream_options": map[string]any{"include_usage": true, "include_obfuscation": false}}
	if !SanitizeResponsesStreamOptions(m2) {
		t.Fatal("expected mixed stream_options to be modified")
	}
	so := m2["stream_options"].(map[string]any)
	if _, hasUsage := so["include_usage"]; hasUsage || so["include_obfuscation"] != false {
		t.Fatalf("unexpected mixed stream_options: %#v", so)
	}
	if SanitizeResponsesStreamOptions(m2) {
		t.Fatal("expected second pass to report no changes")
	}

	mEmpty := map[string]any{"stream_options": map[string]any{}}
	if !SanitizeResponsesStreamOptions(mEmpty) {
		t.Fatal("expected pre-existing empty stream_options {} removed")
	}
	if _, exists := mEmpty["stream_options"]; exists {
		t.Fatalf("expected empty stream_options deleted, got %#v", mEmpty["stream_options"])
	}
}

func TestSanitizeToolChoice(t *testing.T) {
	mEmpty := map[string]any{"tool_choice": map[string]any{}}
	if !SanitizeToolChoice(mEmpty) {
		t.Fatal("expected empty tool_choice map removed")
	}
	if _, has := mEmpty["tool_choice"]; has {
		t.Fatalf("expected tool_choice deleted, got %#v", mEmpty["tool_choice"])
	}

	mNamed := map[string]any{"tool_choice": map[string]any{"name": "read_file"}}
	if !SanitizeToolChoice(mNamed) {
		t.Fatal("expected named tool_choice missing type repaired")
	}
	tc := mNamed["tool_choice"].(map[string]any)
	if tc["type"] != "function" || tc["name"] != "read_file" {
		t.Fatalf("unexpected repaired tool_choice: %#v", tc)
	}

	mValid := map[string]any{"tool_choice": map[string]any{"type": "function", "name": "read_file"}}
	if SanitizeToolChoice(mValid) {
		t.Fatal("valid tool_choice should not be modified")
	}
	mChatShaped := map[string]any{"tool_choice": map[string]any{"function": map[string]any{"name": " read_file "}}}
	if !SanitizeToolChoice(mChatShaped) {
		t.Fatal("expected Chat-shaped tool_choice missing type repaired")
	}
	tcChat := mChatShaped["tool_choice"].(map[string]any)
	if tcChat["type"] != "function" || tcChat["name"] != "read_file" {
		t.Fatalf("unexpected repaired Chat-shaped tool_choice: %#v", tcChat)
	}
	if _, hasFn := tcChat["function"]; hasFn {
		t.Fatalf("expected nested function key removed after repair: %#v", tcChat)
	}
	mWhitespace := map[string]any{"tool_choice": map[string]any{"type": " function ", "name": " ls "}}
	if !SanitizeToolChoice(mWhitespace) {
		t.Fatal("expected whitespace in tool_choice type/name trimmed")
	}
	tcWS := mWhitespace["tool_choice"].(map[string]any)
	if tcWS["type"] != "function" || tcWS["name"] != "ls" {
		t.Fatalf("unexpected trimmed tool_choice: %#v", tcWS)
	}
	mStr := map[string]any{"tool_choice": "auto"}
	if SanitizeToolChoice(mStr) {
		t.Fatal("string tool_choice should not be modified")
	}
}

func TestStripIncludeValue(t *testing.T) {
	m := map[string]any{"include": []any{"reasoning.encrypted_content", "OUTPUT.ENCRYPTED_CONTENT"}}
	if !StripIncludeValue(m, "output.encrypted_content") {
		t.Fatal("expected output.encrypted_content stripped")
	}
	inc := m["include"].([]any)
	if len(inc) != 1 || inc[0] != "reasoning.encrypted_content" {
		t.Fatalf("unexpected remaining include: %#v", inc)
	}
	if StripIncludeValue(m, "output.encrypted_content") {
		t.Fatal("expected second pass to be no-op")
	}

	mOnly := map[string]any{"include": []any{"output.encrypted_content"}}
	if !StripIncludeValue(mOnly, "output.encrypted_content") {
		t.Fatal("expected single-item include stripped")
	}
	if _, has := mOnly["include"]; has {
		t.Fatalf("expected empty include deleted, got %#v", mOnly["include"])
	}

	mEmpty := map[string]any{"include": []any{}}
	if !StripIncludeValue(mEmpty, "output.encrypted_content") {
		t.Fatal("expected pre-existing empty include [] deleted")
	}
	if _, has := mEmpty["include"]; has {
		t.Fatalf("expected empty include deleted, got %#v", mEmpty["include"])
	}
}
