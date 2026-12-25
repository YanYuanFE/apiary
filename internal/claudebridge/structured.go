package claudebridge

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Structured output is a private MCP tool in interactive mode. Print mode
// uses Claude's built-in --json-schema. Both validate the final value here.
type structuredOutput struct {
	tool      mcpTool
	validator *jsonschema.Schema
	mu        sync.Mutex
	answer    string
}

type localRefsOnly struct{}

func (localRefsOnly) Load(string) (any, error) {
	return nil, errors.New("external JSON schema references are unsupported")
}

func (t *CanonicalTurn) configureOutput() error {
	var format struct {
		Type   string
		Schema json.RawMessage
		Nested struct{ Schema json.RawMessage } `json:"json_schema"`
	}
	if json.Unmarshal(t.OutputSchema, &format) != nil {
		return errors.New("invalid output format")
	}
	raw := format.Schema
	switch format.Type {
	case "json_object":
		raw = json.RawMessage(`{"type":"object"}`)
	case "json_schema":
		if len(raw) == 0 {
			raw = format.Nested.Schema
		}
	default:
		return nil
	}
	var rawObj map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if dec.Decode(&rawObj) != nil || rawObj == nil {
		return errors.New("expected an object for the output JSON schema")
	}
	if provider.NormalizeJSONSchema(rawObj) {
		if normalized, merr := json.Marshal(rawObj); merr == nil {
			raw = normalized
		}
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return err
	}
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft7)
	compiler.UseLoader(localRefsOnly{})
	const location = "urn:output.json"
	if err := compiler.AddResource(location, doc); err != nil {
		return err
	}
	schema, err := compiler.Compile(location)
	if err != nil {
		return fmt.Errorf("invalid output schema: %w", err)
	}
	// Claude CLI uses draft-07 and rejects a root declaration for later drafts.
	delete(rawObj, "$schema")
	cliSchema, _ := json.Marshal(rawObj)
	used := make(map[string]bool)
	for _, tool := range t.Tools {
		used[tool.Name] = true
	}
	name := "StructuredOutput"
	for n := 2; used[name]; n++ {
		name = fmt.Sprintf("StructuredOutput%d", n)
	}
	t.structured = &structuredOutput{tool: mcpTool{internal: true, Name: name, InputSchema: cliSchema, Description: "Submit your final JSON answer by calling this tool once after all other work. Pass the answer as its arguments."}, validator: schema}
	return nil
}

func (t *CanonicalTurn) interactiveTools() []mcpTool {
	if t.structured == nil {
		return t.Tools
	}
	return append(t.Tools[:len(t.Tools):len(t.Tools)], t.structured.tool)
}

func (o *structuredOutput) validate(raw []byte) error {
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return err
	}
	return o.validator.Validate(value)
}

func (s *TUISession) handleStructuredOutput(w http.ResponseWriter, name string, args json.RawMessage) bool {
	s.mu.Lock()
	o := s.structured
	s.mu.Unlock()
	if o == nil || strings.TrimPrefix(name, mcpPrefix) != o.tool.Name {
		return false
	}
	err := o.validate(args)
	msg := "Final answer accepted."
	if err != nil {
		msg = "Correct the following schema error and call this tool again. " + err.Error()
	} else {
		o.mu.Lock()
		o.answer = string(args)
		o.mu.Unlock()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"isError": err != nil, "content": []map[string]string{{"type": "text", "text": msg}}})
	return true
}

func (o *structuredOutput) result() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.answer
}
