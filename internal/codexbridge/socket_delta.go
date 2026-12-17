package codexbridge

import (
	"crypto/sha256"
	"encoding/json"
	"io"
	"strings"
)

// Hash canonical JSON, preserving numeric literals exactly. Only a complete
// input + output prefix permits sending a delta. Edits always send full input.
func socketDigest(input any) [32]byte {
	b, _ := json.Marshal(input)
	return sha256.Sum256(b)
}

// The client omits server-assigned metadata when replaying prior output.
// Work on copies so a failed match still sends the original, exact input.
func prefixDigest(input []any) [32]byte {
	items := make([]any, len(input))
	for i, v := range input {
		items[i] = canonicalItem(v, true)
	}
	return socketDigest(items)
}

func canonicalItem(v any, top bool) any {
	switch x := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, e := range x {
			if top && (k == "id" || k == "status" || k == "internal_chat_message_metadata_passthrough") || k == "annotations" || k == "logprobs" || e == nil {
				continue
			}
			if a, ok := e.([]any); ok && len(a) == 0 {
				continue
			}
			m[k] = canonicalItem(e, false)
		}
		return m
	case []any:
		a := make([]any, len(x))
		for i, e := range x {
			a[i] = canonicalItem(e, false)
		}
		return a
	default:
		return v
	}
}

// Keep only digests on an idle connection. The previous input must still
// match strictly. Only the last reply can have changed on its way back.
type socketOutputDigest struct {
	sum, withoutTurnID [32]byte
}

func (s *codexSocket) remember(id string, input, output []any) {
	s.previous = id
	s.inputLen = len(input)
	s.prefix = prefixDigest(input)
	s.output = make([]socketOutputDigest, len(output))
	for i, raw := range output {
		item := replayItem(raw)
		s.output[i].sum = socketDigest(item)
		// Check before canonicalization: even an extra null member
		// disqualifies this metadata from the one-way exception.
		orig, _ := raw.(map[string]any)
		md, _ := orig["metadata"].(map[string]any)
		if turn, _ := md["turn_id"].(string); len(md) == 1 && turn != "" {
			delete(item.(map[string]any), "metadata")
			s.output[i].withoutTurnID = socketDigest(item)
		}
	}
}

func (s *codexSocket) delta(input []any) []any {
	n := s.inputLen + len(s.output)
	if s.previous == "" || len(s.output) == 0 || len(input) <= n || prefixDigest(input[:s.inputLen]) != s.prefix {
		return nil
	}
	for i, want := range s.output {
		raw := input[s.inputLen+i]
		got := socketDigest(replayItem(raw))
		if got == want.sum {
			continue
		}
		m, _ := raw.(map[string]any)
		if m["metadata"] != nil || got != want.withoutTurnID {
			return nil
		}
	}
	return input[n:]
}

// A relay can add a message phase or reserialize function arguments.
// Keep custom tool inputs verbatim and preserve JSON number spellings.
func replayItem(raw any) any {
	item := canonicalItem(raw, true)
	m, _ := item.(map[string]any)
	switch m["type"] {
	case "message":
		delete(m, "phase")
	case "function_call":
		if args, ok := m["arguments"].(string); ok {
			d := json.NewDecoder(strings.NewReader(args))
			d.UseNumber()
			var value any
			if d.Decode(&value) == nil && d.Decode(new(any)) == io.EOF {
				if b, err := json.Marshal(value); err == nil {
					m["arguments"] = string(b)
				}
			}
		}
	}
	return item
}
