package gateway

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"strings"

	"github.com/apiary-dev/apiary/internal/provider"
)

// Magpie's Responses envelope is a transport encoding for Claude's own
// signature. A native Responses provider cannot consume it.
const claudeEnvelope = "magpie-claude1:"

func carryClaudeBlock(block any) string {
	b, _ := json.Marshal(block)
	return claudeEnvelope + base64.StdEncoding.EncodeToString(b)
}

func readClaudeBlock(item map[string]any) map[string]any {
	s, _ := item["encrypted_content"].(string)
	body, ok := strings.CutPrefix(s, claudeEnvelope)
	if !ok {
		return nil
	}
	b, err := base64.StdEncoding.DecodeString(body)
	var block map[string]any
	if err != nil || decodeWire(b, &block) != nil {
		return nil
	}
	switch block["type"] {
	case "thinking":
		text, _ := block["thinking"].(string)
		if sig, _ := block["signature"].(string); sig != "" {
			return map[string]any{"type": "thinking", "thinking": text, "signature": sig}
		}
	case "redacted_thinking":
		if data, _ := block["data"].(string); data != "" {
			return block
		}
	}
	return nil
}

func stripClaudeBlocks(body []byte) []byte {
	if !bytes.Contains(body, []byte(claudeEnvelope)) && !bytes.Contains(body, []byte(`\u`)) {
		return body
	}
	var q map[string]json.RawMessage
	var items []json.RawMessage
	if json.Unmarshal(body, &q) != nil || json.Unmarshal(q["input"], &items) != nil {
		return body
	}
	out := items[:0]
	changed := false
	for _, raw := range items {
		var item struct {
			Type             string
			Encrypted        string `json:"encrypted_content"`
			Summary, Content json.RawMessage
		}
		if json.Unmarshal(raw, &item) == nil && item.Type == "reasoning" && strings.HasPrefix(item.Encrypted, claudeEnvelope) {
			changed = true
			var summary, content []json.RawMessage
			_ = json.Unmarshal(item.Summary, &summary)
			_ = json.Unmarshal(item.Content, &content)
			if len(summary)+len(content) == 0 {
				continue
			}
			var fields map[string]json.RawMessage
			_ = json.Unmarshal(raw, &fields)
			delete(fields, "encrypted_content")
			raw, _ = json.Marshal(fields)
		}
		out = append(out, raw)
	}
	if !changed {
		return body
	}
	q["input"], _ = json.Marshal(out)
	b, _ := json.Marshal(q)
	return b
}

// Each Messages block has its own signature. A signature alone still
// represents a reasoning item, without a visible summary part.
func (c *irCollector) messagesThinking(b map[string]any) {
	if c.from == provider.ProtocolResponses && len(c.items) > 0 {
		if prev := c.items[len(c.items)-1]; prev.kind == "reasoning" {
			c.endItem(prev)
		}
	}
	if b["type"] == "redacted_thinking" {
		if c.from == provider.ProtocolResponses {
			c.ensureStarted()
			item := c.beginItem("reasoning", nil)
			item.encrypted = carryClaudeBlock(b)
			c.endItem(item)
		}
		return
	}
	text, _ := b["thinking"].(string)
	c.onThinking(text)
	c.messagesSignature(b)
}

func (c *irCollector) messagesSignature(b map[string]any) {
	if sig, _ := b["signature"].(string); c.from == provider.ProtocolResponses && sig != "" {
		c.ensureStarted()
		c.beginItem("reasoning", nil).signature.WriteString(sig)
	}
}
