package claudebridge

// Preserve block order across streaming, buffered and shared replies.
type replyBlock struct {
	kind, text, signature string
	estimated             int
}

func (r *TurnResult) billableUsage() UsageMetrics {
	if r.billed != nil {
		return *r.billed
	}
	return r.Usage
}

func (r *TurnResult) replyBlocks() []replyBlock {
	if len(r.blocks) != 0 {
		return r.blocks
	}
	var blocks []replyBlock
	if r.Thinking != "" || r.ThinkingSig != "" {
		blocks = append(blocks, replyBlock{kind: "thinking", text: r.Thinking, signature: r.ThinkingSig})
	}
	for _, data := range r.RedactedThinking {
		blocks = append(blocks, replyBlock{kind: "redacted_thinking", text: data})
	}
	if r.Text != "" || (len(blocks) == 0 && len(r.ToolCalls) == 0) {
		blocks = append(blocks, replyBlock{kind: "text", text: r.Text})
	}
	return blocks
}

func (b replyBlock) content() map[string]any {
	switch b.kind {
	case "thinking":
		return map[string]any{"type": "thinking", "thinking": b.text, "signature": b.signature}
	case "redacted_thinking":
		return map[string]any{"type": "redacted_thinking", "data": b.text}
	default:
		return map[string]any{"type": "text", "text": b.text}
	}
}

func (s *sseWriter) writeBlocks(blocks []replyBlock) {
	for _, b := range blocks {
		switch b.kind {
		case "thinking":
			s.closeBlock()
			if b.estimated > 0 {
				s.WriteProgress(b.estimated)
			}
			s.WriteThinkingDelta(b.text)
			s.WriteSignatureDelta(b.signature)
		case "redacted_thinking":
			s.WriteRedacted(b.text)
		case "text":
			s.WriteTextDelta(b.text)
		}
	}
}

func (s *sseWriter) closeBlock() {
	if !s.textOpened && !s.thinkOpened {
		return
	}
	s.writeEvent("content_block_stop", map[string]any{"type": "content_block_stop", "index": s.blockIdx})
	s.blockIdx++
	s.thinkOpened, s.textOpened, s.sigEmitted = false, false, false
}

func (s *sseWriter) startThinking() {
	if s.thinkOpened && !s.sigEmitted {
		return
	}
	s.closeBlock()
	s.thinkOpened = true
	s.writeEvent("content_block_start", map[string]any{
		"type": "content_block_start", "index": s.blockIdx,
		"content_block": replyBlock{kind: "thinking"}.content(),
	})
}

func (s *sseWriter) WriteProgress(tokens int) {
	if s.kind != EndpointMessages {
		return
	}
	s.ensureStarted()
	s.startThinking()
	s.writeEvent("content_block_delta", map[string]any{
		"type": "content_block_delta", "index": s.blockIdx,
		"delta": map[string]any{"type": "thinking_delta", "thinking": "", "estimated_tokens": tokens},
	})
}

func (s *sseWriter) WriteRedacted(data string) {
	if s.kind != EndpointMessages {
		return
	}
	s.ensureStarted()
	s.closeBlock()
	s.writeEvent("content_block_start", map[string]any{
		"type": "content_block_start", "index": s.blockIdx,
		"content_block": replyBlock{kind: "redacted_thinking", text: data}.content(),
	})
	s.writeEvent("content_block_stop", map[string]any{"type": "content_block_stop", "index": s.blockIdx})
	s.blockIdx++
	s.redacted++
}
