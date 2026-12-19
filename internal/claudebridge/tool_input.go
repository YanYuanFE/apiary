package claudebridge

import (
	"bytes"
	"encoding/json"
	"strings"
	"time"
)

// The CLI may wait for the first MCP result before it writes the assistant
// message. Allow a sibling one extra window to finish streaming its input,
// then return the runnable calls and carry the others to the next reply.
const callFirst = 500 * time.Millisecond

type inputBlock struct {
	call    ToolCallEvent
	partial strings.Builder
}

type toolInputTrace struct {
	blocks  map[[2]int]*inputBlock
	byID    map[string]ToolCallEvent
	message map[string]string
	order   []string
}

func (t *toolInputTrace) record(msg string, call ToolCallEvent) {
	if call.CallID == "" {
		return
	}
	if t.byID == nil {
		t.byID = make(map[string]ToolCallEvent)
		t.message = make(map[string]string)
	}
	id := call.CallID
	if _, ok := t.byID[id]; !ok {
		t.order = append(t.order, id)
	}
	if msg != "" {
		t.message[id] = msg
	}
	b := bytes.TrimSpace(call.Arguments)
	if len(b) == 0 || b[0] != '{' || !json.Valid(b) {
		call.Arguments = t.byID[id].Arguments
	}
	if call.Name == "" {
		call.Name = t.byID[id].Name
	}
	t.byID[id] = call
}

func (t *toolInputTrace) observe(e tapEvent) {
	key := [2]int{e.stream, e.index}
	switch e.kind {
	case "tool_use":
		if t.blocks == nil {
			t.blocks = make(map[[2]int]*inputBlock)
		}
		call := ToolCallEvent{CallID: e.callID, Name: e.name}
		t.record(e.msgID, call)
		call.Arguments = e.input
		t.blocks[key] = &inputBlock{call: call}
	case "input_json_delta":
		if b := t.blocks[key]; b != nil {
			b.partial.WriteString(e.text)
		}
	case "content_block_stop":
		if b := t.blocks[key]; b != nil {
			if b.partial.Len() > 0 {
				b.call.Arguments = json.RawMessage(b.partial.String())
			}
			t.record(e.msgID, b.call)
			delete(t.blocks, key)
		}
	}
}

// The order in which Claude Code asks MCP can differ from the order of
// declarations. Only declarations of this message, for tools actually
// offered by the client, can stand in for a callback that hasn't arrived.
func (t *toolInputTrace) batch(calls []ToolCallEvent, offered map[string]string, late lateMessage) (ready, waiting []ToolCallEvent, msg string) {
	received := make(map[string]ToolCallEvent, len(calls))
	complete := true
	for _, c := range calls {
		received[c.CallID] = c
		if _, known := t.byID[c.CallID]; !known {
			complete = false
		}
		if msg == "" {
			msg = t.message[c.CallID]
		}
	}
	add := func(c ToolCallEvent) {
		raw := bytes.TrimSpace(c.Arguments)
		if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
			c.Arguments = t.byID[c.CallID].Arguments
		}
		if len(c.Arguments) == 0 {
			waiting = append(waiting, c)
		} else {
			ready = append(ready, c)
		}
	}
	for _, id := range t.order {
		if c, ok := received[id]; ok {
			if complete {
				add(c)
				delete(received, id)
			}
			continue
		}
		if msg == "" || t.message[id] != msg || late.skipSibling(msg, id) {
			continue
		}
		c := t.byID[id]
		if strings.HasPrefix(c.Name, mcpPrefix) && len(c.Arguments) > 0 {
			if name, ok := resolveClientToolName(offered, c.Name); ok && name != "" {
				c.Name = name
				add(c)
			}
		}
	}
	for _, c := range calls {
		if _, ok := received[c.CallID]; ok {
			add(c)
			delete(received, c.CallID)
		}
	}
	return
}

// The same parked channel works whether the client or the MCP callback
// arrives first. Reserving the channel and admitting callbacks take the
// same session lock so a late arrival cannot create a second slot.
type expectedCall struct {
	name string
	pc   *ParkedCall
}

func (s *TUISession) acceptsCallback() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return !s.closed && (s.acceptingTools || len(s.anticipated) > 0)
}

// Subsequent requests may offer a different set of tools. A callback
// reserved by the preceding reply still uses that declaration's alias.
func (s *TUISession) callbackName(id, alias string) (string, bool) {
	s.mu.Lock()
	reserved, ok := s.anticipated[id]
	s.mu.Unlock()
	if ok {
		expected := toolAlias(reserved.name)
		if alias == expected || alias == mcpPrefix+expected {
			return reserved.name, true
		}
		if rest, hasMCP := strings.CutPrefix(reserved.name, "mcp__"); hasMCP && strings.Contains(rest, "__") {
			if alias == rest || alias == mcpPrefix+rest {
				return reserved.name, true
			}
		}
		return reserved.name, false
	}
	return s.clientToolName(alias)
}

func (s *TUISession) parkCallback(pool *SlotPool, call ToolCallEvent, cancel func()) (*ParkedCall, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errTurnNotWaiting
	}
	if reserved, ok := s.anticipated[call.CallID]; ok {
		if reserved.name != call.Name {
			return nil, errTurnNotWaiting
		}
		delete(s.anticipated, call.CallID)
		return reserved.pc, nil
	}
	if !s.acceptingTools {
		return nil, errTurnNotWaiting
	}
	pc, err := pool.ParkLease(call.CallID, s.SessionID, s.activeLease, cancel)
	if err != nil {
		return nil, err
	}
	select {
	case s.toolCallCh <- call:
		s.parkedAt.Store(time.Now().UnixNano())
		return pc, nil
	default:
		pool.UnparkIfCurrent(call.CallID, pc)
		return nil, errTurnNotWaiting
	}
}

// Called under s.mu after draining the callbacks already admitted.
func (s *TUISession) reserveSiblings(calls, ready, waiting []ToolCallEvent) error {
	if s.activeLease != nil {
		pool := s.activeLease.pool
		actual := make(map[string]bool, len(calls))
		for _, c := range calls {
			actual[c.CallID] = true
		}
		for _, c := range ready {
			if actual[c.CallID] {
				continue
			}
			pc, err := pool.parkInternal(c.CallID, s.SessionID, s.activeLease, false, nil, s.done)
			if err != nil {
				return err
			}
			if s.anticipated == nil {
				s.anticipated = make(map[string]expectedCall)
			}
			s.anticipated[c.CallID] = expectedCall{c.Name, pc}
		}
		pool.deferCalls(s.SessionID, waiting, true)
	}
	s.deferred = waiting
	s.acceptingTools = false
	s.parkedAt.Store(time.Now().UnixNano())
	return nil
}
