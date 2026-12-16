package agybridge

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

type acpOption struct {
	ID, Category, Value, Name, ModelID string
	Options                            []acpOption
}

type acpSession struct {
	Meta struct {
		Antigravity struct{ Tier struct{ ID string } }
	} `json:"_meta"`
	ConfigOptions []acpOption
	Models        struct{ AvailableModels []acpOption }
	SessionID     string
}

func (session acpSession) offered() (out []provider.ModelOption) {
	if strings.TrimSpace(session.Meta.Antigravity.Tier.ID) == "" {
		return nil
	}
	seen := map[string]bool{}
	add := func(id, name string) {
		if !agyModelIDRe.MatchString(id) || seen[id] {
			return
		}
		seen[id] = true
		out = append(out, provider.ModelOption{ID: id, Name: firstNonEmpty(name, id), Family: provider.ModelPool(provider.ProviderAgy, id), Provider: provider.ProviderAgy})
	}
	var visit func([]acpOption)
	visit = func(items []acpOption) {
		for _, it := range items {
			if it.Value != "" {
				add(it.Value, it.Name)
			} else {
				visit(it.Options)
			}
		}
	}
	for _, opt := range session.ConfigOptions {
		if opt.Category == "model" || opt.ID == "model" {
			visit(opt.Options)
		}
	}
	for _, m := range session.Models.AvailableModels {
		add(firstNonEmpty(m.ModelID, m.ID), m.Name)
	}
	return out
}

// Some paid accounts also have an ineligible free tier. Only an ACP
// session with a serving tier and actual model choices can override that refusal.
func acpModels(ctx context.Context, bin string, env []string) []provider.ModelOption {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "apiary-agy-models-*")
	if err != nil {
		return nil
	}
	defer os.RemoveAll(dir)
	cmd := exec.CommandContext(ctx, bin, "acp")
	cmd.Dir = dir
	cmd.Env = env
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil
	}
	defer stdin.Close()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil
	}
	if cmd.Start() != nil {
		return nil
	}
	defer func() { cancel(); _ = cmd.Wait() }()
	// Close the pipe on timeout even if a helper inherited the write end.
	stop := context.AfterFunc(ctx, func() { _ = stdout.Close() })
	defer stop()
	enc := json.NewEncoder(stdin)
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(nil, 4<<20)
	rpc := func(id int, method string, params, result any) bool {
		if enc.Encode(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params}) != nil {
			return false
		}
		for scanner.Scan() {
			var reply struct {
				ID     int
				Result json.RawMessage
				Error  any
			}
			if json.Unmarshal(scanner.Bytes(), &reply) != nil || reply.ID != id {
				continue
			}
			return reply.Error == nil && json.Unmarshal(reply.Result, result) == nil
		}
		return false
	}
	var init struct {
		AgentCapabilities struct {
			Session struct{ Close any } `json:"sessionCapabilities"`
			Legacy  struct{ Close any } `json:"session_capabilities"`
		}
	}
	params := map[string]any{"protocolVersion": 1, "clientInfo": map[string]string{"name": "agy-tui", "version": "1"}, "clientCapabilities": map[string]any{"terminal": false, "fs": map[string]bool{"readTextFile": false, "writeTextFile": false}}}
	if !rpc(1, "initialize", params, &init) {
		return nil
	}
	var session acpSession
	if !rpc(2, "session/new", map[string]any{"cwd": dir, "mcpServers": []any{}}, &session) {
		return nil
	}
	caps := init.AgentCapabilities
	if session.SessionID != "" && (caps.Session.Close != nil && caps.Session.Close != false || caps.Legacy.Close != nil && caps.Legacy.Close != false) {
		timer := time.AfterFunc(250*time.Millisecond, cancel)
		defer timer.Stop()
		rpc(3, "session/close", map[string]string{"sessionId": session.SessionID}, new(any))
	}
	return session.offered()
}
