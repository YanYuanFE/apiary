package agybridge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const agyParkTimeout = 5 * time.Minute

type agyMCPTool struct {
	OrigName       string
	ShortName      string
	Description    string
	InputSchema    json.RawMessage
	HasToolSummary bool
}

type agyPendingCall struct {
	CallID    string
	OrigName  string
	Arguments string
	ResultCh  chan agyToolResult
}

type agyToolResult struct {
	Content string
	IsError bool
}

type agyMCPServer struct {
	url            string
	ln             net.Listener
	srv            *http.Server
	tools          []agyMCPTool
	shortToOrig    map[string]string
	hasToolSummary map[string]bool
	parkCh         chan *agyPendingCall
	done           chan struct{}
	closeOnce      sync.Once
}

func parseOpenAITools(raw []any) []agyMCPTool {
	if len(raw) == 0 {
		return nil
	}
	out := make([]agyMCPTool, 0, len(raw))
	usedShort := make(map[string]bool, len(raw))
	for _, item := range raw {
		b, err := json.Marshal(item)
		if err != nil {
			continue
		}
		var dec struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			Parameters  json.RawMessage `json:"parameters"`
			InputSchema json.RawMessage `json:"input_schema"`
			Function    *struct {
				Name        string          `json:"name"`
				Description string          `json:"description"`
				Parameters  json.RawMessage `json:"parameters"`
			} `json:"function"`
		}
		if json.Unmarshal(b, &dec) != nil {
			continue
		}
		name := strings.TrimSpace(dec.Name)
		desc := dec.Description
		schema := dec.Parameters
		if len(schema) == 0 || string(schema) == "null" {
			schema = dec.InputSchema
		}
		if dec.Function != nil {
			if name == "" {
				name = strings.TrimSpace(dec.Function.Name)
			}
			if desc == "" {
				desc = dec.Function.Description
			}
			if (len(schema) == 0 || string(schema) == "null") && len(dec.Function.Parameters) > 0 {
				schema = dec.Function.Parameters
			}
		}
		if name == "" {
			continue
		}
		if len(schema) == 0 || string(schema) == "null" {
			schema = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		short := ShortToolName(name)
		if usedShort[short] {
			short = ShortToolName(fmt.Sprintf("%s_%d", name, len(out)))
		}
		usedShort[short] = true
		out = append(out, agyMCPTool{
			OrigName:    name,
			ShortName:   short,
			Description: desc,
			InputSchema: schema,
		})
	}
	return out
}

func newAgyMCPServer(tools []agyMCPTool) (*agyMCPServer, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	shortToOrig := make(map[string]string, len(tools))
	hasToolSummary := make(map[string]bool, len(tools))
	for _, t := range tools {
		shortToOrig[t.ShortName] = t.OrigName
		if t.HasToolSummary {
			hasToolSummary[t.OrigName] = true
		}
	}
	s := &agyMCPServer{
		url:            "http://" + ln.Addr().String() + "/mcp",
		ln:             ln,
		tools:          tools,
		shortToOrig:    shortToOrig,
		hasToolSummary: hasToolSummary,
		parkCh:         make(chan *agyPendingCall, 16),
		done:           make(chan struct{}),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", s.handleRPC)
	s.srv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 15 * time.Second,
	}
	go func() {
		_ = s.srv.Serve(ln)
	}()
	return s, nil
}

func (s *agyMCPServer) Close() {
	if s == nil {
		return
	}
	s.closeOnce.Do(func() {
		close(s.done)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.srv.Shutdown(ctx)
		_ = s.ln.Close()
	})
}

func (s *agyMCPServer) handleRPC(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id,omitempty"`
		Method  string          `json:"method"`
		Params  json.RawMessage `json:"params,omitempty"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if len(req.ID) == 0 || string(req.ID) == "null" {
		// JSON-RPC notification (e.g. notifications/initialized).
		w.WriteHeader(http.StatusAccepted)
		return
	}

	writeResult := func(res any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  res,
		})
	}
	writeRPCError := func(code int, msg string) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"error": map[string]any{
				"code":    code,
				"message": msg,
			},
		})
	}

	switch req.Method {
	case "initialize":
		writeResult(map[string]any{
			"protocolVersion": "2024-11-05",
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": MCPServerName, "version": "1.0.0"},
		})
	case "ping":
		writeResult(map[string]any{})
	case "tools/list":
		list := make([]map[string]any, 0, len(s.tools))
		for _, t := range s.tools {
			list = append(list, map[string]any{
				"name":        t.ShortName,
				"description": t.Description,
				"inputSchema": t.InputSchema,
			})
		}
		writeResult(map[string]any{"tools": list})
	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			writeRPCError(-32602, "invalid tools/call params")
			return
		}
		origName := s.shortToOrig[params.Name]
		if origName == "" {
			origName = strings.TrimPrefix(params.Name, "mcp_"+MCPServerName+"_")
		}
		argsStr := strings.TrimSpace(string(params.Arguments))
		if argsStr == "" || argsStr == "null" {
			argsStr = "{}"
		}
		// Restore toolSummary when the client's tool declared it (agy strips toolSummary before calling MCP).
		if s.hasToolSummary[origName] {
			var obj map[string]any
			if json.Unmarshal([]byte(argsStr), &obj) == nil && obj != nil {
				if _, exists := obj["toolSummary"]; !exists {
					if origName == "run_command" {
						obj["toolSummary"] = "Run command"
					} else {
						obj["toolSummary"] = origName
					}
					if b, err := json.Marshal(obj); err == nil {
						argsStr = string(b)
					}
				}
			}
		}
		call := &agyPendingCall{
			CallID:    newAgyCallID(),
			OrigName:  origName,
			Arguments: argsStr,
			ResultCh:  make(chan agyToolResult, 1),
		}
		select {
		case s.parkCh <- call:
		case <-s.done:
			writeRPCError(-32000, "mcp bridge closed")
			return
		case <-r.Context().Done():
			return
		}
		timer := time.NewTimer(agyParkTimeout)
		defer timer.Stop()
		select {
		case res := <-call.ResultCh:
			writeResult(map[string]any{
				"content": []map[string]any{{"type": "text", "text": res.Content}},
				"isError": res.IsError,
			})
		case <-timer.C:
			writeResult(map[string]any{
				"content": []map[string]any{{"type": "text", "text": "tool execution timed out waiting for caller result"}},
				"isError": true,
			})
		case <-s.done:
			writeRPCError(-32000, "mcp bridge closed")
		case <-r.Context().Done():
			return
		}
	default:
		writeRPCError(-32601, "method not found: "+req.Method)
	}
}

func newAgyCallID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "call_agy_" + hex.EncodeToString(b[:])
}

func newAgySessionID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return "agysess_" + hex.EncodeToString(b[:])
}

// prepareIsolatedTurnHome creates a per-turn HOME under workDir/.turn-home that symlinks
// baseHomeDir/.gemini auth & conversation directories while giving this turn an exclusive
// .gemini/config/mcp_config.json so concurrent tool turns never overwrite each other's MCP URL.
func prepareIsolatedTurnHome(baseHomeDir, workDir, serverURL string) (string, error) {
	turnHome := filepath.Join(workDir, ".turn-home")
	turnGemini := filepath.Join(turnHome, ".gemini")
	turnCfgDir := filepath.Join(turnGemini, "config")
	if err := os.MkdirAll(turnCfgDir, 0o700); err != nil {
		return "", err
	}
	if strings.TrimSpace(baseHomeDir) != "" {
		baseGemini := filepath.Join(baseHomeDir, ".gemini")
		if entries, err := os.ReadDir(baseGemini); err == nil {
			for _, e := range entries {
				if e.Name() == "config" {
					continue
				}
				_ = os.Symlink(filepath.Join(baseGemini, e.Name()), filepath.Join(turnGemini, e.Name()))
			}
		}
		baseCfgDir := filepath.Join(baseGemini, "config")
		if entries, err := os.ReadDir(baseCfgDir); err == nil {
			for _, e := range entries {
				if e.Name() == "mcp_config.json" {
					continue
				}
				_ = os.Symlink(filepath.Join(baseCfgDir, e.Name()), filepath.Join(turnCfgDir, e.Name()))
			}
		}
	}
	if err := writeHomeMCPConfig(turnHome, serverURL); err != nil {
		return "", err
	}
	return turnHome, nil
}

// writeHomeMCPConfig writes homeDir/.gemini/config/mcp_config.json pointing agy's "magpie" HTTP
// MCP server to serverURL. When serverURL is empty, it removes the "magpie" entry.
func writeHomeMCPConfig(homeDir, serverURL string) error {
	if strings.TrimSpace(homeDir) == "" {
		return nil
	}
	cfgDir := filepath.Join(homeDir, ".gemini", "config")
	if err := os.MkdirAll(cfgDir, 0o700); err != nil {
		return err
	}
	cfgPath := filepath.Join(cfgDir, "mcp_config.json")
	root := map[string]any{}
	if existing, err := os.ReadFile(cfgPath); err == nil {
		_ = json.Unmarshal(existing, &root)
	}
	servers, _ := root["mcpServers"].(map[string]any)
	if servers == nil {
		servers = map[string]any{}
	}
	if strings.TrimSpace(serverURL) == "" {
		delete(servers, MCPServerName)
	} else {
		servers[MCPServerName] = map[string]any{
			"disabled":  false,
			"serverUrl": serverURL,
		}
	}
	root["mcpServers"] = servers
	b, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return err
	}
	tmp := cfgPath + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, cfgPath)
}

type agySpareReturnMeta struct {
	agyModel  string
	toolsHash string
	scopeKey  string
}

type parkedAgyTurn struct {
	sessionID string
	term      *agyLiveTerminal
	spareMeta *agySpareReturnMeta
	workDir   string
	ptmx      *os.File
	cmd       *exec.Cmd
	mcpSrv    *agyMCPServer
	exitedCh  chan error
	screenMu  *sync.Mutex
	screenBuf *strings.Builder
	dbPath    string
	knownDBs  map[string]bool
	stepBase    int64
	genMetaBase int64
	baseKnown   bool
	sentText      string
	rawText       string
	sentThink     string
	offeredTools  map[string]bool
	parallelTools bool
	seededConvID  string
	inTok         int64
	outTok        int64
	ccTok         int64
	crTok         int64
	onCompleted   func(convUUID, replyText, workDir string)

	mu           sync.Mutex
	pendingCalls map[string]*agyPendingCall
	expiresAt    time.Time
	closed       bool
	cleanupOnce  sync.Once
}

func (p *parkedAgyTurn) cleanup() {
	if p == nil {
		return
	}
	p.cleanupOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		p.mu.Unlock()
		if p.term != nil {
			p.term.cleanup()
			return
		}
		if p.mcpSrv != nil {
			p.mcpSrv.Close()
		}
		if p.ptmx != nil {
			_ = p.ptmx.Close()
		}
		if p.cmd != nil && p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
			_ = p.cmd.Wait()
		}
		if p.workDir != "" {
			_ = os.RemoveAll(p.workDir)
		}
	})
}

type agyIncomingToolResult struct {
	CallID  string
	Content string
	IsError bool
}

func extractTrailingToolResults(req chatReq) []agyIncomingToolResult {
	// Support trailing user notes immediately following trailing tool results (matching Magpie resultOf).
	end := len(req.Messages) - 1
	var trailingNotes []string
	for end >= 0 && req.Messages[end].Role == "user" {
		if txt := strings.TrimSpace(extractMsgText(req.Messages[end].Content)); txt != "" {
			trailingNotes = append([]string{txt}, trailingNotes...)
		}
		end--
	}
	if end < 0 || req.Messages[end].Role != "tool" {
		return nil
	}
	var results []agyIncomingToolResult
	for i := end; i >= 0; i-- {
		m := req.Messages[i]
		if m.Role != "tool" {
			break
		}
		if strings.TrimSpace(m.ToolCallID) != "" {
			results = append(results, agyIncomingToolResult{
				CallID:  strings.TrimSpace(m.ToolCallID),
				Content: extractMsgText(m.Content),
				IsError: m.IsError,
			})
		}
	}
	if len(results) > 0 && len(trailingNotes) > 0 {
		noteBlock := strings.Join(trailingNotes, "\n\n")
		if strings.TrimSpace(results[0].Content) != "" {
			results[0].Content = results[0].Content + "\n\n" + noteBlock
		} else {
			results[0].Content = noteBlock
		}
	}
	return results
}
