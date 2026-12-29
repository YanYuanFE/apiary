package agybridge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

func ParkTimeout() time.Duration { return agyDuration("AGY_TUI_PARK_TIMEOUT_MS", time.Hour) }

func FinalGrace() time.Duration { return agyDuration("AGY_TUI_FINAL_GRACE_MS", 30*time.Second) }

// parkWait returns FinalGrace() (capped at ParkTimeout()) when every parked call is
// StructuredOutput, preventing ~110 MB idle agy PTYs from leaking for an hour when callers
// consume structured output as their final answer without sending a follow-up tool_result
// (matching Magpie agy-tui 0.1.91 parkWait).
func parkWait(calls []*agyPendingCall) time.Duration {
	wait := ParkTimeout()
	if len(calls) == 0 {
		return wait
	}
	for _, c := range calls {
		if c == nil || c.OrigName != "StructuredOutput" {
			return wait
		}
	}
	return min(FinalGrace(), wait)
}

type agyMCPTool struct {
	OrigName       string
	ShortName      string
	Description    string
	InputSchema    json.RawMessage
	HasToolSummary bool
}

type agyPendingCall struct {
	cancelled <-chan struct{}
	CallID    string
	OrigName  string
	Arguments string
	ResultCh  chan agyToolResult
}

type agyToolResult struct {
	Blocks  []string
	IsError bool
}

type agyMCPServer struct {
	url         string
	ln          net.Listener
	srv         *http.Server
	tools       []agyMCPTool
	shortToOrig map[string]string
	stripped    map[string][]string
	parkCh      chan *agyPendingCall
	done        chan struct{}
	closeOnce   sync.Once
	toolsListed chan struct{}
	listedOnce  sync.Once
}

func (s *agyMCPServer) isToolsListed() bool {
	if s == nil {
		return true
	}
	select {
	case <-s.toolsListed:
		return true
	default:
		return false
	}
}

func newAgyMCPServer(tools []agyMCPTool) (*agyMCPServer, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	shortToOrig := make(map[string]string, len(tools))
	stripped := map[string][]string{}
	for _, t := range tools {
		shortToOrig[t.ShortName] = t.OrigName
		var schema struct{ Properties map[string]json.RawMessage }
		_ = json.Unmarshal(t.InputSchema, &schema)
		for _, key := range strippedArgs {
			if _, ok := schema.Properties[key]; ok || key == "toolSummary" && t.HasToolSummary {
				stripped[t.OrigName] = append(stripped[t.OrigName], key)
			}
		}
	}
	s := &agyMCPServer{
		url:         "http://" + ln.Addr().String() + "/mcp",
		ln:          ln,
		tools:       tools,
		shortToOrig: shortToOrig,
		stripped:    stripped,
		parkCh:      make(chan *agyPendingCall, 16),
		done:        make(chan struct{}),
		toolsListed: make(chan struct{}),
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
		s.listedOnce.Do(func() { close(s.toolsListed) })
	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil {
			writeRPCError(-32602, "invalid tools/call params")
			return
		}
		origName := s.clientName(params.Name)
		if _, ok := s.stripped[origName]; !ok {
			found := false
			for _, t := range s.tools {
				if t.OrigName == origName {
					found = true
					break
				}
			}
			if !found {
				writeRPCError(-32602, "unknown tool")
				return
			}
		}
		argsStr := strings.TrimSpace(string(params.Arguments))
		if argsStr == "" || argsStr == "null" {
			argsStr = "{}"
		}
		call := &agyPendingCall{
			CallID: newAgyCallID(), cancelled: r.Context().Done(),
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
		timer := time.NewTimer(ParkTimeout())
		defer timer.Stop()
		select {
		case res := <-call.ResultCh:
			content := make([]map[string]any, len(res.Blocks))
			for i, text := range res.Blocks {
				content[i] = map[string]any{"type": "text", "text": text}
			}
			writeResult(map[string]any{
				"content": content,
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

// prepareIsolatedTurnHome creates a per-turn HOME under workDir/.h that symlinks
// baseHomeDir entries (skipping .gemini/config/mcp_config.json) so concurrent tool turns
// never overwrite each other's MCP URL (matching Magpie sessionHome).
func prepareIsolatedTurnHome(baseHomeDir, workDir, serverURL string, tools []agyMCPTool) (string, error) {
	turnHome := filepath.Join(workDir, ".h")
	turnGemini := filepath.Join(turnHome, ".gemini")
	turnCfgDir := filepath.Join(turnGemini, "config")
	if err := os.MkdirAll(turnCfgDir, 0o700); err != nil {
		return "", err
	}
	if strings.TrimSpace(baseHomeDir) != "" {
		if entries, err := os.ReadDir(baseHomeDir); err == nil {
			for _, e := range entries {
				if e.Name() == ".gemini" || strings.HasPrefix(e.Name(), ".apiary-") {
					continue
				}
				src := filepath.Join(baseHomeDir, e.Name())
				if isPathAncestorOrSelf(src, workDir) {
					continue
				}
				_ = os.Symlink(src, filepath.Join(turnHome, e.Name()))
			}
		}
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
	if err := writeHomeMCPConfig(turnHome, serverURL, tools); err != nil {
		return "", err
	}
	return turnHome, nil
}

// writeHomeMCPConfig writes homeDir/.gemini/config/mcp_config.json pointing agy's "tools" HTTP
// MCP server to serverURL with eager tool loading and timeoutSeconds (matching Magpie mcpConfig).
// When serverURL is empty, it removes only managed entries without clobbering corrupt files.
func writeHomeMCPConfig(homeDir, serverURL string, tools []agyMCPTool) error {
	if strings.TrimSpace(homeDir) == "" {
		return nil
	}
	cfgDir := filepath.Join(homeDir, ".gemini", "config")
	if err := os.MkdirAll(cfgDir, 0o700); err != nil {
		return err
	}
	cfgPath := filepath.Join(cfgDir, "mcp_config.json")
	var root map[string]any
	if existing, err := os.ReadFile(cfgPath); err == nil {
		if err := json.Unmarshal(existing, &root); err != nil {
			if strings.TrimSpace(serverURL) == "" {
				return nil
			}
			root = nil
		}
	}
	if root == nil {
		if strings.TrimSpace(serverURL) == "" {
			return nil
		}
		root = map[string]any{}
	}
	servers, _ := root["mcpServers"].(map[string]any)
	if servers == nil {
		servers = map[string]any{}
	}
	delete(servers, "magpie") // old managed entry
	if strings.TrimSpace(serverURL) == "" {
		delete(servers, MCPServerName)
	} else {
		// Mirror Magpie mcpCallSeconds(): ParkTimeout + 600s safety margin so agy
		// never aborts a parked MCP call before Apiary's own park reaper expires.
		timeoutSec := int(math.Ceil(ParkTimeout().Seconds())) + 600
		if timeoutSec < 60 {
			timeoutSec = 60
		}
		entry := map[string]any{
			"disabled":       false,
			"serverUrl":      serverURL,
			"timeoutSeconds": timeoutSec,
		}
		if len(tools) > 0 {
			toolOpts := make(map[string]any, len(tools))
			for _, t := range tools {
				name := strings.TrimSpace(t.ShortName)
				if name == "" {
					name = strings.TrimSpace(t.OrigName)
				}
				if name != "" {
					toolOpts[name] = map[string]any{"eager": true}
				}
			}
			if len(toolOpts) > 0 {
				entry["tools"] = toolOpts
			}
		}
		servers[MCPServerName] = entry
	}
	root["mcpServers"] = servers
	b, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.%d.%d.tmp", cfgPath, os.Getpid(), time.Now().UnixNano())
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, cfgPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// cleanStaleManagedMCPConfig removes only confirmed Apiary loopback MCP entries
// (serverUrl starting with "http://127.0.0.1:") from homeDir/.gemini/config/mcp_config.json.
// Corrupt files, JSON null, or user-defined custom "tools"/"magpie" entries are left untouched.
func cleanStaleManagedMCPConfig(homeDir string) {
	if strings.TrimSpace(homeDir) == "" {
		return
	}
	cfgPath := filepath.Join(homeDir, ".gemini", "config", "mcp_config.json")
	existing, err := os.ReadFile(cfgPath)
	if err != nil {
		return
	}
	var root map[string]any
	if json.Unmarshal(existing, &root) != nil || root == nil {
		return
	}
	servers, ok := root["mcpServers"].(map[string]any)
	if !ok || servers == nil {
		return
	}
	changed := false
	for _, name := range []string{MCPServerName, "magpie"} {
		entry, ok := servers[name].(map[string]any)
		if !ok {
			continue
		}
		if rawURL, _ := entry["serverUrl"].(string); strings.HasPrefix(strings.TrimSpace(rawURL), "http://127.0.0.1:") {
			delete(servers, name)
			changed = true
		}
	}
	if !changed {
		return
	}
	root["mcpServers"] = servers
	b, err := json.MarshalIndent(root, "", "  ")
	if err != nil {
		return
	}
	tmp := fmt.Sprintf("%s.%d.%d.tmp", cfgPath, os.Getpid(), time.Now().UnixNano())
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return
	}
	if err := os.Rename(tmp, cfgPath); err != nil {
		_ = os.Remove(tmp)
	}
}

type agySpareReturnMeta struct {
	agyModel  string
	toolsHash string
	scopeKey  string
}

type parkedAgyTurn struct {
	reaper            *time.Timer
	release           func()
	held              []steerPart
	remaining         []transcriptCall
	batchKnown        bool
	awaitPlanner      bool
	batchStep         int64
	queued            []*agyPendingCall
	transcriptOffset  int64
	transcriptSize    int64
	transcriptUpdated time.Time
	transcriptStat    time.Time

	history      []chatMessage
	pendingOrder []*agyPendingCall
	cutHistory   bool

	logOffsets        map[string]int64
	warningBefore     string
	warningTailBefore string
	eligibility       eligibilityCheck
	lastLogRead       time.Time
	readPdf           bool
	sessionID     string
	term          *agyLiveTerminal
	spareMeta     *agySpareReturnMeta
	workDir       string
	ptmx          *os.File
	cmd           *exec.Cmd
	mcpSrv        *agyMCPServer
	exitedCh      chan error
	screenMu      *sync.Mutex
	screenBuf     *strings.Builder
	dbPath        string
	knownDBs      map[string]bool
	stepBase      int64
	genMetaBase   int64
	baseKnown     bool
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

func (p *parkedAgyTurn) releaseLease() {
	if p.release != nil {
		p.release()
		p.release = nil
	}
}

func (p *parkedAgyTurn) cleanup() {
	if p == nil {
		return
	}
	p.cleanupOnce.Do(func() {
		defer p.releaseLease()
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
	blocks      []toolBlock
	unsupported bool
	CallID      string
	Content     string
	IsError     bool
}
