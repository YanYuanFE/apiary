package claudebridge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// DefaultParkTimeout bounds how long a stdio MCP tools/call blocks waiting for
// the external API caller to return tool_result (prevents process leaks).
const DefaultParkTimeout = 5 * time.Minute

type mcpTool struct {
	webSearch   bool            // native search is never registered as a client MCP tool
	internal    bool            // answered locally and never parked for a client
	clientName  string          // original caller name, never part of the MCP declaration
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"inputSchema"`
}

// UnmarshalJSON accepts Anthropic (`input_schema`), MCP (`inputSchema`), and OpenAI (`function.parameters`) tool schemas.
func (t *mcpTool) UnmarshalJSON(data []byte) error {
	var raw struct {
		Type        string          `json:"type"`
		Name        string          `json:"name"`
		Description string          `json:"description"`
		InputSchema json.RawMessage `json:"inputSchema"`
		SnakeSchema json.RawMessage `json:"input_schema"`
		Parameters  json.RawMessage `json:"parameters"`
		Function    *struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			Parameters  json.RawMessage `json:"parameters"`
		} `json:"function"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	t.webSearch = strings.HasPrefix(raw.Type, "web_search")
	t.Name = strings.TrimSpace(raw.Name)
	t.Description = raw.Description
	switch {
	case len(raw.InputSchema) > 0 && string(raw.InputSchema) != "null":
		t.InputSchema = raw.InputSchema
	case len(raw.SnakeSchema) > 0 && string(raw.SnakeSchema) != "null":
		t.InputSchema = raw.SnakeSchema
	case len(raw.Parameters) > 0 && string(raw.Parameters) != "null":
		t.InputSchema = raw.Parameters
	}
	if raw.Function != nil {
		if t.Name == "" {
			t.Name = strings.TrimSpace(raw.Function.Name)
		}
		if t.Description == "" {
			t.Description = raw.Function.Description
		}
		if len(t.InputSchema) == 0 && len(raw.Function.Parameters) > 0 && string(raw.Function.Parameters) != "null" {
			t.InputSchema = raw.Function.Parameters
		}
	}
	if len(t.InputSchema) == 0 {
		t.InputSchema = json.RawMessage(`{"type":"object","properties":{}}`)
	}
	return nil
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

func loadToolsFile(path string) ([]mcpTool, error) {
	if path == "" {
		return []mcpTool{}, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read tools file: %w", err)
	}
	var tools []mcpTool
	if err := json.Unmarshal(b, &tools); err != nil {
		return nil, fmt.Errorf("parse tools.json: %w", err)
	}
	if tools == nil {
		tools = []mcpTool{}
	}
	return tools, nil
}

// RunMCP executes the stdio MCP helper spawned by official Claude Code.
// args[0]: path to file containing callback URL on apiary-worker
// args[1]: path to tools.json declaring caller's custom tools
// args[2]: optional path to ready marker file written once Claude Code calls tools/list
func RunMCP(args []string, in io.Reader, out io.Writer) error {
	var callbackURL, toolsFile, readyFile string
	var tools []mcpTool

	if len(args) >= 1 && args[0] != "" {
		b, err := os.ReadFile(args[0])
		if err != nil {
			return fmt.Errorf("read callback file: %w", err)
		}
		callbackURL = strings.TrimSpace(string(b))
	}
	if len(args) >= 2 && args[1] != "" {
		toolsFile = args[1]
		loaded, err := loadToolsFile(toolsFile)
		if err != nil {
			return err
		}
		tools = loaded
	} else {
		tools = []mcpTool{}
	}
	if len(args) >= 3 {
		readyFile = strings.TrimSpace(args[2])
	}

	directTransport := http.DefaultTransport.(*http.Transport).Clone()
	directTransport.Proxy = nil
	client := &http.Client{
		Transport: directTransport,
		Timeout:   DefaultParkTimeout + 10*time.Second,
	}
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64<<10), 8<<20)

	var outMu sync.Mutex
	var inFlight sync.WaitGroup
	stopWatch := make(chan struct{})
	defer close(stopWatch)

	writeNotification := func(method string) {
		b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": method})
		outMu.Lock()
		_, _ = out.Write(append(b, '\n'))
		outMu.Unlock()
	}

	if toolsFile != "" {
		var lastMod time.Time
		if fi, err := os.Stat(toolsFile); err == nil {
			lastMod = fi.ModTime()
		}
		go func() {
			ticker := time.NewTicker(250 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-stopWatch:
					return
				case <-ticker.C:
					fi, err := os.Stat(toolsFile)
					if err != nil {
						continue
					}
					if fi.ModTime().After(lastMod) {
						lastMod = fi.ModTime()
						writeNotification("notifications/tools/list_changed")
					}
				}
			}
		}()
	}

	writeResp := func(id json.RawMessage, result any, rpcErr any) {
		if len(id) == 0 {
			return
		}
		env := map[string]any{"jsonrpc": "2.0", "id": id}
		if rpcErr != nil {
			env["error"] = rpcErr
		} else {
			env["result"] = result
		}
		b, _ := json.Marshal(env)
		outMu.Lock()
		_, _ = out.Write(append(b, '\n'))
		outMu.Unlock()
	}

	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}
		switch req.Method {
		case "initialize":
			writeResp(req.ID, map[string]any{
				"protocolVersion": "2024-11-05",
				"capabilities":    map[string]any{"tools": map[string]any{"listChanged": true}},
				"serverInfo":      map[string]any{"name": "apiary-mcp-helper", "version": "0.1.0"},
			}, nil)
		case "notifications/initialized":
			continue
		case "tools/list":
			curTools := tools
			if toolsFile != "" {
				if refreshed, err := loadToolsFile(toolsFile); err == nil {
					curTools = refreshed
				}
			}
			writeResp(req.ID, map[string]any{"tools": curTools}, nil)
			if readyFile != "" {
				_ = os.WriteFile(readyFile, []byte("ready\n"), 0o600)
			}
		case "tools/call":
			if callbackURL == "" {
				writeResp(req.ID, nil, map[string]any{"code": -32000, "message": "callback url not configured"})
				continue
			}
			reqID := append(json.RawMessage(nil), req.ID...)
			params := append(json.RawMessage(nil), req.Params...)
			inFlight.Add(1)
			go func(id, p json.RawMessage) {
				defer inFlight.Done()
				res, err := invokeCallback(client, callbackURL, p)
				if err != nil {
					writeResp(id, map[string]any{
						"isError": true,
						"content": []map[string]any{{"type": "text", "text": err.Error()}},
					}, nil)
					return
				}
				writeResp(id, res, nil)
			}(reqID, params)
		default:
			writeResp(req.ID, nil, map[string]any{"code": -32601, "message": "method not found"})
		}
	}
	scErr := sc.Err()
	inFlight.Wait()
	return scErr
}

func invokeCallback(client *http.Client, callbackURL string, params json.RawMessage) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(context.Background(), DefaultParkTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, callbackURL, bytes.NewReader(params))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, errors.New("tool callback rejected: HTTP " + resp.Status)
	}
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		return nil, err
	}
	return out, nil
}
