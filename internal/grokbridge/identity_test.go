package grokbridge

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestEnsureAgentIDPreservesExistingAndRepairsCorrupt(t *testing.T) {
	// 1. Existing valid on-disk agent_id must never be overwritten.
	existingDir := t.TempDir()
	const origAgent = "1d59406a-b63a-570d-a025-d91250cef610"
	if err := os.WriteFile(filepath.Join(existingDir, "agent_id"), []byte(origAgent+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got := EnsureAgentID(existingDir, "hv-grok-old", "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
	if got != origAgent {
		t.Fatalf("existing agent_id changed: got %q, want %q", got, origAgent)
	}
	rawDisk, _ := os.ReadFile(filepath.Join(existingDir, "agent_id"))
	if strings.TrimSpace(string(rawDisk)) != origAgent {
		t.Fatalf("disk agent_id overwritten: %q", string(rawDisk))
	}

	// 2. Fresh directory under concurrent calls seeds atomically from InstallationID.
	freshDir := t.TempDir()
	const seedUUID = "28E874C4-BEA9-4C09-AC14-22362C809E72"
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := EnsureAgentID(freshDir, "hv-grok-new", seedUUID)
			if id != strings.ToLower(seedUUID) {
				t.Errorf("concurrent EnsureAgentID = %q, want %q", id, strings.ToLower(seedUUID))
			}
			b, err := os.ReadFile(filepath.Join(freshDir, "agent_id"))
			if err != nil || strings.TrimSpace(string(b)) != strings.ToLower(seedUUID) {
				t.Errorf("concurrent disk read = %q (%v)", string(b), err)
			}
		}()
	}
	wg.Wait()

	// 3. Empty or corrupt/multi-line on-disk agent_id must be atomically repaired on disk and in memory.
	for _, bad := range []string{"", "   \n", "not-a-uuid", "1d59406a-b63a-570d-a025-d91250cef610\r\ninjected: bad"} {
		corruptDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(corruptDir, "agent_id"), []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		repaired := EnsureAgentID(corruptDir, "hv-grok-bad", seedUUID)
		if repaired != strings.ToLower(seedUUID) {
			t.Fatalf("corrupt %q: repaired=%q, want %q", bad, repaired, strings.ToLower(seedUUID))
		}
		diskAfter, err := os.ReadFile(filepath.Join(corruptDir, "agent_id"))
		if err != nil || strings.TrimSpace(string(diskAfter)) != strings.ToLower(seedUUID) {
			t.Fatalf("corrupt %q: disk not repaired, got %q (%v)", bad, string(diskAfter), err)
		}
	}
}

func TestGrokAccountIdentityHeadersAndConvIsolation(t *testing.T) {
	rawUUIDv7 := "0195a6c2-1234-7abc-9def-0123456789ab"

	type captured struct {
		hdr  http.Header
		body map[string]any
	}
	runAccount := func(t *testing.T, existingAgent string, cfg Config) []captured {
		t.Helper()
		dir := t.TempDir()
		authData, _ := json.Marshal(map[string]Credential{
			"https://auth.x.ai::test": {
				Key:       "xai-test-token",
				Email:     "grok@example.com",
				ExpiresAt: time.Now().Add(time.Hour),
			},
		})
		if err := os.WriteFile(filepath.Join(dir, "auth.json"), authData, 0o600); err != nil {
			t.Fatal(err)
		}
		if existingAgent != "" {
			if err := os.WriteFile(filepath.Join(dir, "agent_id"), []byte(existingAgent), 0o600); err != nil {
				t.Fatal(err)
			}
		}

		var got []captured
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var m map[string]any
			_ = json.Unmarshal(raw, &m)
			got = append(got, captured{hdr: r.Header.Clone(), body: m})
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"output\":[]}}\n\n"))
		}))
		defer upstream.Close()

		cfg.VolumeDir = dir
		cfg.BaseURL = upstream.URL
		cfg.HTTPClient = upstream.Client()
		h := NewWorkerHandler(cfg)

		for i := 0; i < 2; i++ {
			payload := `{"model":"grok-4.7","stream":true,"prompt_cache_key":"` + rawUUIDv7 + `","input":"hi"}`
			req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(payload))
			rec := httptest.NewRecorder()
			h.handleResponses(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
		}
		return got
	}

	const agentA = "c1b6c3a7-5b25-59cf-9c77-405606a88ce4"
	const installB = "d155a866-c879-4102-9ac3-b42c86028960"
	gotA := runAccount(t, agentA, Config{AccountID: "hv-grok-a", InstallationID: "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"})
	gotB := runAccount(t, "", Config{AccountID: "hv-grok-b", InstallationID: installB})

	// 1. Account A preserves its existing on-disk agent_id; Account B uses its seeded InstallationID.
	if gotA[0].hdr.Get("x-grok-agent-id") != agentA {
		t.Fatalf("account A x-grok-agent-id = %q, want %q", gotA[0].hdr.Get("x-grok-agent-id"), agentA)
	}
	if gotB[0].hdr.Get("x-grok-agent-id") != installB {
		t.Fatalf("account B x-grok-agent-id = %q, want %q", gotB[0].hdr.Get("x-grok-agent-id"), installB)
	}

	// 2. Per-request x-grok-req-id is a unique valid UUID on every call.
	reqID1 := gotA[0].hdr.Get("x-grok-req-id")
	reqID2 := gotA[1].hdr.Get("x-grok-req-id")
	if _, err := uuid.Parse(reqID1); err != nil {
		t.Fatalf("invalid x-grok-req-id: %q (%v)", reqID1, err)
	}
	if reqID1 == reqID2 {
		t.Fatalf("x-grok-req-id must be unique per request: %q", reqID1)
	}

	// 3. x-grok-conv-id == x-grok-session-id == body.prompt_cache_key; deterministic per account; isolated across accounts.
	convA1 := gotA[0].hdr.Get("x-grok-conv-id")
	convA2 := gotA[1].hdr.Get("x-grok-conv-id")
	convB1 := gotB[0].hdr.Get("x-grok-conv-id")
	if convA1 == "" || convA1 == rawUUIDv7 || convA1 != convA2 {
		t.Fatalf("account A conv-id invalid or non-deterministic: %q vs %q", convA1, convA2)
	}
	if gotA[0].hdr.Get("x-grok-session-id") != convA1 || gotA[0].body["prompt_cache_key"] != convA1 {
		t.Fatalf("conv/session/prompt_cache_key mismatch: conv=%q session=%q pck=%v",
			convA1, gotA[0].hdr.Get("x-grok-session-id"), gotA[0].body["prompt_cache_key"])
	}
	if convB1 == convA1 || convB1 == rawUUIDv7 {
		t.Fatalf("different accounts must isolate conv-id: A=%q B=%q", convA1, convB1)
	}

	// 4. UUIDv7 6-byte millisecond timestamp prefix is preserved.
	origU := uuid.MustParse(rawUUIDv7)
	scopedU := uuid.MustParse(convA1)
	if scopedU.Version() != 7 || !bytes.Equal(origU[:6], scopedU[:6]) {
		t.Fatalf("UUIDv7 6-byte timestamp not preserved: orig=%x scoped=%x (v=%d)", origU[:6], scopedU[:6], scopedU.Version())
	}
}

func TestGrokSessionIDHeaderFallbackAndLazyAgentIDPickup(t *testing.T) {
	dir := t.TempDir()
	authData, _ := json.Marshal(map[string]Credential{
		"https://auth.x.ai::test": {
			Key:       "xai-test-token",
			Email:     "grok@example.com",
			ExpiresAt: time.Now().Add(time.Hour),
		},
	})
	if err := os.WriteFile(filepath.Join(dir, "auth.json"), authData, 0o600); err != nil {
		t.Fatal(err)
	}

	var gotHdr http.Header
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHdr = r.Header.Clone()
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"output\":[]}}\n\n"))
	}))
	defer upstream.Close()

	// Start worker before agent_id exists and without AccountID/InstallationID; then write agent_id on disk.
	h := NewWorkerHandler(Config{VolumeDir: dir, BaseURL: upstream.URL, HTTPClient: upstream.Client()})
	const lateAgent = "f1f43f03-86f0-4428-92ee-5d8a4a9c8698"
	if err := os.WriteFile(filepath.Join(dir, "agent_id"), []byte(lateAgent), 0o600); err != nil {
		t.Fatal(err)
	}

	// Body omits prompt_cache_key; Session-Id header supplies opaque conversation ID.
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"grok-4.7","stream":true,"input":"hi"}`))
	req.Header.Set("Session-Id", "opaque-session-42")
	rec := httptest.NewRecorder()
	h.handleResponses(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if gotHdr.Get("x-grok-agent-id") != lateAgent {
		t.Fatalf("lazy agent_id pickup failed: got %q want %q", gotHdr.Get("x-grok-agent-id"), lateAgent)
	}
	conv := gotHdr.Get("x-grok-conv-id")
	sess := gotHdr.Get("x-grok-session-id")
	if conv == "" || conv == "opaque-session-42" || conv != sess {
		t.Fatalf("expected scoped UUID conv==session from Session-Id fallback, got conv=%q session=%q", conv, sess)
	}
	if _, err := uuid.Parse(conv); err != nil {
		t.Fatalf("non-UUID Session-Id must scope to valid UUID, got %q (%v)", conv, err)
	}
}

func TestCleanGrokEnvLocksHomeXDGAndStripsOverrides(t *testing.T) {
	home := t.TempDir()
	env := cleanGrokEnv([]string{
		"PATH=/usr/bin",
		"HOME=/root",
		"XDG_CONFIG_HOME=/shared/cfg",
		"XDG_DATA_HOME=/shared/data",
		"XDG_RUNTIME_DIR=/run/user/0",
		"GROK_HOME=/shared/grok",
		"GROK_AGENT_ID=leaked-host-agent-id",
		"GROK_SESSION_ID=leaked-session",
		"GROK_CONFIG=/shared/config.toml",
		"XAI_API_KEY=xai-leaked",
		"GROK_AUTH_PATH=/shared/auth.json",
		"GROK_AUTH_PROVIDER_ACCESS_TOKEN=leaked-tok",
	}, home, "")
	m := make(map[string]string, len(env))
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		m[k] = v
	}
	want := map[string]string{
		"GROK_HOME":       home,
		"HOME":            home,
		"XDG_CONFIG_HOME": filepath.Join(home, ".config"),
		"XDG_DATA_HOME":   filepath.Join(home, ".local", "share"),
		"XDG_CACHE_HOME":  filepath.Join(home, ".cache"),
		"XDG_STATE_HOME":  filepath.Join(home, ".local", "state"),
	}
	for k, wv := range want {
		if m[k] != wv {
			t.Errorf("env[%s] = %q, want %q", k, m[k], wv)
		}
	}
	for _, leaked := range []string{
		"GROK_AUTH_PATH", "GROK_AUTH_PROVIDER_ACCESS_TOKEN",
		"GROK_AGENT_ID", "GROK_SESSION_ID", "GROK_CONFIG", "XAI_API_KEY", "XDG_RUNTIME_DIR",
	} {
		if _, exists := m[leaked]; exists {
			t.Errorf("%s must be stripped", leaked)
		}
	}
	emptyEnv := cleanGrokEnv([]string{"PATH=/usr/bin"}, "", "")
	for _, kv := range emptyEnv {
		if strings.HasPrefix(kv, "XDG_") || strings.HasPrefix(kv, "GROK_HOME=") {
			t.Errorf("empty grokHome must not emit relative paths: %q", kv)
		}
	}
}
