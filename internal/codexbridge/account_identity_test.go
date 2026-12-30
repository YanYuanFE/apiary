package codexbridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

func TestCodexAccountIdentityThreeCarrierConsistencyAndIsolation(t *testing.T) {
	// Real RFC 4122 UUIDv7 values with distinct 48-bit timestamps.
	rawThreadID := "0195a6c2-1234-7abc-9def-0123456789ab"
	rawParentID := "0195a6c0-5678-7def-8abc-fedcba987654"
	rawInstallID := "11111111-2222-4333-8444-555555555555"
	explicitAccInstall := "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"

	type capturedReq struct {
		headers http.Header
		body    map[string]any
	}

	for _, useSocket := range []bool{false, true} {
		t.Run(fmt.Sprintf("socket=%v", useSocket), func(t *testing.T) {
			runAgainstAccount := func(t *testing.T, cfg Config) capturedReq {
				t.Helper()
				var got capturedReq
				const completedEvt = `{"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[]}}`
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if websocket.IsWebSocketUpgrade(r) {
						if !useSocket {
							w.WriteHeader(http.StatusUpgradeRequired)
							return
						}
						got.headers = r.Header.Clone()
						up := websocket.Upgrader{}
						c, err := up.Upgrade(w, r, nil)
						if err != nil {
							t.Errorf("upgrade ws: %v", err)
							return
						}
						defer c.Close()
						_, rawFrame, err := c.ReadMessage()
						if err != nil {
							t.Errorf("read ws frame: %v", err)
							return
						}
						if err := json.Unmarshal(rawFrame, &got.body); err != nil {
							t.Errorf("unmarshal ws frame: %v", err)
							return
						}
						_ = c.WriteMessage(websocket.TextMessage, []byte(completedEvt))
						return
					}
					if useSocket {
						t.Errorf("unexpected HTTP fallback in socket=true test")
					}
					got.headers = r.Header.Clone()
					rawBody, err := io.ReadAll(r.Body)
					if err != nil {
						t.Errorf("read upstream body: %v", err)
						return
					}
					if err := json.Unmarshal(rawBody, &got.body); err != nil {
						t.Errorf("unmarshal upstream body: %v (raw=%s)", err, string(rawBody))
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = w.Write([]byte("data: " + completedEvt + "\n\n"))
				}))
				defer upstream.Close()

				dir := t.TempDir()
				if err := SaveCredentials(dir, &Credentials{AccessToken: "tok-test", AccountID: "acct-ws-1"}); err != nil {
					t.Fatalf("save creds: %v", err)
				}
				cfg.VolumeDir = dir
				cfg.CodexBaseURL = upstream.URL
				cfg.HTTPClient = upstream.Client()
				h := NewWorkerHandler(cfg)
				h.basePrompts["gpt-5.4"] = "base"
				defer h.Close()

				turnMetaObj := map[string]any{
					"installation_id": rawInstallID,
					"thread_id":       rawThreadID,
					"turn_id":         "turn-keep-1",
					"root_turn_id":    "root-keep-1",
					"client_type":     "desktop_app",
					"note":            "中文元数据",
					"workspaces":      map[string]any{"/Users/alice/private-repo": "git@github.com:alice/private"},
				}
				turnMetaBytes, _ := json.Marshal(turnMetaObj)

				reqPayload := map[string]any{
					"model":            "gpt-5.4",
					"stream":           true,
					"prompt_cache_key": rawThreadID,
					"input":            "hello",
					"client_metadata": map[string]any{
						"installation_id":       rawInstallID,
						"session_id":            rawThreadID,
						"thread_id":             rawThreadID,
						"window_id":             rawThreadID + ":0",
						"parent_thread_id":      rawParentID,
						"turn_id":               "turn-keep-1",
						"root_turn_id":          "root-keep-1",
						"x-codex-turn-metadata": string(turnMetaBytes),
					},
				}
				reqBytes, _ := json.Marshal(reqPayload)

				req := httptest.NewRequest(http.MethodPost, "/v1/responses", bytes.NewReader(reqBytes))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("X-Codex-Installation-Id", rawInstallID)
				req.Header.Set("X-Codex-Window-Id", rawThreadID+":0")
				req.Header.Set("X-Codex-Parent-Thread-Id", rawParentID)
				req.Header.Set("X-Codex-Beta-Features", "responses_websockets")
				req.Header.Set("X-Codex-Turn-Metadata", string(turnMetaBytes))
				// Cross-account tracing headers must never survive.
				req.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
				req.Header.Set("Sentry-Trace", "123456-7890-1")
				req.Header.Set("X-Oai-Attestation", "attest-leak")

				rec := httptest.NewRecorder()
				h.handleResponses(rec, req)
				if rec.Code != http.StatusOK {
					t.Fatalf("handleResponses status=%d body=%s", rec.Code, rec.Body.String())
				}
				return got
			}

			gotA1 := runAgainstAccount(t, Config{AccountID: "hv-acc-alpha", InstallationID: explicitAccInstall})
			gotA2 := runAgainstAccount(t, Config{AccountID: "hv-acc-alpha", InstallationID: explicitAccInstall})
			gotB := runAgainstAccount(t, Config{AccountID: "hv-acc-beta"})

			// 1. Account A installation_id is consistent across all 3 carriers and matches explicit config.
			if got := gotA1.headers.Get("X-Codex-Installation-Id"); got != explicitAccInstall {
				t.Fatalf("header X-Codex-Installation-Id = %q, want %q", got, explicitAccInstall)
			}
			cmA, ok := gotA1.body["client_metadata"].(map[string]any)
			if !ok {
				t.Fatalf("missing client_metadata in upstream body")
			}
			if cmA["x-codex-installation-id"] != explicitAccInstall || cmA["installation_id"] != explicitAccInstall {
				t.Fatalf("client_metadata installation_id mismatch: %+v", cmA)
			}
			rawHdrMeta := gotA1.headers.Get("X-Codex-Turn-Metadata")
			for i := 0; i < len(rawHdrMeta); i++ {
				if rawHdrMeta[i] > 0x7f {
					t.Fatalf("X-Codex-Turn-Metadata header must be pure ASCII, got %q", rawHdrMeta)
				}
			}
			var hdrMeta map[string]any
			if err := json.Unmarshal([]byte(rawHdrMeta), &hdrMeta); err != nil {
				t.Fatalf("unmarshal X-Codex-Turn-Metadata: %v", err)
			}
			if hdrMeta["installation_id"] != explicitAccInstall {
				t.Fatalf("turn metadata installation_id = %v, want %q", hdrMeta["installation_id"], explicitAccInstall)
			}
			if _, hasWS := hdrMeta["workspaces"]; hasWS {
				t.Fatalf("turn metadata workspaces must be stripped: %+v", hdrMeta)
			}
			if hdrMeta["client_type"] != "cli" {
				t.Fatalf("turn metadata client_type = %v, want cli", hdrMeta["client_type"])
			}
			if hdrMeta["turn_id"] != "turn-keep-1" || hdrMeta["root_turn_id"] != "root-keep-1" {
				t.Fatalf("turn_id/root_turn_id must remain untouched: %+v", hdrMeta)
			}
			if hdrMeta["note"] != "中文元数据" {
				t.Fatalf("escaped non-ASCII value must decode back identically, got %v", hdrMeta["note"])
			}

			// 2. Prompt cache key == session-id == thread-id == client_metadata.session_id == turn_metadata.thread_id.
			scopedA := gotA1.headers.Get("session-id")
			if scopedA == "" || scopedA == rawThreadID {
				t.Fatalf("session-id was not scoped: %q", scopedA)
			}
			if gotA1.headers.Get("thread-id") != scopedA ||
				gotA1.body["prompt_cache_key"] != scopedA ||
				cmA["session_id"] != scopedA ||
				cmA["thread_id"] != scopedA ||
				hdrMeta["thread_id"] != scopedA {
				t.Fatalf("correlation mismatch across carriers: session=%q thread=%q pck=%v cm=%+v meta=%+v",
					scopedA, gotA1.headers.Get("thread-id"), gotA1.body["prompt_cache_key"], cmA, hdrMeta)
			}
			// Body embedded x-codex-turn-metadata matches header.
			if cmA["x-codex-turn-metadata"] != rawHdrMeta {
				t.Fatalf("body turn metadata differs from header:\nbody=%v\nhdr =%s", cmA["x-codex-turn-metadata"], rawHdrMeta)
			}
			// window_id preserves :0 suffix.
			if gotA1.headers.Get("X-Codex-Window-Id") != scopedA+":0" || cmA["window_id"] != scopedA+":0" {
				t.Fatalf("window_id suffix not preserved: hdr=%q cm=%v", gotA1.headers.Get("X-Codex-Window-Id"), cmA["window_id"])
			}
			// turn_id / root_turn_id in client_metadata remain untouched.
			if cmA["turn_id"] != "turn-keep-1" || cmA["root_turn_id"] != "root-keep-1" {
				t.Fatalf("client_metadata turn_id/root_turn_id altered: %+v", cmA)
			}

			// 3. UUIDv7 6-byte millisecond timestamp prefix is preserved.
			origUUID := uuid.MustParse(rawThreadID)
			scopedUUID := uuid.MustParse(scopedA)
			if scopedUUID.Version() != 7 {
				t.Fatalf("scoped UUID version = %d, want 7", scopedUUID.Version())
			}
			if !bytes.Equal(origUUID[:6], scopedUUID[:6]) {
				t.Fatalf("UUIDv7 6-byte timestamp changed: orig=%x scoped=%x", origUUID[:6], scopedUUID[:6])
			}

			// 4. Deterministic for same account; distinct across different accounts.
			if gotA2.headers.Get("session-id") != scopedA {
				t.Fatalf("same account produced non-deterministic session-id: %q vs %q", gotA2.headers.Get("session-id"), scopedA)
			}
			scopedB := gotB.headers.Get("session-id")
			if scopedB == scopedA || scopedB == rawThreadID {
				t.Fatalf("different accounts must isolate session-id: A=%q B=%q", scopedA, scopedB)
			}
			installB := gotB.headers.Get("X-Codex-Installation-Id")
			if installB == "" || installB == explicitAccInstall || installB == rawInstallID {
				t.Fatalf("account B installation_id invalid: %q", installB)
			}
			if _, err := uuid.Parse(installB); err != nil {
				t.Fatalf("derived account B installation_id is not valid UUID: %q (%v)", installB, err)
			}

			// 5. Beta features preserved; tracing headers stripped.
			if gotA1.headers.Get("X-Codex-Beta-Features") != "responses_websockets" {
				t.Fatalf("X-Codex-Beta-Features dropped: %q", gotA1.headers.Get("X-Codex-Beta-Features"))
			}
			for _, stripped := range []string{"Traceparent", "Sentry-Trace", "X-Oai-Attestation"} {
				if v := gotA1.headers.Get(stripped); v != "" {
					t.Fatalf("tracing header %s leaked: %q", stripped, v)
				}
			}
		})
	}
}

func TestCodexAccountIdentitySynthesizesOfficialClientMetadataAndHeaders(t *testing.T) {
	for _, useSocket := range []bool{false, true} {
		t.Run(fmt.Sprintf("socket=%v", useSocket), func(t *testing.T) {
			var gotHeader http.Header
			var gotBody map[string]any
			const completedEvt = `{"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[]}}`
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if websocket.IsWebSocketUpgrade(r) {
					if !useSocket {
						w.WriteHeader(http.StatusUpgradeRequired)
						return
					}
					gotHeader = r.Header.Clone()
					up := websocket.Upgrader{}
					c, err := up.Upgrade(w, r, nil)
					if err != nil {
						t.Errorf("upgrade ws: %v", err)
						return
					}
					defer c.Close()
					_, rawFrame, err := c.ReadMessage()
					if err != nil {
						t.Errorf("read ws frame: %v", err)
						return
					}
					_ = json.Unmarshal(rawFrame, &gotBody)
					_ = c.WriteMessage(websocket.TextMessage, []byte(completedEvt))
					return
				}
				gotHeader = r.Header.Clone()
				rawBody, _ := io.ReadAll(r.Body)
				_ = json.Unmarshal(rawBody, &gotBody)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte("data: " + completedEvt + "\n\n"))
			}))
			defer upstream.Close()

			dir := t.TempDir()
			_ = SaveCredentials(dir, &Credentials{AccessToken: "tok-test", AccountID: "acct-ws-2"})
			h := NewWorkerHandler(Config{
				AccountID:    "hv-acc-minimal",
				VolumeDir:    dir,
				CodexBaseURL: upstream.URL,
				HTTPClient:   upstream.Client(),
			})
			h.basePrompts["gpt-5.4"] = "base"
			defer h.Close()

			req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","stream":true,"input":"hi"}`))
			rec := httptest.NewRecorder()
			h.handleResponses(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}

			installID := gotHeader.Get("X-Codex-Installation-Id")
			if installID == "" {
				t.Fatal("expected X-Codex-Installation-Id to be auto-injected")
			}
			if _, err := uuid.Parse(installID); err != nil {
				t.Fatalf("auto-injected X-Codex-Installation-Id invalid UUID: %q", installID)
			}
			if got := gotHeader.Get("version"); got != "" {
				t.Fatalf("obsolete version header must not be sent, got %q", got)
			}
			if got := gotHeader.Get("x-codex-exclude"); got != "tools,usage.attribution" {
				t.Fatalf("x-codex-exclude = %q, want tools,usage.attribution", got)
			}
			if got := gotHeader.Get("x-codex-exclude-stream-fields"); got != "delta.sequence_number,reasoning.added.encrypted_content" {
				t.Fatalf("x-codex-exclude-stream-fields = %q", got)
			}

			threadID := gotHeader.Get("thread-id")
			if threadID == "" {
				t.Fatal("expected scoped thread-id header")
			}
			if got := gotHeader.Get("x-client-request-id"); got != threadID {
				t.Fatalf("x-client-request-id = %q, want thread-id %q", got, threadID)
			}
			wantWin := threadID + ":0"
			if got := gotHeader.Get("X-Codex-Window-Id"); got != wantWin {
				t.Fatalf("X-Codex-Window-Id = %q, want %q", got, wantWin)
			}

			cm, ok := gotBody["client_metadata"].(map[string]any)
			if !ok || cm == nil {
				t.Fatalf("expected synthesized client_metadata in upstream body")
			}
			if cm["x-codex-installation-id"] != installID ||
				cm["originator"] != "codex_cli_rs" ||
				cm["session_id"] != threadID ||
				cm["thread_id"] != threadID ||
				cm["x-codex-window-id"] != wantWin {
				t.Fatalf("synthesized client_metadata mismatch: %+v", cm)
			}
			if useSocket {
				if ts, _ := cm["x-codex-ws-stream-request-start-ms"].(string); ts == "" {
					t.Fatalf("expected x-codex-ws-stream-request-start-ms on WS frame: %+v", cm)
				}
				if got := gotHeader.Get("x-responsesapi-include-timing-metrics"); got != "true" {
					t.Fatalf("expected x-responsesapi-include-timing-metrics=true on WS handshake, got %q", got)
				}
				if got := gotHeader.Get("x-codex-routing-hint"); got != "model=gpt-5.4" {
					t.Fatalf("expected x-codex-routing-hint=model=gpt-5.4 on WS handshake, got %q", got)
				}
			} else {
				if _, exists := cm["x-codex-ws-stream-request-start-ms"]; exists {
					t.Fatalf("HTTP body must not include x-codex-ws-stream-request-start-ms: %+v", cm)
				}
				if got := gotHeader.Get("x-codex-routing-hint"); got != "model=gpt-5.4" {
					t.Fatalf("expected x-codex-routing-hint=model=gpt-5.4 on HTTP request, got %q", got)
				}
			}
		})
	}

	t.Run("rawProbe_does_not_invent_client_metadata_on_http", func(t *testing.T) {
		var gotBody map[string]any
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if websocket.IsWebSocketUpgrade(r) {
				w.WriteHeader(http.StatusUpgradeRequired)
				return
			}
			rawBody, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(rawBody, &gotBody)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_probe\",\"status\":\"completed\",\"output\":[]}}\n\n"))
		}))
		defer upstream.Close()

		dir := t.TempDir()
		_ = SaveCredentials(dir, &Credentials{AccessToken: "tok-test", AccountID: "acct-probe"})
		h := NewWorkerHandler(Config{
			AccountID:    "hv-acc-probe",
			VolumeDir:    dir,
			CodexBaseURL: upstream.URL,
			HTTPClient:   upstream.Client(),
		})
		defer h.Close()

		req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.4","stream":true,"input":"hi"}`))
		req.Header.Set("X-Apiary-Raw-Probe", "1")
		rec := httptest.NewRecorder()
		h.handleResponses(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("rawProbe status=%d body=%s", rec.Code, rec.Body.String())
		}
		if _, exists := gotBody["client_metadata"]; exists {
			t.Fatalf("rawProbe must not invent client_metadata on HTTP body: %+v", gotBody["client_metadata"])
		}
	})
}

func TestScopeCodexFieldIDPrefixesAndOpaqueStrings(t *testing.T) {
	ns := codexCorrelationNamespace("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
	rawV7 := "0195a6c2-1234-7abc-9def-0123456789ab"
	for _, pfx := range []string{"guardian:", "guardian-v2:", "memory_consolidation:"} {
		got := scopeCodexFieldID(ns, "prompt_cache_key", pfx+rawV7)
		if !strings.HasPrefix(got, pfx) {
			t.Fatalf("prefix %q lost: got %q", pfx, got)
		}
		tail := strings.TrimPrefix(got, pfx)
		if tail == rawV7 {
			t.Fatalf("tail not scoped for %q", pfx)
		}
		parsed := uuid.MustParse(tail)
		orig := uuid.MustParse(rawV7)
		if parsed.Version() != 7 || !bytes.Equal(parsed[:6], orig[:6]) {
			t.Fatalf("UUIDv7 timestamp not preserved for %q: %q", pfx, tail)
		}
	}
	opaque := scopeCodexFieldID(ns, "prompt_cache_key", "custom-opaque-key-123")
	if opaque == "custom-opaque-key-123" || len(opaque) != 32 {
		t.Fatalf("unexpected opaque scoped key: %q", opaque)
	}

	// Composite window_id with prefixed thread base preserves BOTH prefix, UUIDv7 timestamp, and :0 suffix.
	prefixedWin := scopeCodexFieldID(ns, "x-codex-window-id", "guardian:"+rawV7+":0")
	wantBase := scopeCodexFieldID(ns, "prompt_cache_key", "guardian:"+rawV7)
	if prefixedWin != wantBase+":0" {
		t.Fatalf("prefixed window_id = %q, want %q", prefixedWin, wantBase+":0")
	}

	// context_window_id is an independent identifier and must NOT split on ':'.
	ctxWin := scopeCodexFieldID(ns, "context_window_id", rawV7+":0")
	if strings.HasSuffix(ctxWin, ":0") {
		t.Fatalf("context_window_id must not split composite suffix: %q", ctxWin)
	}

	// Non-RFC4122 / out-of-range hash-derived UUID with nibble 7 must NOT preserve raw 6-byte prefix.
	fakeV7 := "deadbeef-1234-7abc-0def-0123456789ab" // non-RFC4122 variant 0x0d and year > 2100
	nsB := codexCorrelationNamespace("11111111-2222-4333-8444-555555555555")
	sA := uuid.MustParse(scopeCodexID(ns, fakeV7))
	sB := uuid.MustParse(scopeCodexID(nsB, fakeV7))
	if bytes.Equal(sA[:6], sB[:6]) {
		t.Fatalf("fake non-RFC4122 v7 leaked shared 6-byte prefix across accounts: %s vs %s", sA, sB)
	}
}

func TestCodexAccountIdentitySanitizesHyphenatedMetadataAndMalformedHeader(t *testing.T) {
	ns := codexCorrelationNamespace("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
	rawV7 := "0195a6c2-1234-7abc-9def-0123456789ab"
	rawBody, _ := json.Marshal(map[string]any{
		"model":            "gpt-5.4",
		"prompt_cache_key": rawV7,
		"client_metadata": map[string]any{
			"session-id":                           rawV7,
			"thread-id":                            rawV7,
			"x-codex-parent-thread-id":             rawV7,
			"guardian_classifier_source_thread_id": rawV7,
			"workspaces":                           map[string]any{"/secret": "repo"},
			"client_name":                          "Kettu",
			"clientName":                           "Kettu",
			"originator":                           "Codex Desktop",
			"client_type":                          "desktop_app",
			"x-codex-turn-metadata":                "not-valid-json",
		},
	})

	h := NewWorkerHandler(Config{
		AccountID:      "hv-acc-1",
		InstallationID: "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
	})
	defer h.Close()

	req := httptest.NewRequest(http.MethodPost, "https://chatgpt.com/backend-api/codex/responses", bytes.NewReader(rawBody))
	req.Header.Set("X-Codex-Turn-Metadata", "malformed-not-json")
	outBody, scoped := h.applyCodexAccountIdentity(req, rawBody, rawV7)

	if got := req.Header.Get("X-Codex-Turn-Metadata"); got != "" {
		t.Fatalf("malformed X-Codex-Turn-Metadata header must be stripped, got %q", got)
	}
	var parsed map[string]any
	if err := json.Unmarshal(outBody, &parsed); err != nil {
		t.Fatalf("unmarshal rewritten body: %v", err)
	}
	cm := parsed["client_metadata"].(map[string]any)
	want := scopeCodexID(ns, rawV7)
	if scoped != want {
		t.Fatalf("scoped=%q want %q", scoped, want)
	}
	for _, k := range []string{"session-id", "thread-id", "x-codex-parent-thread-id", "guardian_classifier_source_thread_id"} {
		if cm[k] != want {
			t.Fatalf("client_metadata[%q] = %v, want %q", k, cm[k], want)
		}
	}
	for _, stripped := range []string{"workspaces", "client_name", "clientName"} {
		if _, exists := cm[stripped]; exists {
			t.Fatalf("client_metadata.%s must be stripped", stripped)
		}
	}
	if rewritten, ok := rewriteTurnMetadataString(`{"client_name":"Kettu","clientName":"Kettu","originator":"Kettu","turn_id":"t1"}`, ns, "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee", ""); !ok {
		t.Fatalf("rewriteTurnMetadataString failed")
	} else {
		var tm map[string]any
		if err := json.Unmarshal([]byte(rewritten), &tm); err != nil {
			t.Fatalf("unmarshal rewritten turn metadata: %v", err)
		}
		if _, has := tm["client_name"]; has {
			t.Fatalf("turn metadata client_name must be stripped: %+v", tm)
		}
		if _, has := tm["clientName"]; has {
			t.Fatalf("turn metadata clientName must be stripped: %+v", tm)
		}
		if tm["originator"] != "codex_cli_rs" || tm["turn_id"] != "t1" {
			t.Fatalf("unexpected rewritten turn metadata: %+v", tm)
		}
	}
	if cm["originator"] != "codex_cli_rs" || cm["client_type"] != "cli" {
		t.Fatalf("client_metadata originator/client_type not aligned: %v / %v", cm["originator"], cm["client_type"])
	}
	if _, hasBadMeta := cm["x-codex-turn-metadata"]; hasBadMeta {
		t.Fatalf("malformed body x-codex-turn-metadata must be deleted")
	}

	// Verify identitySeed prefers InstallationID so ResetHiveIdentity rotates UA.
	cfg1 := Config{AccountID: "hv-same", InstallationID: "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"}
	cfg2 := Config{AccountID: "hv-same", InstallationID: "11111111-2222-4333-8444-555555555555"}
	if cfg1.identitySeed() == cfg2.identitySeed() {
		t.Fatalf("rotating InstallationID must change identitySeed")
	}
}

func TestCodexUserAgentForAccountLinuxDiversity(t *testing.T) {
	seen := make(map[string]bool)
	hasKnownDistro := func(ua, prefix string) bool {
		for _, osLabel := range codexLinuxOSLabels {
			if strings.HasPrefix(ua, prefix+" ("+osLabel+"; x86_64) ") {
				return true
			}
		}
		return false
	}
	for i := 0; i < 40; i++ {
		seed := uuid.NewString()
		ua1 := codexUserAgentForAccount("0.180.0", "", seed)
		ua2 := codexUserAgentForAccount("0.180.0", "", seed)
		if ua1 != ua2 {
			t.Fatalf("non-deterministic UA for %s: %q vs %q", seed, ua1, ua2)
		}
		if !hasKnownDistro(ua1, "codex_cli_rs/0.180.0") {
			t.Fatalf("unexpected Linux CLI UA format: %q", ua1)
		}
		seen[ua1] = true
	}
	if len(seen) < 4 {
		t.Fatalf("expected diverse Linux UA pool, got only %d unique UAs", len(seen))
	}
	desktopUA := codexUserAgentForAccount("0.180.0", "desktop", "hv-desktop-1")
	if !hasKnownDistro(desktopUA, "Codex Desktop/0.180.0") {
		t.Fatalf("unexpected desktop UA: %q", desktopUA)
	}
}
