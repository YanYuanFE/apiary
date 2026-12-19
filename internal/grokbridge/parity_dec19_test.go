package grokbridge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestGrokTransientRenewalFailureReturns503Not401(t *testing.T) {
	home := t.TempDir()
	// Write a still-valid credential that upstream turns away with 401; fake grok CLI exits 1
	// simulating transient network/subprocess renewal failure (not ErrAuthExpired).
	cred := Credential{Key: "tok_old", Email: "u@example.com", ExpiresAt: time.Now().Add(time.Hour)}
	raw, _ := json.Marshal(map[string]Credential{
		"https://auth.x.ai::session": cred,
	})
	if err := os.WriteFile(filepath.Join(home, "auth.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	fakeGrok := filepath.Join(t.TempDir(), "grok")
	if err := os.WriteFile(fakeGrok, []byte("#!/bin/sh\necho 'network timeout' >&2\nexit 1\n"), 0o700); err != nil {
		t.Fatal(err)
	}

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"invalid or expired credentials"}`))
	}))
	defer up.Close()

	h := NewWorkerHandler(Config{
		GrokBin:    fakeGrok,
		VolumeDir:  home,
		BaseURL:    up.URL,
		HTTPClient: up.Client(),
	})

	rec := httptest.NewRecorder()
	h.handleResponses(rec, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"grok-4.5","input":"hi"}`)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on transient renewal failure (must not mark AUTH_EXPIRED), got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "grok_renew_unavailable") {
		t.Fatalf("expected grok_renew_unavailable code, got %s", rec.Body.String())
	}
}

func TestGrokStartCLILoginCapturesTailAndCleansNewHome(t *testing.T) {
	fakeGrok := filepath.Join(t.TempDir(), "grok")
	if err := os.WriteFile(fakeGrok, []byte("#!/bin/sh\necho 'proxy connect refused' >&2\nexit 1\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	newHome := filepath.Join(t.TempDir(), "fresh-grok-home")
	_, _, err := StartCLILogin(context.Background(), fakeGrok, newHome, "")
	if err == nil || !strings.Contains(err.Error(), "proxy connect refused") {
		t.Fatalf("expected error containing CLI stderr tail, got %v", err)
	}
	if _, statErr := os.Stat(newHome); !os.IsNotExist(statErr) {
		t.Fatalf("expected newly created unused grokHome to be cleaned up, stat=%v", statErr)
	}
}
