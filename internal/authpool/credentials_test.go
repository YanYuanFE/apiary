package authpool

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestImportCredentialsValidationAndPersistence(t *testing.T) {
	dir := t.TempDir()

	if err := ImportCredentials(dir, []byte(`{"bad":true}`)); err == nil {
		t.Fatal("expected missing accessToken to fail validation")
	}

	valid := []byte(`{"claudeAiOauth":{"accessToken":"sk-ant-oat01-test","refreshToken":"sk-ant-ort01-test","expiresAt":1999999999000}}`)
	if err := ImportCredentials(dir, valid); err != nil {
		t.Fatalf("ImportCredentials: %v", err)
	}
	fi, err := os.Stat(filepath.Join(dir, ".credentials.json"))
	if err != nil {
		t.Fatalf("stat .credentials.json: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 mode, got %o", fi.Mode().Perm())
	}
	if got := VolumeAuthMode(dir); got != AuthModeOAuth {
		t.Fatalf("VolumeAuthMode = %q, want %q", got, AuthModeOAuth)
	}
}

func TestSetupTokenImportAndInteractivePTYFlow(t *testing.T) {
	dir := t.TempDir()

	// Pre-seed a stale .credentials.json to verify ImportSetupToken removes it cleanly.
	validCreds := []byte(`{"claudeAiOauth":{"accessToken":"sk-ant-oat01-old","refreshToken":"sk-ant-ort01-old"}}`)
	if err := ImportCredentials(dir, validCreds); err != nil {
		t.Fatal(err)
	}

	if _, err := ValidateSetupToken("sk-ant-api03-regular-api-key-1234567890"); err == nil {
		t.Fatal("expected regular API key to be rejected as setup-token")
	}

	tok := "sk-ant-oat01-setupTokenLongEnoughForValidation123456"
	label, err := ImportSetupToken(dir, tok)
	if err != nil {
		t.Fatalf("ImportSetupToken: %v", err)
	}
	if !strings.HasPrefix(label, "setup-token-") {
		t.Fatalf("unexpected label %q", label)
	}
	if _, err := os.Stat(filepath.Join(dir, ".credentials.json")); !os.IsNotExist(err) {
		t.Fatal("expected stale .credentials.json to be removed by ImportSetupToken")
	}
	if got := ReadVolumeSetupToken(dir); got != tok {
		t.Fatalf("ReadVolumeSetupToken = %q, want %q", got, tok)
	}
	if got := VolumeAuthMode(dir); got != AuthModeSetupToken {
		t.Fatalf("VolumeAuthMode = %q, want %q", got, AuthModeSetupToken)
	}
	profileBytes, err := os.ReadFile(filepath.Join(dir, ".claude.json"))
	if err != nil || !strings.Contains(string(profileBytes), `"hasCompletedOnboarding": true`) {
		t.Fatalf("expected .claude.json onboarding marker, got err=%v body=%s", err, string(profileBytes))
	}

	// Mock official `claude setup-token` binary running inside a PTY.
	binDir := t.TempDir()
	fakeClaude := filepath.Join(binDir, "claude")
	script := `#!/bin/sh
if [ "$1" = "setup-token" ]; then
  if [ -n "$BROWSER" ]; then
    "$BROWSER" "https://claude.ai/oauth/authorize?client_id=test&state=st_123&scope=user%3Ainference"
  fi
  read code
  printf "Your OAuth token (valid for 1 year):\r\nsk-ant-oat01-ptyGeneratedSetupTokenValue9876543210\r\n"
  exit 0
fi
exit 1
`
	if err := os.WriteFile(fakeClaude, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	vol2 := t.TempDir()
	mgr := NewCLILoginManager(fakeClaude)
	sess, err := mgr.StartWithMode(context.Background(), "acc-st-1", vol2, "http://127.0.0.1:18080", "America/Los_Angeles", "en_US.UTF-8", AuthModeSetupToken)
	if err != nil {
		t.Fatalf("StartWithMode setup-token: %v", err)
	}
	if !strings.Contains(sess.AuthURL, "state=st_123") {
		t.Fatalf("unexpected AuthURL %q", sess.AuthURL)
	}
	if err := mgr.Complete(context.Background(), "acc-st-1", "authcode_xyz"); err != nil {
		t.Fatalf("Complete setup-token: %v", err)
	}
	if got := ReadVolumeSetupToken(vol2); got != "sk-ant-oat01-ptyGeneratedSetupTokenValue9876543210" {
		t.Fatalf("persisted PTY setup-token = %q", got)
	}
}
