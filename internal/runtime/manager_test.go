package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestStageVersionVerifiesChecksum(t *testing.T) {
	fakeBin := []byte("#!/bin/sh\necho claude-2.1.500\n")
	sum := sha256.Sum256(fakeBin)
	hexSum := hex.EncodeToString(sum[:])

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/2.1.500/manifest.json":
			_ = json.NewEncoder(w).Encode(ReleaseManifest{
				Version: "2.1.500",
				Platforms: map[string]struct {
					Checksum string `json:"checksum"`
					Size     int64  `json:"size"`
				}{
					"linux-x64": {Checksum: hexSum, Size: int64(len(fakeBin))},
				},
			})
		case "/2.1.500/linux-x64/claude":
			_, _ = w.Write(fakeBin)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	mgr := NewManager(t.TempDir(), srv.URL)
	staged, err := mgr.StageVersion(context.Background(), "2.1.500", "linux-x64")
	if err != nil {
		t.Fatalf("StageVersion: %v", err)
	}
	if staged.SHA256 != hexSum {
		t.Fatalf("sha256 = %q, want %q", staged.SHA256, hexSum)
	}
	if _, err := os.Stat(staged.BinaryPath); err != nil {
		t.Fatalf("staged binary missing: %v", err)
	}
	if got := ContainerBinaryPath("2.1.500"); got != "/runtimes/claude/2.1.500/claude" {
		t.Fatalf("unexpected container path: %q", got)
	}
}

func TestAutoClaudeSkipsActiveWithoutPreload(t *testing.T) {
	m := NewManager(t.TempDir(), "")
	for ver, script := range map[string]string{"2.1.339": "echo incompatible", "2.1.337": "cat \"${BUN_OPTIONS#--preload=}\""} {
		d := m.RootDir() + "/claude/" + ver
		if err := os.MkdirAll(d, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(d+"/claude", []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := m.SetActiveTool("claude", "2.1.339"); err != nil {
		t.Fatal(err)
	}
	if got, err := m.AutoClaude(t.Context(), ""); err != nil || got != ContainerBinaryPath("2.1.337") {
		t.Fatal(got, err)
	}
}

func TestAutoClaudeStagesCompatibleFallback(t *testing.T) {
	abi := DetectContainerABI()
	script := []byte("#!/bin/sh\ncat \"${BUN_OPTIONS#--preload=}\"\n")
	sum := sha256.Sum256(script)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/2.1.337/manifest.json":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"version":   "2.1.337",
				"platforms": map[string]any{abi: map[string]any{"checksum": hex.EncodeToString(sum[:]), "size": len(script)}},
			})
		case "/2.1.337/" + abi + "/claude":
			_, _ = w.Write(script)
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	m := NewManager(t.TempDir(), srv.URL)
	d := m.RootDir() + "/claude/2.1.339"
	if err := os.MkdirAll(d, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(d+"/claude", []byte("#!/bin/sh\necho incompatible\n"), 0700); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if got, err := m.AutoClaude(t.Context(), ""); err != nil || got != ContainerBinaryPath("2.1.337") {
			t.Fatal(got, err)
		}
		srv.Close()
	}
}
