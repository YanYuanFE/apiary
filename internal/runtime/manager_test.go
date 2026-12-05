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
