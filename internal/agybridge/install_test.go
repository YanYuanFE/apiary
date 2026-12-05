package agybridge

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func buildTestTarGz(t *testing.T, name string, content []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	if err := tw.WriteHeader(&tar.Header{
		Name: name,
		Mode: 0o755,
		Size: int64(len(content)),
	}); err != nil {
		t.Fatalf("write tar header: %v", err)
	}
	if _, err := tw.Write(content); err != nil {
		t.Fatalf("write tar content: %v", err)
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("close gzip: %v", err)
	}
	return buf.Bytes()
}

func TestInstallNativeCLIFromBase(t *testing.T) {
	fakeBin := []byte("#!/bin/sh\necho agy-fake-1.5.25\n")
	archive := buildTestTarGz(t, "antigravity", fakeBin)
	sum := sha512.Sum512(archive)
	wantHash := hex.EncodeToString(sum[:])

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/manifests/"):
			_ = json.NewEncoder(w).Encode(ReleaseManifest{
				Version: "1.5.25",
				URL:     srv.URL + "/cli_linux_x64.tar.gz",
				SHA512:  wantHash,
			})
		case r.URL.Path == "/cli_linux_x64.tar.gz":
			_, _ = w.Write(archive)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	dest := t.TempDir()
	ver, binPath, err := installNativeCLIFromBase(context.Background(), srv.Client(), srv.URL, dest, "linux", "amd64")
	if err != nil {
		t.Fatalf("installNativeCLIFromBase: %v", err)
	}
	if ver != "1.5.25" {
		t.Fatalf("expected version 1.5.25, got %q", ver)
	}
	wantPath := filepath.Join(dest, "agy", "1.5.25", "agy")
	if binPath != wantPath {
		t.Fatalf("expected binPath %q, got %q", wantPath, binPath)
	}
	got, err := os.ReadFile(binPath)
	if err != nil {
		t.Fatalf("read installed bin: %v", err)
	}
	if !bytes.Equal(got, fakeBin) {
		t.Fatalf("binary content mismatch")
	}
}

func TestInstallNativeCLIChecksumMismatch(t *testing.T) {
	archive := buildTestTarGz(t, "antigravity", []byte("corrupted"))
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/manifests/"):
			_ = json.NewEncoder(w).Encode(ReleaseManifest{
				Version: "1.5.25",
				URL:     srv.URL + "/cli_linux_x64.tar.gz",
				SHA512:  strings.Repeat("0", 128),
			})
		case r.URL.Path == "/cli_linux_x64.tar.gz":
			_, _ = w.Write(archive)
		}
	}))
	defer srv.Close()

	_, _, err := installNativeCLIFromBase(context.Background(), srv.Client(), srv.URL, t.TempDir(), "linux", "amd64")
	if err == nil || !strings.Contains(err.Error(), "SHA-512") {
		t.Fatalf("expected SHA-512 mismatch error, got %v", err)
	}
}
