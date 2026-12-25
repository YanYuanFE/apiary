package agybridge

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"time"
)

var (
	agyInstallLocksMu sync.Mutex
	agyInstallLocks   = map[string]*sync.Mutex{}
)

func lockAgyInstallPath(binPath string) func() {
	key := filepath.Clean(binPath)
	agyInstallLocksMu.Lock()
	mu := agyInstallLocks[key]
	if mu == nil {
		mu = &sync.Mutex{}
		agyInstallLocks[key] = mu
	}
	agyInstallLocksMu.Unlock()
	mu.Lock()
	return mu.Unlock
}

const defaultAgyUpdaterBaseURL = "https://antigravity-cli-auto-updater-974169037036.us-central1.run.app"

var agySafeVersionRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

// ReleaseManifest describes an official Antigravity CLI release from Google's auto-updater.
type ReleaseManifest struct {
	Version string `json:"version"`
	URL     string `json:"url"`
	SHA512  string `json:"sha512"`
}

func detectAgyPlatform(targetGOOS, targetGOARCH string) (string, error) {
	if targetGOOS == "" {
		targetGOOS = runtime.GOOS
	}
	if targetGOARCH == "" {
		targetGOARCH = runtime.GOARCH
	}
	switch targetGOOS {
	case "darwin", "linux":
	default:
		return "", fmt.Errorf("unsupported OS for agy: %s", targetGOOS)
	}
	switch targetGOARCH {
	case "amd64", "arm64":
	default:
		return "", fmt.Errorf("unsupported arch for agy: %s", targetGOARCH)
	}
	if targetGOOS == "linux" {
		if _, err := os.Stat("/lib/libc.musl-x86_64.so.1"); err == nil {
			return "linux_" + targetGOARCH + "_musl", nil
		}
		if _, err := os.Stat("/lib/libc.musl-aarch64.so.1"); err == nil {
			return "linux_" + targetGOARCH + "_musl", nil
		}
	}
	return targetGOOS + "_" + targetGOARCH, nil
}

// FetchManifest queries Google's official Antigravity CLI release manifest for targetGOOS/targetGOARCH.
func FetchManifest(ctx context.Context, client *http.Client, targetGOOS, targetGOARCH string) (*ReleaseManifest, error) {
	return fetchManifestFromBase(ctx, client, defaultAgyUpdaterBaseURL, targetGOOS, targetGOARCH)
}

func fetchManifestFromBase(ctx context.Context, client *http.Client, baseURL, targetGOOS, targetGOARCH string) (*ReleaseManifest, error) {
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	platform, err := detectAgyPlatform(targetGOOS, targetGOARCH)
	if err != nil {
		return nil, err
	}
	manifestURL := strings.TrimRight(baseURL, "/") + "/manifests/" + platform + ".json"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch agy manifest: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch agy manifest: HTTP %d", resp.StatusCode)
	}
	var m ReleaseManifest
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&m); err != nil {
		return nil, fmt.Errorf("decode agy manifest: %w", err)
	}
	m.Version = strings.TrimSpace(m.Version)
	m.URL = strings.TrimSpace(m.URL)
	m.SHA512 = strings.ToLower(strings.TrimSpace(m.SHA512))
	if m.Version == "" || m.URL == "" || m.SHA512 == "" {
		return nil, errors.New("incomplete agy release manifest")
	}
	if !agySafeVersionRe.MatchString(m.Version) || strings.Contains(m.Version, "..") {
		return nil, fmt.Errorf("invalid agy manifest version: %q", m.Version)
	}
	return &m, nil
}

// InstallNativeCLI downloads, SHA-512 verifies, extracts, and atomically installs the official
// Antigravity CLI binary into <destRoot>/agy/<version>/agy (pure Go, no curl/bash needed).
func InstallNativeCLI(ctx context.Context, client *http.Client, destRoot, targetGOOS, targetGOARCH string) (version, binPath string, err error) {
	return installNativeCLIFromBase(ctx, client, defaultAgyUpdaterBaseURL, destRoot, targetGOOS, targetGOARCH)
}

func installNativeCLIFromBase(ctx context.Context, client *http.Client, baseURL, destRoot, targetGOOS, targetGOARCH string) (version, binPath string, err error) {
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Minute}
	}
	manifest, err := fetchManifestFromBase(ctx, client, baseURL, targetGOOS, targetGOARCH)
	if err != nil {
		return "", "", err
	}
	version = manifest.Version
	destDir := filepath.Join(destRoot, "agy", version)
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return "", "", err
	}
	binPath = filepath.Join(destDir, "agy")
	unlock := lockAgyInstallPath(binPath)
	defer unlock()
	if st, serr := os.Stat(binPath); serr == nil && st.Mode().IsRegular() && st.Size() > 0 && st.Mode()&0o111 != 0 {
		return version, binPath, nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, manifest.URL, nil)
	if err != nil {
		return "", "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", "", fmt.Errorf("download agy release: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", "", fmt.Errorf("download agy release: HTTP %d", resp.StatusCode)
	}

	payloadTmp, err := os.CreateTemp(destDir, "agy-payload-*.tmp")
	if err != nil {
		return "", "", err
	}
	payloadPath := payloadTmp.Name()
	defer os.Remove(payloadPath)

	h := sha512.New()
	if _, err := io.Copy(io.MultiWriter(payloadTmp, h), resp.Body); err != nil {
		payloadTmp.Close()
		return "", "", fmt.Errorf("write agy payload: %w", err)
	}
	if err := payloadTmp.Close(); err != nil {
		return "", "", err
	}
	actualHash := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(actualHash, manifest.SHA512) {
		return "", "", fmt.Errorf("agy SHA-512 checksum mismatch: got %s, want %s", actualHash, manifest.SHA512)
	}

	binTmpFile, err := os.CreateTemp(destDir, "agy-bin-*.tmp")
	if err != nil {
		return "", "", err
	}
	binTmp := binTmpFile.Name()
	_ = binTmpFile.Close()
	defer os.Remove(binTmp)
	if strings.Contains(strings.ToLower(manifest.URL), ".tar.gz") {
		if err := extractAgyFromTarGz(payloadPath, binTmp); err != nil {
			return "", "", err
		}
	} else {
		if err := os.Rename(payloadPath, binTmp); err != nil {
			return "", "", err
		}
	}
	if err := os.Chmod(binTmp, 0o755); err != nil {
		return "", "", err
	}

	if err := os.Rename(binTmp, binPath); err != nil {
		return "", "", err
	}
	return version, binPath, nil
}

func extractAgyFromTarGz(archivePath, destPath string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("open agy gzip: %w", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read agy tar: %w", err)
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		base := filepath.Base(hdr.Name)
		if base != "antigravity" && base != "agy" {
			continue
		}
		out, err := os.OpenFile(destPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, tr); err != nil {
			out.Close()
			return err
		}
		return out.Close()
	}
	return errors.New("agy binary ('antigravity') not found in release archive")
}
