package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

const (
	DefaultClaudeReleaseBase = "https://downloads.claude.ai/claude-code-releases"
	DefaultContainerABI      = "linux-x64" // Debian 13 Slim glibc
	maxRuntimeDownloadBytes  = 600 << 20   // 600 MiB safety cap
)

var (
	validSemVerRe = regexp.MustCompile(`^v?[0-9]+\.[0-9]+\.[0-9]+([a-zA-Z0-9.-]+)?$`)
	allowedABIs   = map[string]bool{
		"linux-x64":        true,
		"linux-arm64":      true,
		"linux-x64-musl":   true,
		"linux-arm64-musl": true,
		"darwin-arm64":     true,
		"darwin-x64":       true,
	}
)

// ReleaseManifest mirrors Anthropic's release manifest.json structure.
type ReleaseManifest struct {
	Version   string `json:"version"`
	Platforms map[string]struct {
		Checksum string `json:"checksum"`
		Size     int64  `json:"size"`
	} `json:"platforms"`
}

// StagedBinary is the verified on-disk result ready for read-only parent dir mounting.
type StagedBinary struct {
	Version       string `json:"version"`
	ABI           string `json:"abi"`
	SHA256        string `json:"sha256,omitempty"`
	BinaryPath    string `json:"binary_path"`
	ContainerPath string `json:"container_path"`
	SizeBytes     int64  `json:"size_bytes"`
	ModifiedAt    string `json:"modified_at"`
	Active        bool   `json:"active"`
}

// Manager downloads, SHA-256 verifies, and stages official CLI binaries under a parent directory
// mounted read-only into all Hive Pods so version upgrades/rollbacks never require container rebuilds.
type Manager struct {
	rootDir     string
	releaseBase string
	client      *http.Client
}

func NewManager(rootDir, releaseBase string) *Manager {
	if releaseBase == "" {
		releaseBase = DefaultClaudeReleaseBase
	}
	return &Manager{
		rootDir:     rootDir,
		releaseBase: strings.TrimRight(releaseBase, "/"),
		client:      &http.Client{Timeout: 5 * time.Minute},
	}
}

// StageVersion downloads version for the explicit container ABI (never guessing host ABI),
// verifies SHA-256 and size, and atomically installs it under <rootDir>/claude/<version>/claude.
func (m *Manager) StageVersion(ctx context.Context, version, abi string) (*StagedBinary, error) {
	version = strings.TrimSpace(version)
	if !validSemVerRe.MatchString(version) || strings.Contains(version, "..") {
		return nil, fmt.Errorf("invalid version %q (must be SemVer)", version)
	}
	if abi == "" {
		abi = DefaultContainerABI
	}
	if !allowedABIs[abi] {
		return nil, fmt.Errorf("unsupported abi %q", abi)
	}

	manifestURL := fmt.Sprintf("%s/%s/manifest.json", m.releaseBase, version)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, manifestURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch manifest: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("manifest HTTP %d", resp.StatusCode)
	}
	var mf ReleaseManifest
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&mf); err != nil {
		return nil, fmt.Errorf("decode manifest: %w", err)
	}
	plat, ok := mf.Platforms[abi]
	if !ok || plat.Checksum == "" {
		return nil, fmt.Errorf("abi %q not found in manifest for %s", abi, version)
	}

	destDir := filepath.Join(m.rootDir, "claude", version)
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return nil, err
	}
	destPath := filepath.Join(destDir, "claude")

	binURL := fmt.Sprintf("%s/%s/%s/claude", m.releaseBase, version, abi)
	binReq, err := http.NewRequestWithContext(ctx, http.MethodGet, binURL, nil)
	if err != nil {
		return nil, err
	}
	binResp, err := m.client.Do(binReq)
	if err != nil {
		return nil, fmt.Errorf("download binary: %w", err)
	}
	defer binResp.Body.Close()
	if binResp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("binary download HTTP %d", binResp.StatusCode)
	}

	tmpFile, err := os.CreateTemp(destDir, ".claude-*.tmp")
	if err != nil {
		return nil, err
	}
	tmpPath := tmpFile.Name()
	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(tmpFile, h), io.LimitReader(binResp.Body, maxRuntimeDownloadBytes+1))
	closeErr := tmpFile.Close()
	if copyErr != nil || closeErr != nil {
		_ = os.Remove(tmpPath)
		return nil, errors.Join(copyErr, closeErr)
	}
	if n > maxRuntimeDownloadBytes {
		_ = os.Remove(tmpPath)
		return nil, errors.New("binary exceeds maximum allowed download size")
	}
	if plat.Size > 0 && n != plat.Size {
		_ = os.Remove(tmpPath)
		return nil, fmt.Errorf("binary size mismatch: got %d, want %d", n, plat.Size)
	}
	gotSum := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(gotSum, plat.Checksum) {
		_ = os.Remove(tmpPath)
		return nil, fmt.Errorf("sha256 mismatch: got %s, want %s", gotSum, plat.Checksum)
	}
	if err := os.Chmod(tmpPath, 0o755); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}
	if err := os.Rename(tmpPath, destPath); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}

	return &StagedBinary{
		Version:       version,
		ABI:           abi,
		SHA256:        gotSum,
		BinaryPath:    destPath,
		ContainerPath: ContainerBinaryPath(version),
		SizeBytes:     n,
		ModifiedAt:    time.Now().UTC().Format(time.RFC3339),
	}, nil
}

// RootDir returns the host root directory holding staged runtime versions.
func (m *Manager) RootDir() string { return m.rootDir }

// LatestVersion queries Anthropic's release channel for the latest Claude Code version string.
func (m *Manager) LatestVersion(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, m.releaseBase+"/latest", nil)
	if err != nil {
		return "", err
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("fetch latest version: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("latest version HTTP %d", resp.StatusCode)
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, 128))
	if err != nil {
		return "", err
	}
	ver := strings.TrimSpace(string(b))
	if ver == "" || strings.Contains(ver, "..") || strings.Contains(ver, "/") {
		return "", fmt.Errorf("invalid latest version %q", ver)
	}
	return ver, nil
}

// ListStaged scans <rootDir>/claude/<version>/claude and returns all staged versions.
func (m *Manager) ListStaged(activeBin string) ([]StagedBinary, error) {
	base := filepath.Join(m.rootDir, "claude")
	entries, err := os.ReadDir(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []StagedBinary{}, nil
		}
		return nil, err
	}
	cleanActive := ""
	if strings.TrimSpace(activeBin) != "" {
		cleanActive = filepath.Clean(activeBin)
	}
	var out []StagedBinary
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		ver := entry.Name()
		binPath := filepath.Join(base, ver, "claude")
		info, err := os.Stat(binPath)
		if err != nil || info.IsDir() {
			continue
		}
		out = append(out, StagedBinary{
			Version:       ver,
			ABI:           DefaultContainerABI,
			BinaryPath:    binPath,
			ContainerPath: ContainerBinaryPath(ver),
			SizeBytes:     info.Size(),
			ModifiedAt:    info.ModTime().UTC().Format(time.RFC3339),
			Active:        cleanActive != "" && filepath.Clean(binPath) == cleanActive,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ModifiedAt > out[j].ModifiedAt
	})
	return out, nil
}

// ContainerBinaryPath returns the read-only path inside a Hive Pod for version.
func ContainerBinaryPath(version string) string {
	return "/runtimes/claude/" + version + "/claude"
}
