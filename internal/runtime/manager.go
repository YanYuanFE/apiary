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
	goruntime "runtime"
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
	Tool          string `json:"tool,omitempty"`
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
		Tool:          "claude",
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
	return m.ListStagedTool("claude", activeBin)
}

// ValidTool reports whether tool is a supported staged CLI runtime name.
func ValidTool(tool string) bool {
	switch strings.ToLower(strings.TrimSpace(tool)) {
	case "claude", "grok", "agy":
		return true
	default:
		return false
	}
}

// GetActiveTool returns the explicitly activated version for tool (stored in <rootDir>/<tool>/.active).
func (m *Manager) GetActiveTool(tool string) string {
	tool = strings.ToLower(strings.TrimSpace(tool))
	if !ValidTool(tool) {
		return ""
	}
	b, err := os.ReadFile(filepath.Join(m.rootDir, tool, ".active"))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// SetActiveTool persists version as the default active binary for tool after verifying it exists on disk.
func (m *Manager) SetActiveTool(tool, version string) (*StagedBinary, error) {
	tool = strings.ToLower(strings.TrimSpace(tool))
	version = strings.TrimSpace(version)
	if !ValidTool(tool) {
		return nil, fmt.Errorf("unsupported runtime tool %q", tool)
	}
	if version == "" || strings.Contains(version, "..") || strings.ContainsAny(version, "/\\") {
		return nil, fmt.Errorf("invalid version %q", version)
	}
	binPath := filepath.Join(m.rootDir, tool, version, tool)
	info, err := os.Stat(binPath)
	if err != nil || info.IsDir() {
		return nil, fmt.Errorf("staged binary %s %s not found", tool, version)
	}
	activeFile := filepath.Join(m.rootDir, tool, ".active")
	tmpFile := activeFile + ".tmp"
	if err := os.WriteFile(tmpFile, []byte(version+"\n"), 0o644); err != nil {
		return nil, err
	}
	if err := os.Rename(tmpFile, activeFile); err != nil {
		_ = os.Remove(tmpFile)
		return nil, err
	}
	return &StagedBinary{
		Tool:          tool,
		Version:       version,
		ABI:           DefaultContainerABI,
		BinaryPath:    binPath,
		ContainerPath: ContainerToolBinaryPath(tool, version),
		SizeBytes:     info.Size(),
		ModifiedAt:    info.ModTime().UTC().Format(time.RFC3339),
		Active:        true,
	}, nil
}

// DetectContainerABI returns the recommended Linux container ABI for the current host
// (honoring APIARY_CONTAINER_ABI if explicitly configured).
func DetectContainerABI() string {
	if envABI := strings.TrimSpace(os.Getenv("APIARY_CONTAINER_ABI")); allowedABIs[envABI] {
		return envABI
	}
	if goruntime.GOARCH == "arm64" {
		return "linux-arm64"
	}
	return DefaultContainerABI
}

// ContainerBinaryPath returns the read-only path inside a Hive Pod for a Claude Code version.
func ContainerBinaryPath(version string) string {
	return ContainerToolBinaryPath("claude", version)
}

// ContainerToolBinaryPath returns the read-only path inside a Hive Pod for any staged CLI tool.
func ContainerToolBinaryPath(tool, version string) string {
	return "/runtimes/" + tool + "/" + version + "/" + tool
}

// ListStagedTool scans <rootDir>/<tool>/<version>/<tool> and returns all staged versions for tool.
func (m *Manager) ListStagedTool(tool, activeBin string) ([]StagedBinary, error) {
	tool = strings.ToLower(strings.TrimSpace(tool))
	if tool == "" {
		tool = "claude"
	}
	if !ValidTool(tool) {
		return nil, fmt.Errorf("unsupported runtime tool %q", tool)
	}
	base := filepath.Join(m.rootDir, tool)
	entries, err := os.ReadDir(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return []StagedBinary{}, nil
		}
		return nil, err
	}
	pinnedVer := m.GetActiveTool(tool)
	cleanActive := ""
	if strings.TrimSpace(activeBin) != "" {
		cleanActive = filepath.Clean(activeBin)
	}
	var out []StagedBinary
	hasActive := false
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		ver := entry.Name()
		binPath := filepath.Join(base, ver, tool)
		info, err := os.Stat(binPath)
		if err != nil || info.IsDir() {
			continue
		}
		isActive := false
		if pinnedVer != "" {
			isActive = ver == pinnedVer
		} else if cleanActive != "" {
			isActive = filepath.Clean(binPath) == cleanActive
		}
		if isActive {
			hasActive = true
		}
		out = append(out, StagedBinary{
			Tool:          tool,
			Version:       ver,
			ABI:           DefaultContainerABI,
			BinaryPath:    binPath,
			ContainerPath: ContainerToolBinaryPath(tool, ver),
			SizeBytes:     info.Size(),
			ModifiedAt:    info.ModTime().UTC().Format(time.RFC3339),
			Active:        isActive,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ModifiedAt > out[j].ModifiedAt
	})
	if !hasActive && len(out) > 0 {
		out[0].Active = true
	}
	return out, nil
}
