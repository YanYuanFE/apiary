package grokbridge

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/google/uuid"
)

const (
	grokUUIDv7MinUnixMs int64 = 1_577_836_800_000
	grokUUIDv7MaxUnixMs int64 = 4_102_444_800_000
)

func absGrokPath(dir string) string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return ""
	}
	if abs, err := filepath.Abs(dir); err == nil {
		return abs
	}
	return dir
}

func deterministicGrokUUIDv4(material string) string {
	sum := sha256.Sum256([]byte(material))
	var b [16]byte
	copy(b[:], sum[:16])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	u, _ := uuid.FromBytes(b[:])
	return u.String()
}

func deriveGrokAgentSeed(accountID, installationID string) string {
	if raw := strings.TrimSpace(installationID); raw != "" {
		if parsed, err := uuid.Parse(raw); err == nil {
			return strings.ToLower(parsed.String())
		}
	}
	if acc := strings.TrimSpace(accountID); acc != "" {
		return deterministicGrokUUIDv4("apiary:grok-agent-id:v1:" + acc)
	}
	return ""
}

func readValidGrokAgentID(path string) (id string, exists bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", !errors.Is(err, os.ErrNotExist)
	}
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || strings.ContainsAny(trimmed, "\r\n\x00") {
		return "", true
	}
	parsed, perr := uuid.Parse(trimmed)
	if perr != nil {
		return "", true
	}
	return strings.ToLower(parsed.String()), true
}

func writeGrokAgentIDAtomic(path string, content []byte, perm os.FileMode, replace bool) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".apiary-agent-id-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err = f.Write(content); err == nil {
		err = f.Chmod(perm)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if replace {
		return os.Rename(tmp, path)
	}
	if err := os.Link(tmp, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil
		}
		if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, syscall.EXDEV) {
			// Fallback on filesystems without hardlink support.
			ef, oerr := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
			if oerr != nil {
				if errors.Is(oerr, os.ErrExist) {
					return nil
				}
				return oerr
			}
			_, werr := ef.Write(content)
			if cerr := ef.Close(); werr == nil {
				werr = cerr
			}
			return werr
		}
		return err
	}
	return nil
}

// EnsureAgentID resolves the account's persistent Grok agent_id:
//   - If <volumeDir>/agent_id exists and contains a valid UUID, returns its
//     canonical lowercase string unchanged (preserving established CLI identities).
//   - If missing, or if the file is empty/corrupt, atomically seeds/repairs
//     <volumeDir>/agent_id from installationID or accountID so both HTTP requests
//     and CLI logins/renewals share the exact same persistent UUID.
//   - Returns "" when neither a valid on-disk agent_id nor account/installation
//     seed is available.
func EnsureAgentID(volumeDir, accountID, installationID string) string {
	vol := absGrokPath(volumeDir)
	if vol != "" {
		agentPath := filepath.Join(vol, "agent_id")
		if existing, exists := readValidGrokAgentID(agentPath); existing != "" {
			return existing
		} else {
			seed := deriveGrokAgentSeed(accountID, installationID)
			if seed == "" {
				return ""
			}
			if err := writeGrokAgentIDAtomic(agentPath, []byte(seed), 0o600, exists); err == nil {
				if got, _ := readValidGrokAgentID(agentPath); got != "" {
					return got
				}
			}
			return seed
		}
	}
	return deriveGrokAgentSeed(accountID, installationID)
}

func isStrictGrokUUIDv7(u uuid.UUID) bool {
	if u.Version() != 7 || u.Variant() != uuid.RFC4122 {
		return false
	}
	ms := int64(u[0])<<40 | int64(u[1])<<32 | int64(u[2])<<24 | int64(u[3])<<16 | int64(u[4])<<8 | int64(u[5])
	return ms >= grokUUIDv7MinUnixMs && ms <= grokUUIDv7MaxUnixMs
}

// scopeGrokConvID deterministically isolates a caller conversation/cache key
// into an account's private namespace derived from its persistent agentID.
// Within the same account, identical inputs map identically (preserving prompt
// cache hits); across accounts, identical caller keys never collide.
// Always emits a valid UUID string (UUIDv7 preserving 48-bit ms timestamp when
// input is strict RFC 4122 UUIDv7, otherwise deterministic UUIDv4) to match
// native Grok CLI's x-grok-session-id / x-grok-conv-id format.
func scopeGrokConvID(agentID, raw string) string {
	trimmed := strings.TrimSpace(raw)
	agentID = strings.TrimSpace(agentID)
	if trimmed == "" || agentID == "" {
		return trimmed
	}
	namespace := "apiary:grok-conv:v1:" + agentID
	if parsed, err := uuid.Parse(trimmed); err == nil {
		canonical := strings.ToLower(parsed.String())
		if isStrictGrokUUIDv7(parsed) {
			sum := sha256.Sum256([]byte(namespace + "\x00" + canonical))
			var out [16]byte
			copy(out[:6], parsed[:6])
			copy(out[6:], sum[:10])
			out[6] = (out[6] & 0x0f) | 0x70
			out[8] = (out[8] & 0x3f) | 0x80
			scoped, _ := uuid.FromBytes(out[:])
			return scoped.String()
		}
		return deterministicGrokUUIDv4(namespace + "\x00" + canonical)
	}
	return deterministicGrokUUIDv4(namespace + "\x00" + trimmed)
}

func rewriteGrokPromptCacheKey(body []byte, scoped string) []byte {
	if len(body) == 0 || scoped == "" || !bytes.Contains(body, []byte(`"prompt_cache_key"`)) {
		return body
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil || m == nil {
		return body
	}
	cur, ok := m["prompt_cache_key"].(string)
	if !ok || strings.TrimSpace(cur) == "" || cur == scoped {
		return body
	}
	m["prompt_cache_key"] = scoped
	out, err := json.Marshal(m)
	if err != nil {
		return body
	}
	return out
}
