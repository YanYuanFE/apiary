package agybridge

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const (
	agySessionReuseTTL     = 30 * time.Minute
	agySessionReuseMaxSize = 512
)

type agySessionEntry struct {
	convUUID  string
	workDir   string
	expiresAt time.Time
}

// agySessionCache maps a (gatewayKey, model, conversation-prefix) hash to the native agy
// conversation UUID so multi-turn chats reuse `--conversation <uuid>` and only send the
// latest user turn, falling back to full transcript rebuild if resume fails.
type agySessionCache struct {
	mu      sync.Mutex
	entries map[string]agySessionEntry
}

func (c *agySessionCache) Take(key, homeDir string, now time.Time) (string, bool) {
	id, _, ok := c.TakeWithWorkDir(key, homeDir, now)
	return id, ok
}

func (c *agySessionCache) TakeWithWorkDir(key, homeDir string, now time.Time) (string, string, bool) {
	if c == nil || key == "" {
		return "", "", false
	}
	if now.IsZero() {
		now = time.Now()
	}
	c.mu.Lock()
	ent, ok := c.entries[key]
	if ok {
		delete(c.entries, key)
	}
	c.mu.Unlock()
	if !ok || now.After(ent.expiresAt) || ent.convUUID == "" {
		return "", "", false
	}
	dbPath := ConversationDBPath(homeDir, ent.convUUID)
	if dbPath == "" {
		return "", "", false
	}
	if _, err := os.Stat(dbPath); err != nil {
		return "", "", false
	}
	return ent.convUUID, ent.workDir, true
}

func (c *agySessionCache) Put(key, convUUID string, now time.Time) {
	c.PutWithWorkDir(key, convUUID, "", now)
}

func (c *agySessionCache) PutWithWorkDir(key, convUUID, workDir string, now time.Time) {
	if c == nil || key == "" || strings.TrimSpace(convUUID) == "" {
		return
	}
	if now.IsZero() {
		now = time.Now()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[string]agySessionEntry)
	}
	if len(c.entries) >= agySessionReuseMaxSize {
		for k, v := range c.entries {
			if now.After(v.expiresAt) {
				delete(c.entries, k)
			}
		}
		if len(c.entries) >= agySessionReuseMaxSize {
			var oldestKey string
			var oldestExp time.Time
			for k, v := range c.entries {
				if oldestKey == "" || v.expiresAt.Before(oldestExp) {
					oldestKey, oldestExp = k, v.expiresAt
				}
			}
			if oldestKey != "" {
				delete(c.entries, oldestKey)
			}
		}
	}
	c.entries[key] = agySessionEntry{
		convUUID:  strings.TrimSpace(convUUID),
		workDir:   strings.TrimSpace(workDir),
		expiresAt: now.Add(agySessionReuseTTL),
	}
}

func agyConversationUUIDFromDB(dbPath string) string {
	if strings.TrimSpace(dbPath) == "" {
		return ""
	}
	base := filepath.Base(dbPath)
	if !strings.HasSuffix(base, ".db") {
		return ""
	}
	id := strings.TrimSuffix(base, ".db")
	if id == "" || strings.ContainsAny(id, "/\\") || strings.Contains(id, "..") {
		return ""
	}
	return id
}

func fingerprintChatPrefix(scopeKey, model string, req chatReq, excludeLast bool, appendAssistant string) string {
	if strings.TrimSpace(scopeKey) == "" || len(req.Messages) == 0 {
		return ""
	}
	end := len(req.Messages)
	if excludeLast {
		end--
	}
	if end <= 0 {
		return ""
	}
	h := sha256.New()
	_, _ = h.Write([]byte(strings.TrimSpace(scopeKey)))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(strings.TrimSpace(model)))
	_, _ = h.Write([]byte{0})
	for i := 0; i < end; i++ {
		m := req.Messages[i]
		_, _ = h.Write([]byte(strings.TrimSpace(m.Role)))
		_, _ = h.Write([]byte{':'})
		_, _ = h.Write([]byte(strings.TrimSpace(extractMsgText(m.Content))))
		_, _ = h.Write([]byte{0})
	}
	if appendAssistant != "" {
		_, _ = h.Write([]byte("assistant:"))
		_, _ = h.Write([]byte(strings.TrimSpace(appendAssistant)))
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}
