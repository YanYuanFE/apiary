package agybridge

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	agySessionReuseTTL     = 24 * time.Hour
	agySessionReuseMaxSize = 32
)

type agySessionEntry struct {
	proof   *argumentProof
	ID      string    `json:"id"`
	WorkDir string    `json:"place,omitempty"`
	Expires time.Time `json:"expires"`
	Lent    bool      `json:"lent,omitempty"`
	Cloak   int       `json:"cloak,omitempty"`
}

// The account-local index contains hashes and native IDs, never prompts or
// token data. A checkout holds an exclusive lease on the native UUID.
type agySessionCache struct {
	mu         sync.Mutex
	background sync.WaitGroup
	closed     bool
	home       string
	entries    map[string]agySessionEntry
	busy       map[string]bool
	spares     *agySparePool
}

func (c *agySessionCache) open(home string, spares *agySparePool) {
	c.home = home
	c.spares = spares
	c.entries = map[string]agySessionEntry{}
	if home == "" {
		return
	}
	defer c.sweepSnapshotsLocked()
	b, err := os.ReadFile(sessionIndexPath(c.home))
	if err != nil {
		return
	}
	var entries map[string]agySessionEntry
	if json.Unmarshal(b, &entries) != nil {
		return
	}
	for k, e := range entries {
		if _, err := uuid.Parse(e.ID); err != nil || len(e.ID) != 36 || len(k) != 64 || e.Expires.Before(time.Now()) {
			continue
		}
		c.entries[k] = e
	}
}
func sessionIndexPath(home string) string {
	return filepath.Join(home, ".apiary-agy-conversations.json")
}

func (c *agySessionCache) saveLocked(now time.Time) bool {
	var keys []string
	for k, e := range c.entries {
		if e.Expires.Before(now) {
			delete(c.entries, k)
			continue
		}
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b string) int { return c.entries[b].Expires.Compare(c.entries[a].Expires) })
	checkpoints := 0
	for i, k := range keys {
		e := c.entries[k]
		if e.Lent {
			checkpoints++
		}
		if i >= agySessionReuseMaxSize || e.Lent && checkpoints > maxSnapshots {
			delete(c.entries, k)
		}
	}
	if c.home == "" {
		return true
	}
	b, err := json.Marshal(c.entries)
	if err != nil || writePrivateFile(sessionIndexPath(c.home), b) != nil {
		return false
	}
	c.sweepSnapshotsLocked()
	return true
}

func (c *agySessionCache) Take(key, home string, now time.Time) (string, bool) {
	id, _, ok := c.checkout(context.Background(), key, home, now)
	c.release(id)
	return id, ok
}

// Stop all account-local disk work before a new worker can use this home.
func (c *agySessionCache) close() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.background.Wait()
}

func (c *agySessionCache) release(id string) {
	c.mu.Lock()
	delete(c.busy, id)
	if !c.closed {
		c.sweepSnapshotsLocked()
	}
	c.mu.Unlock()
}

func (c *agySessionCache) checkout(ctx context.Context, key, home string, now time.Time) (string, string, bool) {
	return c.checkoutPrefix(ctx, sessionPrefix{key: key}, home, now, false)
}

func (c *agySessionCache) checkoutPrefix(ctx context.Context, prefix sessionPrefix, home string, now time.Time, needCloak bool) (string, string, bool) {
	key := prefix.key
	if key == "" || ctx.Err() != nil {
		return "", "", false
	}
	c.mu.Lock()
	e, ok := c.entries[key]
	if (!ok || e.Expires.Before(now)) && prefix.candidate != nil {
		for k, entry := range c.entries {
			if entry.Expires.After(now) && entry.Expires.After(e.Expires) && prefix.candidate.matches(entry.proof) {
				e, ok, key = entry, true, k
			}
		}
	}
	if c.closed || !ok || c.busy[e.ID] || e.Expires.Before(now) || (needCloak && e.Cloak != agyCloakVersion) {
		c.mu.Unlock()
		return "", "", false
	}
	if c.busy == nil {
		c.busy = map[string]bool{}
	}
	c.busy[e.ID] = true
	c.background.Add(1)
	c.mu.Unlock()
	// Reserve the UUID while staging. Keep the latest durable route until the
	// old snapshot has been validated. Staging failure only loses that snapshot.
	done := make(chan bool, 1)
	go func() {
		defer c.background.Done()
		// A crash during a swap must leave no key pointing to a different
		// branch's contents. Invalidate the routes only after staging passes.
		attempted, detached := false, false
		beforeSwap := func() bool {
			attempted = true
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.closed || ctx.Err() != nil || c.entries[key] != e {
				return false
			}
			prev := maps.Clone(c.entries)
			for k, other := range c.entries {
				if other.ID == e.ID {
					delete(c.entries, k)
				}
			}
			if !c.saveLocked(now) {
				c.entries = prev
				return false
			}
			detached = true
			return true
		}
		var copied bool
		if e.Lent {
			copied = restoreSnapshot(ctx, home, e.ID, c.spares, beforeSwap)
		} else {
			copied = takeSnapshot(ctx, home, e.ID, beforeSwap)
			// A store too large to snapshot is still safe to use exclusively.
			if !attempted {
				beforeSwap()
			}
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if !detached {
			if !attempted && ctx.Err() == nil && c.entries[key] == e {
				delete(c.entries, key)
				c.saveLocked(now)
			}
			done <- false
			return
		}
		if !copied {
			done <- !e.Lent
			return
		}
		checkpoint := e
		checkpoint.Lent = true
		checkpoint.Expires = now.Add(agySessionReuseTTL)
		if _, replaced := c.entries[key]; !replaced {
			c.entries[key] = checkpoint
		}
		done <- c.saveLocked(now)
	}()
	select {
	case ok := <-done:
		if !ok {
			c.release(e.ID)
			return "", "", false
		}
	case <-ctx.Done():
		go func() { <-done; c.release(e.ID) }()
		return "", "", false
	}
	if _, err := os.Stat(ConversationDBPath(home, e.ID)); err != nil || ctx.Err() != nil {
		c.release(e.ID)
		return "", "", false
	}
	return e.ID, e.WorkDir, true
}

func (c *agySessionCache) Put(key, id string, now time.Time) { c.PutWithWorkDir(key, id, "", now) }
func (c *agySessionCache) PutWithWorkDir(key, id, workDir string, now time.Time) {
	c.putPrefix(sessionPrefix{key: key}, id, workDir, now)
}

func (c *agySessionCache) putPrefix(prefix sessionPrefix, id, workDir string, now time.Time) {
	key := prefix.key
	if key == "" || ConversationDBPath(c.home, id) == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if c.entries == nil {
		c.entries = map[string]agySessionEntry{}
	}
	c.entries[key] = agySessionEntry{proof: prefix.candidate, ID: id, WorkDir: workDir, Expires: now.Add(agySessionReuseTTL), Cloak: agyCloakVersion}
	c.saveLocked(now)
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

// Sweep only UUID-named snapshots made for this account. Staging and
// checkout own their scratch directories until the operation finishes.
func (c *agySessionCache) sweepSnapshotsLocked() {
	if c.home == "" {
		return
	}
	keep := map[string]bool{}
	for _, e := range c.entries {
		if e.Lent {
			keep[e.ID] = true
		}
	}
	root := snapshotRoot(c.home)
	dirs, _ := os.ReadDir(root)
	staleCutoff := time.Now().Add(-10 * time.Minute)
	for _, dir := range dirs {
		id := dir.Name()
		if !dir.IsDir() || keep[id] || c.busy[id] {
			continue
		}
		if strings.HasPrefix(id, ".take-") || strings.HasPrefix(id, ".stage-") {
			if info, err := dir.Info(); err == nil && info.ModTime().Before(staleCutoff) {
				_ = os.RemoveAll(filepath.Join(root, id))
			}
			continue
		}
		if len(id) != 36 {
			continue
		}
		if _, err := uuid.Parse(id); err == nil {
			_ = os.RemoveAll(filepath.Join(root, id))
		}
	}
}
