package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/provider"
	"github.com/apiary-dev/apiary/internal/scheduler"
	"github.com/apiary-dev/apiary/internal/store"
)

type checkpointKey struct{}

type checkpointItem struct {
	Type      string
	Encrypted string `json:"encrypted_content"`
}

func (item checkpointItem) digest() string {
	if (item.Type != "compaction" && item.Type != "compaction_summary") ||
		item.Encrypted == "" || strings.HasPrefix(item.Encrypted, "magpie1:") {
		return ""
	}
	digest := sha256.Sum256([]byte(item.Encrypted))
	return hex.EncodeToString(digest[:])
}

// The Codex worker accepts a single object as shorthand for an input array.
func checkpointItems(input json.RawMessage) []json.RawMessage {
	if len(input) == 0 {
		return nil
	}
	if input[0] == '{' {
		return []json.RawMessage{input}
	}
	var items []json.RawMessage
	if input[0] != '[' || json.Unmarshal(input, &items) != nil {
		return nil
	}
	return items
}

// Inspect only top-level input items, after expanding previous_response_id.
// Text and nested tool arguments containing a seal must not affect routing.
func checkpointInput(body []byte) (digests []string, trigger bool) {
	if !bytes.Contains(body, []byte("compaction")) && !bytes.Contains(body, []byte(`\u`)) {
		return nil, false
	}
	var q struct{ Input json.RawMessage }
	if json.Unmarshal(body, &q) != nil {
		return nil, false
	}
	for _, raw := range checkpointItems(q.Input) {
		var item checkpointItem
		if json.Unmarshal(raw, &item) != nil {
			continue
		}
		if item.Type == "compaction_trigger" {
			trigger = true
		} else if digest := item.digest(); digest != "" {
			digests = append(digests, digest)
		}
	}
	return digests, trigger
}

// Terminal responses sometimes omit items already sent with output_item.done.
func (w *historyWriter) observeCheckpoint(raw []byte) {
	var item checkpointItem
	if json.Unmarshal(raw, &item) == nil {
		if digest := item.digest(); digest != "" {
			w.checkpoint = digest
		}
	}
}

type checkpointReaderKey struct{}
type checkpointPair struct{ writer, reader string }
type checkpointRefusals struct {
	sync.Mutex
	pairs map[checkpointPair]time.Time
}

// A refusal concerns a directed pair, never the health of either account.
func (c *checkpointRefusals) note(writer, reader string, now time.Time) {
	c.Lock()
	defer c.Unlock()
	if c.pairs == nil {
		c.pairs = make(map[checkpointPair]time.Time)
	}
	c.pairs[checkpointPair{writer, reader}] = now
	if len(c.pairs) > 1024 {
		var oldest checkpointPair
		var at time.Time
		for k, t := range c.pairs {
			if at.IsZero() || t.Before(at) {
				oldest, at = k, t
			}
		}
		delete(c.pairs, oldest)
	}
}

// Only a ChatGPT account may read a sibling's seal. Carry the allowlist
// through queue waits, cooldown probes and retries. Eligibility (including
// model and group checks) is re-evaluated on each new snapshot.
func (gw *Gateway) routeCheckpoint(writer store.CheckpointWriter, seats []scheduler.Seat, req *scheduler.RequestContext, key *store.GatewayKey, explicit bool) bool {
	if explicit && writer.Provider != req.Provider || req.IsToolWakeup && writer.AccountID != req.StickyPodID {
		return false
	}
	if len(key.AllowedProviders) > 0 && !slices.Contains(key.AllowedProviders, string(writer.Provider)) {
		return false
	}
	owner, found := scheduler.FindSeat(seats, writer.AccountID)
	if writer.GroupKnown && writer.GroupID != req.RequiredGroupID || !found && !writer.GroupKnown || found && (owner.GroupID != req.RequiredGroupID || owner.Provider != writer.Provider) {
		return false
	}
	check := *req
	check.RequireCatalog = writer.Provider != req.Provider
	check.Provider = writer.Provider
	if writer.Provider != provider.ProviderCodex || req.IsToolWakeup {
		if !found || !owner.CanServe(check) {
			return false
		}
		req.RequiredAccountID = writer.AccountID
		return true
	}
	readers := make(map[string]bool)
	gw.refusals.Lock()
	defer gw.refusals.Unlock()
	for _, s := range seats {
		if !s.CanServe(check) {
			continue
		}
		if t, ok := gw.refusals.pairs[checkpointPair{writer.AccountID, s.AccountID}]; ok && req.Now.Sub(t) < 30*24*time.Hour {
			continue
		}
		readers[s.AccountID] = true
	}
	if len(readers) == 0 {
		return false
	}
	req.CheckpointReaders = readers
	req.StickyPodID = writer.AccountID
	return true
}

func checkpointBusy(w http.ResponseWriter, id string, seats []scheduler.Seat, req scheduler.RequestContext) bool {
	owner, ok := scheduler.FindSeat(seats, id)
	if !ok || !owner.CanServe(req) || owner.Eligible(req) {
		return false
	}
	w.Header().Set("Retry-After", strconv.Itoa(checkpointWait(owner, req)))
	writeErr(w, 429, "rate_limit_error", "compaction_account_busy", "The account that compacted this conversation is temporarily unavailable. Other accounts could not read its compaction.")
	return true
}

func checkpointWait(owner scheduler.Seat, req scheduler.RequestContext) int {
	pool := provider.ModelPool(req.Provider, req.Model)
	s := owner.ForPool(pool)
	until := s.RestingUntil
	for _, t := range []time.Time{s.OverloadUntil, s.CooldownUntil, s.FamilyCooldowns[pool], s.ExhaustedPools[pool]} {
		if t.After(until) {
			until = t
		}
	}
	if s.Quota5hUsedPct >= 100 && s.Reset5hAt.After(until) {
		until = s.Reset5hAt
	}
	if s.Quota7dUsedPct >= 100 && s.Reset7dAt.After(until) {
		until = s.Reset7dAt
	}
	return max(2, int(math.Ceil(time.Until(until).Seconds())))
}

// An auxiliary Codex call can use a model the conversation's writer cannot
// serve. In that case only the auxiliary request may omit the compaction.
func compactionAside(header http.Header, body []byte, model string) bool {
	switch codexbridge.CallKind(header, body) {
	case "guardian", "auto_review", "guardian_review", "memory_consolidation", "memgen", "memory",
		"thread_title", "thread_title_reconsideration", "title_generation", "title", "thread_description",
		"thread_summary", "composer_predictions", "collab_spawn", "thread_spawn", "agent_job",
		"ambient_suggestions", "ambient_suggestion_safety":
		return true
	}
	return model == "codex-auto-review"
}

func withoutCompaction(body []byte) ([]byte, bool) {
	var q map[string]json.RawMessage
	if json.Unmarshal(body, &q) != nil {
		return nil, false
	}
	items := checkpointItems(q["input"])
	kept := slices.DeleteFunc(items, func(raw json.RawMessage) bool {
		var item struct{ Type string }
		return json.Unmarshal(raw, &item) == nil && (item.Type == "compaction" || item.Type == "compaction_summary")
	})
	if len(kept) == len(items) {
		return nil, false
	}
	q["input"], _ = json.Marshal(kept)
	b, err := json.Marshal(q)
	return b, err == nil
}

func (gw *Gateway) recordCheckpoint(ctx context.Context, digest string, seat scheduler.Seat) {
	if digest == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	writer := store.CheckpointWriter{AccountID: seat.AccountID, Provider: seat.Provider, GroupKnown: true, GroupID: seat.GroupID}
	if err := gw.Store.RecordCheckpoint(ctx, digest, writer); err != nil {
		slog.Error("could not save compaction writer", "error", err)
	}
}
