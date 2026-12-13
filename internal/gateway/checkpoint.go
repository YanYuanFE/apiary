package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/codexbridge"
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

// The original writer's permissions can change between compaction and
// replay. Stickiness, balancing, and a queued retry cannot override them.
func canReadCheckpoint(writer store.CheckpointWriter, seats []scheduler.Seat, req scheduler.RequestContext, key *store.GatewayKey, explicit bool) bool {
	if explicit && writer.Provider != req.Provider || req.IsToolWakeup && writer.AccountID != req.StickyPodID {
		return false
	}
	if len(key.AllowedProviders) > 0 && !slices.Contains(key.AllowedProviders, string(writer.Provider)) {
		return false
	}
	req.RequireCatalog = writer.Provider != req.Provider
	req.Provider = writer.Provider
	owner, ok := scheduler.FindSeat(seats, writer.AccountID)
	return ok && owner.CanServe(req)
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
	writer := store.CheckpointWriter{AccountID: seat.AccountID, Provider: seat.Provider}
	if err := gw.Store.RecordCheckpoint(ctx, digest, writer); err != nil {
		slog.Error("could not save compaction writer", "error", err)
	}
}
