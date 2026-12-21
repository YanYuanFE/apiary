package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
)

func TestStoreLifecycleAndConcurrency(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "apiary.db")

	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	// Re-opening must be idempotent.
	st2, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("re-open idempotency: %v", err)
	}
	_ = st2.Close()

	// Verify WAL mode is active.
	var mode string
	if err := st.readDB.QueryRowContext(ctx, `PRAGMA journal_mode`).Scan(&mode); err != nil {
		t.Fatalf("query journal_mode: %v", err)
	}
	if mode != "wal" {
		t.Fatalf("journal_mode = %q, want wal", mode)
	}

	// Create hive account + identity.
	id, err := identity.Generate(1, "America/Los_Angeles", "en_US.UTF-8")
	if err != nil {
		t.Fatalf("identity.Generate: %v", err)
	}
	acc := HiveAccount{
		ID:       "hive-01",
		Provider: provider.ProviderClaudeCode,
		Label:    "claude-pro-01",
		Email:    "acc01@example.com",
		Status:   hive.StatusProvisioning,
	}
	if err := st.CreateHiveAccount(ctx, acc, id, "admin"); err != nil {
		t.Fatalf("CreateHiveAccount: %v", err)
	}

	// Invalid transition PROVISIONING -> READY should fail.
	if err := st.TransitionHiveStatus(ctx, "hive-01", hive.StatusReady, "admin", ""); err == nil {
		t.Fatal("expected invalid transition PROVISIONING -> READY to fail")
	}

	// Valid transitions: PROVISIONING -> PROBE_EGRESS -> READY.
	if err := st.TransitionHiveStatus(ctx, "hive-01", hive.StatusProbeEgress, "system", ""); err != nil {
		t.Fatalf("transition to PROBE_EGRESS: %v", err)
	}
	if err := st.TransitionHiveStatus(ctx, "hive-01", hive.StatusReady, "system", ""); err != nil {
		t.Fatalf("transition to READY: %v", err)
	}

	list, err := st.ListHiveAccounts(ctx, provider.ProviderClaudeCode)
	if err != nil || len(list) != 1 || list[0].Status != hive.StatusReady {
		t.Fatalf("ListHiveAccounts = %+v, err=%v", list, err)
	}

	// Concurrent guard event writes + overview reads must not hit SQLITE_BUSY.
	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := st.RecordGuardEvent(ctx, GuardEvent{
				RequestID: "req-concurrent",
				Model:     "claude-sonnet-4-5",
				Layer:     "L1",
				Action:    "BLOCK",
				Rule:      "hard:msfconsole",
			}); err != nil {
				t.Errorf("RecordGuardEvent(%d): %v", i, err)
			}
			if _, err := st.Overview(ctx); err != nil {
				t.Errorf("Overview(%d): %v", i, err)
			}
		}(i)
	}
	wg.Wait()

	stats, err := st.Overview(ctx)
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}
	if stats.HivesTotal != 1 || stats.HivesReady != 1 || stats.GuardBlocks24h != 12 {
		t.Fatalf("unexpected overview stats: %+v", stats)
	}

	// Prune with 30d retention keeps fresh rows.
	deleted, err := st.PruneOldLogs(ctx, 30*24*time.Hour)
	if err != nil || deleted != 0 {
		t.Fatalf("PruneOldLogs(30d) deleted=%d err=%v", deleted, err)
	}
}

func TestEgressNodeStoreAndTaint(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "egress.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	node := EgressNode{
		ID:              "eg-us-01",
		Name:            "US Residential 01",
		ShardID:         "shard-0",
		Protocol:        "socks5",
		EncryptedConfig: "ciphertext-blob",
	}
	if err := st.UpsertEgressNode(ctx, node, "admin"); err != nil {
		t.Fatalf("UpsertEgressNode: %v", err)
	}
	if err := st.UpdateEgressProbe(ctx, "eg-us-01", "198.51.100.7", "US", "America/New_York", "en_US.UTF-8", "HEALTHY", 42); err != nil {
		t.Fatalf("UpdateEgressProbe: %v", err)
	}
	if err := st.MarkEgressTainted(ctx, "eg-us-01", provider.ProviderClaudeCode, "system"); err != nil {
		t.Fatalf("MarkEgressTainted: %v", err)
	}

	got, err := st.GetEgressNode(ctx, "eg-us-01")
	if err != nil {
		t.Fatalf("GetEgressNode: %v", err)
	}
	if got.LastIP != "198.51.100.7" || got.Status != "HEALTHY" || len(got.TaintedProviders) != 1 || got.TaintedProviders[0] != "claude_code" {
		t.Fatalf("unexpected egress node: %+v", got)
	}
}

func TestResetHiveIdentityGuardsReadyAndTaintsAtomically(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "reset.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	if err := st.UpsertEgressNode(ctx, EgressNode{
		ID: "eg-old", Name: "Old", ShardID: "shard-0", Protocol: "socks5", EncryptedConfig: "ct1",
	}, "admin"); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertEgressNode(ctx, EgressNode{
		ID: "eg-new", Name: "New", ShardID: "shard-1", Protocol: "socks5", EncryptedConfig: "ct2",
	}, "admin"); err != nil {
		t.Fatal(err)
	}

	id, err := identity.Generate(1, "UTC", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateHiveAccount(ctx, HiveAccount{
		ID: "hive-r1", Provider: provider.ProviderClaudeCode, Status: hive.StatusReady, EgressNodeID: "eg-old",
	}, id, "admin"); err != nil {
		t.Fatal(err)
	}

	// Must refuse resetting a live READY hive.
	if _, err := st.ResetHiveIdentity(ctx, "hive-r1", "eg-new", "UTC", "en_US.UTF-8", "admin"); err == nil {
		t.Fatal("expected ResetHiveIdentity to reject READY hive")
	}

	// Drain first, then reset must succeed and taint eg-old atomically.
	if err := st.TransitionHiveStatus(ctx, "hive-r1", hive.StatusDraining, "admin", ""); err != nil {
		t.Fatal(err)
	}
	newID, err := st.ResetHiveIdentity(ctx, "hive-r1", "eg-new", "UTC", "en_US.UTF-8", "admin")
	if err != nil {
		t.Fatalf("ResetHiveIdentity after drain: %v", err)
	}
	if newID.Generation != 2 {
		t.Fatalf("expected generation 2, got %d", newID.Generation)
	}
	oldNode, err := st.GetEgressNode(ctx, "eg-old")
	if err != nil {
		t.Fatal(err)
	}
	if len(oldNode.TaintedProviders) != 1 || oldNode.TaintedProviders[0] != "claude_code" {
		t.Fatalf("expected eg-old to be tainted for claude_code, got %+v", oldNode.TaintedProviders)
	}

	// Rejects binding an already-tainted node on reset.
	if _, err := st.ResetHiveIdentity(ctx, "hive-r1", "eg-old", "UTC", "en_US.UTF-8", "admin"); err == nil {
		t.Fatal("expected ResetHiveIdentity to reject tainted egress node")
	}
}

func TestPinnedEgressLocalPortAndBannedUnbindAndKeyRevoke(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "pinned.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Insert "eg-z" first, then "eg-a" (alphabetically earlier), then delete "eg-a":
	// "eg-z"'s LocalPort must NEVER shift!
	if err := st.UpsertEgressNode(ctx, EgressNode{
		ID: "eg-z", Name: "Z", ShardID: "shard-0", Protocol: "vless", EncryptedConfig: "ctz",
	}, "admin"); err != nil {
		t.Fatal(err)
	}
	z1, err := st.GetEgressNode(ctx, "eg-z")
	if err != nil || z1.LocalPort < 18100 {
		t.Fatalf("expected allocated LocalPort >= 18100, got %+v err=%v", z1, err)
	}

	if err := st.UpsertEgressNode(ctx, EgressNode{
		ID: "eg-a", Name: "A", ShardID: "shard-0", Protocol: "vless", EncryptedConfig: "cta",
	}, "admin"); err != nil {
		t.Fatal(err)
	}
	a1, err := st.GetEgressNode(ctx, "eg-a")
	if err != nil || a1.LocalPort == z1.LocalPort {
		t.Fatalf("expected distinct LocalPort for eg-a, got a=%d z=%d", a1.LocalPort, z1.LocalPort)
	}

	if err := st.DeleteEgressNode(ctx, "eg-a", "admin"); err != nil {
		t.Fatalf("DeleteEgressNode: %v", err)
	}
	z2, err := st.GetEgressNode(ctx, "eg-z")
	if err != nil || z2.LocalPort != z1.LocalPort {
		t.Fatalf("expected eg-z LocalPort to stay pinned at %d, got %d", z1.LocalPort, z2.LocalPort)
	}

	// BANNED hive reset with empty newEgressNodeID must taint old egress AND clear egress_node_id.
	id, _ := identity.Generate(1, "UTC", "en_US.UTF-8")
	if err := st.CreateHiveAccount(ctx, HiveAccount{
		ID: "hive-ban", Provider: provider.ProviderClaudeCode, Status: hive.StatusBanned, EgressNodeID: "eg-z",
	}, id, "admin"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ResetHiveIdentity(ctx, "hive-ban", "", "UTC", "en_US.UTF-8", "admin"); err != nil {
		t.Fatalf("ResetHiveIdentity banned with empty egress: %v", err)
	}
	acc, err := st.GetHiveAccount(ctx, "hive-ban")
	if err != nil || acc.EgressNodeID != "" {
		t.Fatalf("expected banned account egress_node_id to be cleared when no replacement given, got %+v err=%v", acc, err)
	}
	z3, _ := st.GetEgressNode(ctx, "eg-z")
	if len(z3.TaintedProviders) == 0 {
		t.Fatalf("expected eg-z to be tainted after banned reset, got %+v", z3)
	}

	// GatewayKey create + revoke.
	_, rawKey, err := st.CreateGatewayKey(ctx, "gk-rev", "temp-key", []string{"claude_code"}, 60, 5)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.RevokeGatewayKey(ctx, "gk-rev"); err != nil {
		t.Fatalf("RevokeGatewayKey: %v", err)
	}
	if _, err := st.LookupGatewayKey(ctx, rawKey); err == nil {
		t.Fatal("expected revoked gateway key authentication to fail")
	}

	// System settings upsert + read.
	if _, ok, err := st.GetSetting(ctx, "guard.semantic"); err != nil || ok {
		t.Fatalf("expected unset setting to return ok=false, got ok=%v err=%v", ok, err)
	}
	if err := st.UpsertSetting(ctx, "guard.semantic", "encrypted-blob-v1", "admin"); err != nil {
		t.Fatalf("UpsertSetting: %v", err)
	}
	if val, ok, err := st.GetSetting(ctx, "guard.semantic"); err != nil || !ok || val != "encrypted-blob-v1" {
		t.Fatalf("GetSetting = (%q, %v, %v)", val, ok, err)
	}

	// Late egress binding + probe must propagate timezone & lang onto active hive identity.
	if err := st.UpsertEgressNode(ctx, EgressNode{
		ID: "eg-tokyo", Name: "Tokyo", ShardID: "shard-1", Protocol: "vless", EncryptedConfig: "ct-jp",
	}, "admin"); err != nil {
		t.Fatal(err)
	}
	idTz, _ := identity.Generate(1, "", "")
	if err := st.CreateHiveAccount(ctx, HiveAccount{
		ID: "hive-tz", Provider: provider.ProviderClaudeCode, Status: hive.StatusNeedAuth,
	}, idTz, "admin"); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateHiveEgress(ctx, "hive-tz", "eg-tokyo", "admin"); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateEgressProbe(ctx, "eg-tokyo", "203.0.113.88", "JP", "Asia/Tokyo", "ja_JP.UTF-8", "HEALTHY", 35); err != nil {
		t.Fatal(err)
	}
	gotID, err := st.GetLatestHiveIdentity(ctx, "hive-tz")
	if err != nil || gotID.Timezone != "Asia/Tokyo" || gotID.Lang != "ja_JP.UTF-8" {
		t.Fatalf("expected hive-tz identity locale to sync to Asia/Tokyo / ja_JP.UTF-8, got %+v err=%v", gotID, err)
	}
}

func TestAllowedModelsAndDeleteHiveAccount(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "models-delete.db")

	// Simulate pre-v3 hive_accounts table without allowed_models_json column to verify live upgrade.
	rawDB, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = rawDB.ExecContext(ctx, `
		CREATE TABLE hive_accounts (
			id TEXT PRIMARY KEY,
			provider TEXT NOT NULL,
			label TEXT NOT NULL DEFAULT '',
			email TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL,
			egress_node_id TEXT NOT NULL DEFAULT '',
			runtime_version TEXT NOT NULL DEFAULT '',
			max_active_concurrency INTEGER NOT NULL DEFAULT 2,
			max_parked_slots INTEGER NOT NULL DEFAULT 8,
			quota_5h_used_pct REAL NOT NULL DEFAULT 0,
			quota_7d_used_pct REAL NOT NULL DEFAULT 0,
			reset_5h_at TEXT NOT NULL DEFAULT '',
			reset_7d_at TEXT NOT NULL DEFAULT '',
			family_limits_json TEXT NOT NULL DEFAULT '{}',
			cooldown_until TEXT NOT NULL DEFAULT '',
			warmup_enabled INTEGER NOT NULL DEFAULT 0,
			last_warmed_at TEXT NOT NULL DEFAULT '',
			volume_path TEXT NOT NULL DEFAULT '',
			created_at TEXT NOT NULL,
			updated_at TEXT NOT NULL
		)`)
	if err != nil {
		t.Fatal(err)
	}
	_ = rawDB.Close()

	st, err := Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open migration from pre-v3: %v", err)
	}
	defer st.Close()

	id, err := identity.Generate(1, "America/New_York", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateHiveAccount(ctx, HiveAccount{
		ID:            "pro-01",
		Provider:      provider.ProviderClaudeCode,
		Status:        hive.StatusNeedAuth,
		AllowedModels: []string{"Claude-Sonnet-4-6", "claude-haiku-4-5", "claude-sonnet-4-6"},
	}, id, "admin"); err != nil {
		t.Fatalf("CreateHiveAccount: %v", err)
	}

	got, err := st.GetHiveAccount(ctx, "pro-01")
	if err != nil {
		t.Fatalf("GetHiveAccount: %v", err)
	}
	if len(got.AllowedModels) != 2 || got.AllowedModels[0] != "claude-sonnet-4-6" || got.AllowedModels[1] != "claude-haiku-4-5" {
		t.Fatalf("unexpected initial AllowedModels: %+v", got.AllowedModels)
	}

	if err := st.UpdateHiveEmailIfEmpty(ctx, "pro-01", "discovered@example.com"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ResetHiveIdentity(ctx, "pro-01", "", "America/New_York", "en_US.UTF-8", "admin"); err != nil {
		t.Fatalf("ResetHiveIdentity: %v", err)
	}
	afterReset, err := st.GetHiveAccount(ctx, "pro-01")
	if err != nil || afterReset.Email != "" {
		t.Fatalf("expected ResetHiveIdentity to clear stale email, got %+v err=%v", afterReset, err)
	}
	if err := st.SetHiveEmail(ctx, "pro-01", "fresh@example.com"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateHiveAllowedModels(ctx, "pro-01", nil, "admin"); err != nil {
		t.Fatalf("UpdateHiveAllowedModels(all): %v", err)
	}
	got2, err := st.GetHiveAccount(ctx, "pro-01")
	if err != nil {
		t.Fatal(err)
	}
	if got2.Email != "fresh@example.com" || len(got2.AllowedModels) != 0 {
		t.Fatalf("unexpected updated account: %+v", got2)
	}

	if err := st.RecordUsageRollup(ctx, "pro-01", "gk-1", "claude_code", "claude-sonnet-4-6", 100, 50, 0, 0, 200); err != nil {
		t.Fatal(err)
	}
	deleted, err := st.DeleteHiveAccount(ctx, "pro-01", "admin")
	if err != nil || deleted.ID != "pro-01" {
		t.Fatalf("DeleteHiveAccount: %+v, err=%v", deleted, err)
	}
	if _, err := st.GetHiveAccount(ctx, "pro-01"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows after delete, got %v", err)
	}
	if _, err := st.GetLatestHiveIdentity(ctx, "pro-01"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected identity cascade delete, got %v", err)
	}
}

func TestMergeHiveQuotaReportPreservesMetaAcrossCooldownRecovery(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	id, err := identity.Generate(1, "America/New_York", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateHiveAccount(ctx, HiveAccount{
		ID:       "codex-meta-01",
		Provider: provider.ProviderCodex,
		Status:   hive.StatusReady,
	}, id, "admin"); err != nil {
		t.Fatalf("CreateHiveAccount: %v", err)
	}

	rep := &provider.UsageReport{
		UsageScope:     "full",
		Quota7dUsedPct: 100,
		Reset7dAt:      time.Now().UTC().Add(24 * time.Hour).Format(time.RFC3339),
		HasCredits:     true,
		CreditsBalance: "159.44",
		PlanType:       "free",
	}
	if err := st.MergeHiveQuotaReport(ctx, "codex-meta-01", provider.ProviderCodex, rep); err != nil {
		t.Fatalf("MergeHiveQuotaReport: %v", err)
	}
	if _, err := st.RecoverExpiredCooldowns(ctx); err != nil {
		t.Fatalf("RecoverExpiredCooldowns: %v", err)
	}
	acc, err := st.GetHiveAccount(ctx, "codex-meta-01")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(acc.FamilyLimitsJSON, `"meta:plan_type":"free"`) || !strings.Contains(acc.FamilyLimitsJSON, `"meta:extra_usage":"1"`) {
		t.Fatalf("expected meta:plan_type and meta:extra_usage preserved after RecoverExpiredCooldowns, got %s", acc.FamilyLimitsJSON)
	}

	// Claude Code passive header HasCredits=true with empty CreditsBalance must also persist meta:extra_usage.
	id2, err := identity.Generate(1, "America/New_York", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateHiveAccount(ctx, HiveAccount{
		ID:       "claude-meta-01",
		Provider: provider.ProviderClaudeCode,
		Status:   hive.StatusReady,
	}, id2, "admin"); err != nil {
		t.Fatalf("CreateHiveAccount claude: %v", err)
	}
	if err := st.MergeHiveQuotaReport(ctx, "claude-meta-01", provider.ProviderClaudeCode, &provider.UsageReport{
		UsageScope: "passive",
		HasCredits: true,
	}); err != nil {
		t.Fatalf("MergeHiveQuotaReport claude: %v", err)
	}
	cAcc, err := st.GetHiveAccount(ctx, "claude-meta-01")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(cAcc.FamilyLimitsJSON, `"meta:extra_usage":"1"`) {
		t.Fatalf("expected claude meta:extra_usage=1, got %s", cAcc.FamilyLimitsJSON)
	}
}

func TestSetAccountAlertAndClearLifecycle(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "apiary.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	id, err := identity.Generate(1, "America/New_York", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateHiveAccount(ctx, HiveAccount{
		ID:       "agy-alert-01",
		Provider: provider.ProviderAgy,
		Status:   hive.StatusReady,
	}, id, "admin"); err != nil {
		t.Fatalf("CreateHiveAccount: %v", err)
	}

	if err := st.SetAccountAlert(ctx, "agy-alert-01", "agy_license_invalid", "You do not have a valid license (#3501)"); err != nil {
		t.Fatalf("SetAccountAlert: %v", err)
	}
	acc, err := st.GetHiveAccount(ctx, "agy-alert-01")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(acc.FamilyLimitsJSON, `"meta:alert_code":"agy_license_invalid"`) {
		t.Fatalf("expected alert_code persisted, got %s", acc.FamilyLimitsJSON)
	}

	// Clearing alert explicitly removes both meta:alert_code and meta:alert_message.
	if err := st.SetAccountAlert(ctx, "agy-alert-01", "", ""); err != nil {
		t.Fatalf("clear SetAccountAlert: %v", err)
	}
	acc, err = st.GetHiveAccount(ctx, "agy-alert-01")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(acc.FamilyLimitsJSON, "meta:alert_code") || strings.Contains(acc.FamilyLimitsJSON, "meta:alert_message") {
		t.Fatalf("expected alert cleared, got %s", acc.FamilyLimitsJSON)
	}

	// ClearFamilyCooldown also clears stale alert metadata.
	if err := st.SetAccountAlert(ctx, "agy-alert-01", "agy_verification_required", "Please verify"); err != nil {
		t.Fatalf("SetAccountAlert verify: %v", err)
	}
	cleared, err := st.ClearFamilyCooldown(ctx, "agy-alert-01", "gemini")
	if err != nil || !cleared {
		t.Fatalf("expected ClearFamilyCooldown to clear alert, cleared=%v err=%v", cleared, err)
	}
	acc, err = st.GetHiveAccount(ctx, "agy-alert-01")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(acc.FamilyLimitsJSON, "meta:alert_code") {
		t.Fatalf("expected alert cleared by ClearFamilyCooldown, got %s", acc.FamilyLimitsJSON)
	}

	// FindDuplicateHiveByEmail matches same provider case-insensitively, ignores self & cross-provider.
	if err := st.SetHiveEmail(ctx, "agy-alert-01", "User@Example.com"); err != nil {
		t.Fatal(err)
	}
	dup, err := st.FindDuplicateHiveByEmail(ctx, provider.ProviderAgy, "  user@example.com ", "agy-other")
	if err != nil || dup == nil || dup.ID != "agy-alert-01" {
		t.Fatalf("expected duplicate agy-alert-01, got dup=%+v err=%v", dup, err)
	}
	if self, err := st.FindDuplicateHiveByEmail(ctx, provider.ProviderAgy, "user@example.com", "agy-alert-01"); err != nil || self != nil {
		t.Fatalf("expected self excluded, got %+v err=%v", self, err)
	}
	if cross, err := st.FindDuplicateHiveByEmail(ctx, provider.ProviderCodex, "user@example.com", "codex-1"); err != nil || cross != nil {
		t.Fatalf("expected cross-provider allowed, got %+v err=%v", cross, err)
	}
}

func TestUpdateEgressProbePreservesLastIPOnOffline(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "egress-probe.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	if err := st.UpsertEgressNode(ctx, EgressNode{
		ID: "eg-keep", Name: "keep", ShardID: "shard-0", Protocol: "socks5", EncryptedConfig: "ct",
	}, "admin"); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateEgressProbe(ctx, "eg-keep", "198.51.100.7", "US", "America/New_York", "en_US.UTF-8", "HEALTHY", 120); err != nil {
		t.Fatalf("initial healthy probe: %v", err)
	}

	// Failed re-probe must mark OFFLINE and reset latency without wiping historical IP/geo metadata.
	if err := st.UpdateEgressProbe(ctx, "eg-keep", "", "", "", "", "OFFLINE", 0); err != nil {
		t.Fatalf("offline probe update: %v", err)
	}
	got, err := st.GetEgressNode(ctx, "eg-keep")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "OFFLINE" || got.LatencyMs != 0 {
		t.Fatalf("expected OFFLINE with latency 0, got status=%s latency=%d", got.Status, got.LatencyMs)
	}
	if got.LastIP != "198.51.100.7" || got.Country != "US" || got.Timezone != "America/New_York" || got.Lang != "en_US.UTF-8" {
		t.Fatalf("expected historical IP/geo preserved on OFFLINE, got %+v", got)
	}

	// Subsequent healthy probe with a new IP replaces IP/geo metadata cleanly.
	if err := st.UpdateEgressProbe(ctx, "eg-keep", "203.0.113.9", "JP", "Asia/Tokyo", "ja_JP.UTF-8", "HEALTHY", 88); err != nil {
		t.Fatalf("recovery healthy probe: %v", err)
	}
	got, err = st.GetEgressNode(ctx, "eg-keep")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "HEALTHY" || got.LastIP != "203.0.113.9" || got.Country != "JP" || got.Timezone != "Asia/Tokyo" || got.LatencyMs != 88 {
		t.Fatalf("expected updated healthy metadata, got %+v", got)
	}
}

func TestMergeCodexExhaustedResetDrift(t *testing.T) {
	ctx := t.Context()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "quota.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	old := time.Now().UTC().Truncate(time.Second).Add(3 * time.Hour)
	for _, prov := range []provider.ProviderName{provider.ProviderCodex, provider.ProviderClaudeCode} {
		id, err := identity.Generate(1, "America/New_York", "en_US.UTF-8")
		if err != nil {
			t.Fatal(err)
		}
		account := string(prov) + "-quota"
		if err := st.CreateHiveAccount(ctx, HiveAccount{ID: account, Provider: prov, Status: hive.StatusReady}, id, "admin"); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name          string
			before        time.Time
			pct, newPct   float64
			shift         time.Duration
			keep, partial bool
		}{
			{"later", old, 100, 100, time.Second, false, false},
			{"earlier", old, 100, 100, -time.Second, true, true},
			{"upper bound", old, 100, 100, 10 * time.Minute, false, true},
			{"lower bound", old, 100, 100, -10 * time.Minute, true, false},
			{"later cycle", old, 100, 100, 10*time.Minute + time.Second, false, false},
			{"earlier cycle", old, 100, 100, -10*time.Minute - time.Second, false, false},
			{"reported reset elapsed", old.Add(-3*time.Hour + 4*time.Minute), 100, 100, -5 * time.Minute, false, false},
			{"expired", old.Add(-3*time.Hour - time.Minute), 100, 100, 2 * time.Minute, false, false},
			{"usage down", old, 100, 10, time.Second, false, false},
			{"newly spent", old, 90, 100, time.Second, false, false},
		} {
			before, after := tc.before.Format(time.RFC3339), tc.before.Add(tc.shift).Format(time.RFC3339)
			if err := st.UpdateHiveQuotaSnapshot(ctx, account, tc.pct, tc.pct, before, before); err != nil {
				t.Fatal(err)
			}
			rep := &provider.UsageReport{UsageScope: "full", Quota5hUsedPct: tc.newPct, Quota7dUsedPct: tc.newPct, Reset5hAt: after, Reset7dAt: after}
			want5 := after
			if tc.keep && prov == provider.ProviderCodex {
				want5 = before
			}
			want7 := want5
			if tc.partial {
				rep.UsageScope = "partial"
				rep.Quota7dUsedPct = 0
				rep.Reset7dAt = ""
				want7 = before
			}
			if err := st.MergeHiveQuotaReport(ctx, account, prov, rep); err != nil {
				t.Fatal(err)
			}
			acc, err := st.GetHiveAccount(ctx, account)
			if err != nil {
				t.Fatal(err)
			}
			if acc.Reset5hAt != want5 || acc.Reset7dAt != want7 || acc.Quota5hUsedPct != tc.newPct {
				t.Errorf("%s %s: got %s, %s, %v; want %s, %s, %v", prov, tc.name, acc.Reset5hAt, acc.Reset7dAt, acc.Quota5hUsedPct, want5, want7, tc.newPct)
			}
		}
	}
}

func TestPausedAccountPreservesAlertAndClearFamilyClearsQuota(t *testing.T) {
	ctx := t.Context()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "paused-alert.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ident, err := identity.Generate(1, "UTC", "en_US.UTF-8")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateHiveAccount(ctx, HiveAccount{ID: "grok-free-01", Provider: provider.ProviderGrok, Status: hive.StatusReady}, ident, "admin"); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordFamilyCooldown(ctx, "grok-free-01", "quota:grok", 30*time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := st.SetAccountAlert(ctx, "grok-free-01", "grok_free_usage_exhausted", "free tier exhausted"); err != nil {
		t.Fatal(err)
	}
	if err := st.TransitionHiveStatus(ctx, "grok-free-01", hive.StatusPaused, "gateway", `{"reason":"grok_free_usage_exhausted"}`); err != nil {
		t.Fatal(err)
	}

	// Simulate quota:grok expiry while the account remains PAUSED.
	past := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339)
	expiredJSON := `{"meta:alert_code":"grok_free_usage_exhausted","meta:alert_message":"free tier exhausted","quota:grok":"` + past + `"}`
	if _, err := st.writeDB.ExecContext(ctx, `UPDATE hive_accounts SET family_limits_json = ? WHERE id = ?`, expiredJSON, "grok-free-01"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecoverExpiredCooldowns(ctx); err != nil {
		t.Fatal(err)
	}
	acc, err := st.GetHiveAccount(ctx, "grok-free-01")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(acc.FamilyLimitsJSON, `"quota:grok"`) {
		t.Fatalf("expected expired quota:grok pruned, got %s", acc.FamilyLimitsJSON)
	}
	if !strings.Contains(acc.FamilyLimitsJSON, `"meta:alert_code":"grok_free_usage_exhausted"`) {
		t.Fatalf("expected alert preserved on PAUSED account after cooldown expiry, got %s", acc.FamilyLimitsJSON)
	}

	// Re-add quota:grok and verify ClearFamilyCooldown removes both quota:grok and alert metadata.
	if err := st.RecordFamilyCooldown(ctx, "grok-free-01", "quota:grok", 30*time.Minute); err != nil {
		t.Fatal(err)
	}
	cleared, err := st.ClearFamilyCooldown(ctx, "grok-free-01", "grok")
	if err != nil || !cleared {
		t.Fatalf("expected ClearFamilyCooldown to clear quota:grok, cleared=%v err=%v", cleared, err)
	}
	acc, err = st.GetHiveAccount(ctx, "grok-free-01")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(acc.FamilyLimitsJSON, `"quota:grok"`) || strings.Contains(acc.FamilyLimitsJSON, `"meta:alert_code"`) {
		t.Fatalf("expected quota:grok and alert cleared, got %s", acc.FamilyLimitsJSON)
	}
}

func TestClearAccountCooldownPreservesMetadata(t *testing.T) {
	ctx := t.Context()
	st, err := Open(ctx, filepath.Join(t.TempDir(), "apiary.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	ident, err := identity.Generate(1, "UTC", "en_US.UTF-8")
	if err != nil {
		t.Fatalf("generate identity: %v", err)
	}
	if err := st.CreateHiveAccount(ctx, HiveAccount{
		ID:       "codex-reauth-01",
		Provider: provider.ProviderCodex,
		Label:    "Codex Reauth",
		Status:   hive.StatusReady,
	}, ident, "admin"); err != nil {
		t.Fatalf("create hive: %v", err)
	}
	if err := st.MergeHiveQuotaReport(ctx, "codex-reauth-01", provider.ProviderCodex, &provider.UsageReport{
		UsageScope:     "full",
		PlanType:       "pro",
		HasCredits:     true,
		CreditsBalance: "100.0",
		Windows:        []provider.UsageWindow{{Key: "7d", Utilization: 4}},
	}); err != nil {
		t.Fatalf("merge quota: %v", err)
	}
	if err := st.RecordFamilyCooldown(ctx, "codex-reauth-01", "quota:gpt", 2*time.Hour); err != nil {
		t.Fatalf("record family cooldown: %v", err)
	}
	if err := st.SetAccountAlert(ctx, "codex-reauth-01", "subscription_sharing_user_not_eligible", "not eligible"); err != nil {
		t.Fatalf("set alert: %v", err)
	}
	if err := st.RecordAccountCooldown(ctx, "codex-reauth-01", 2*time.Hour); err != nil {
		t.Fatalf("record account cooldown: %v", err)
	}
	if err := st.TransitionHiveStatus(ctx, "codex-reauth-01", hive.StatusCooldown, "gateway", `{"reason":"test"}`); err != nil {
		t.Fatalf("transition cooldown: %v", err)
	}

	if err := st.ClearAccountCooldown(ctx, "codex-reauth-01"); err != nil {
		t.Fatalf("ClearAccountCooldown: %v", err)
	}
	acc, err := st.GetHiveAccount(ctx, "codex-reauth-01")
	if err != nil {
		t.Fatalf("get hive: %v", err)
	}
	if acc.Status != hive.StatusReady || acc.CooldownUntil != "" {
		t.Fatalf("expected READY with empty cooldown_until, got status=%s cooldown=%q", acc.Status, acc.CooldownUntil)
	}
	if strings.Contains(acc.FamilyLimitsJSON, `"quota:gpt"`) || strings.Contains(acc.FamilyLimitsJSON, `"meta:alert_code"`) || strings.Contains(acc.FamilyLimitsJSON, `"meta:alert_message"`) {
		t.Fatalf("expected cooldown and alert keys removed, got %s", acc.FamilyLimitsJSON)
	}
	if !strings.Contains(acc.FamilyLimitsJSON, `"meta:plan_type":"pro"`) || !strings.Contains(acc.FamilyLimitsJSON, `"meta:extra_usage":"1"`) {
		t.Fatalf("expected non-alert metadata preserved, got %s", acc.FamilyLimitsJSON)
	}
}
