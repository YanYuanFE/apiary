package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/hive"
	"github.com/apiary-dev/apiary/internal/identity"
	"github.com/apiary-dev/apiary/internal/provider"
	_ "modernc.org/sqlite"
)

// Store wraps a WAL-mode SQLite database with separate write (max 1 conn) and read pools.
type Store struct {
	writeDB *sql.DB
	readDB  *sql.DB
}

// HiveAccount is the persisted state of one subscription Hive Pod.
type HiveAccount struct {
	ID                   string                `json:"id"`
	Provider             provider.ProviderName `json:"provider"`
	GroupID              string                `json:"group_id"`
	Label                string                `json:"label"`
	Email                string                `json:"email"`
	Status               hive.Status           `json:"status"`
	EgressNodeID         string                `json:"egress_node_id"`
	RuntimeVersion       string                `json:"runtime_version"`
	MaxActiveConcurrency int                   `json:"max_active_concurrency"`
	MaxParkedSlots       int                   `json:"max_parked_slots"`
	Quota5hUsedPct       float64               `json:"quota_5h_used_pct"`
	Quota7dUsedPct       float64               `json:"quota_7d_used_pct"`
	Reset5hAt            string                `json:"reset_5h_at"`
	Reset7dAt            string                `json:"reset_7d_at"`
	FamilyLimitsJSON     string                `json:"family_limits_json"`
	AllowedModels        []string              `json:"allowed_models"`
	CooldownUntil        string                `json:"cooldown_until"`
	WarmupEnabled        bool                  `json:"warmup_enabled"`
	LastWarmedAt         string                `json:"last_warmed_at"`
	LastUsedAt           string                `json:"last_used_at,omitempty"`
	VolumePath           string                `json:"volume_path"`
	CreatedAt            string                `json:"created_at"`
	UpdatedAt            string                `json:"updated_at"`
}

// GuardEvent records one L1/L2/upstream safety decision for audit attribution.
type GuardEvent struct {
	RequestID    string `json:"request_id"`
	GatewayKeyID string `json:"gateway_key_id"`
	AccountID    string `json:"account_id"`
	Model        string `json:"model"`
	Layer        string `json:"layer"`
	Action       string `json:"action"`
	Shadow       bool   `json:"shadow"`
	Rule         string `json:"rule"`
	LatencyMs    int64  `json:"latency_ms"`
}

// OverviewStats aggregates node-wide metrics for the dashboard header.
type OverviewStats struct {
	HivesTotal     int `json:"hives_total"`
	HivesReady     int `json:"hives_ready"`
	GuardBlocks24h int `json:"guard_blocks_24h"`
}

// Open initializes a SQLite WAL database at dbPath and runs idempotent migrations.
func Open(ctx context.Context, dbPath string) (*Store, error) {
	if dbPath == "" {
		return nil, errors.New("dbPath must not be empty")
	}
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir db dir: %w", err)
	}

	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)", dbPath)
	writeDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open write db: %w", err)
	}
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)

	s := &Store{writeDB: writeDB}
	if err := s.migrate(ctx); err != nil {
		_ = writeDB.Close()
		return nil, err
	}

	readDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("open read db: %w", err)
	}
	readDB.SetMaxOpenConns(8)
	readDB.SetMaxIdleConns(4)
	s.readDB = readDB
	return s, nil
}

func (s *Store) Close() error {
	var err1, err2 error
	if s.readDB != nil {
		err1 = s.readDB.Close()
	}
	if s.writeDB != nil {
		err2 = s.writeDB.Close()
	}
	return errors.Join(err1, err2)
}

func (s *Store) migrate(ctx context.Context) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin migration tx: %w", err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, schemaV1); err != nil {
		return fmt.Errorf("apply schema v1: %w", err)
	}
	if _, err := tx.ExecContext(ctx, schemaQuality); err != nil {
		return fmt.Errorf("apply quality schema: %w", err)
	}
	// A NULL group marks pre-pooling checkpoints. Their writer must still be present.
	var hasGroup int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('response_checkpoints') WHERE name='group_id'`).Scan(&hasGroup); err != nil {
		return err
	}
	if hasGroup == 0 {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE response_checkpoints ADD COLUMN group_id TEXT`); err != nil {
			return err
		}
	}
	// Idempotent upgrade: add local_port column to existing egress_nodes tables and backfill stable ports.
	var hasLocalPort int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('egress_nodes') WHERE name = 'local_port'`).Scan(&hasLocalPort); err == nil && hasLocalPort == 0 {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE egress_nodes ADD COLUMN local_port INTEGER NOT NULL DEFAULT 0`); err != nil {
			return fmt.Errorf("alter egress_nodes add local_port: %w", err)
		}
	}
	if err := backfillEgressLocalPortsTx(ctx, tx); err != nil {
		return fmt.Errorf("backfill egress local_port: %w", err)
	}
	var hasAllowedModels int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('hive_accounts') WHERE name = 'allowed_models_json'`).Scan(&hasAllowedModels); err == nil && hasAllowedModels == 0 {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE hive_accounts ADD COLUMN allowed_models_json TEXT NOT NULL DEFAULT '[]'`); err != nil {
			return fmt.Errorf("alter hive_accounts add allowed_models_json: %w", err)
		}
	}
	var hasErrorOther int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('usage_rollups') WHERE name = 'error_other'`).Scan(&hasErrorOther); err == nil && hasErrorOther == 0 {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE usage_rollups ADD COLUMN error_other INTEGER NOT NULL DEFAULT 0`); err != nil {
			return fmt.Errorf("alter usage_rollups add error_other: %w", err)
		}
	}
	var hasTTFTSum int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('usage_rollups') WHERE name = 'ttft_sum_ms'`).Scan(&hasTTFTSum); err == nil && hasTTFTSum == 0 {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE usage_rollups ADD COLUMN ttft_sum_ms REAL NOT NULL DEFAULT 0`); err != nil {
			return fmt.Errorf("alter usage_rollups add ttft_sum_ms: %w", err)
		}
	}
	var hasTTFTCount int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('usage_rollups') WHERE name = 'ttft_count'`).Scan(&hasTTFTCount); err == nil && hasTTFTCount == 0 {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE usage_rollups ADD COLUMN ttft_count INTEGER NOT NULL DEFAULT 0`); err != nil {
			return fmt.Errorf("alter usage_rollups add ttft_count: %w", err)
		}
		// Backfill existing rows that only had avg_ttft_ms.
		_, _ = tx.ExecContext(ctx, `UPDATE usage_rollups SET ttft_sum_ms = avg_ttft_ms * requests, ttft_count = requests WHERE avg_ttft_ms > 0 AND requests > 0 AND ttft_count = 0`)
	}
	_, _ = tx.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_request_logs_provider_id ON request_logs(provider, id DESC)`)
	_, _ = tx.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_request_logs_account_id ON request_logs(account_id, id DESC)`)
	var hasGroupID int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('hive_accounts') WHERE name = 'group_id'`).Scan(&hasGroupID); err == nil && hasGroupID == 0 {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE hive_accounts ADD COLUMN group_id TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("alter hive_accounts add group_id: %w", err)
		}
	}
	var hasLastUsedAt int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('hive_accounts') WHERE name = 'last_used_at'`).Scan(&hasLastUsedAt); err == nil && hasLastUsedAt == 0 {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE hive_accounts ADD COLUMN last_used_at TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("alter hive_accounts add last_used_at: %w", err)
		}
		_, _ = tx.ExecContext(ctx, `UPDATE hive_accounts SET last_used_at = COALESCE((SELECT MAX(created_at) FROM request_logs WHERE request_logs.account_id = hive_accounts.id), '') WHERE last_used_at = ''`)
	}
	if _, err := tx.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_hive_accounts_group_id ON hive_accounts(group_id)`); err != nil {
		return fmt.Errorf("index hive_accounts group_id: %w", err)
	}
	var hasBoundGroupID int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('gateway_keys') WHERE name = 'bound_group_id'`).Scan(&hasBoundGroupID); err == nil && hasBoundGroupID == 0 {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE gateway_keys ADD COLUMN bound_group_id TEXT NOT NULL DEFAULT ''`); err != nil {
			return fmt.Errorf("alter gateway_keys add bound_group_id: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_gateway_keys_bound_group_id ON gateway_keys(bound_group_id)`); err != nil {
		return fmt.Errorf("index gateway_keys bound_group_id: %w", err)
	}
	now := time.Now().UTC().Format(time.RFC3339)
	if _, err := tx.ExecContext(ctx,
		`INSERT OR IGNORE INTO schema_migrations(version, applied_at) VALUES (1, ?), (2, ?), (3, ?), (4, ?), (5, ?), (6, ?)`, now, now, now, now, now, now); err != nil {
		return fmt.Errorf("record migration: %w", err)
	}
	return tx.Commit()
}

// UnlimitedConcurrencySentinel may be passed in HiveAccount.MaxActiveConcurrency to CreateHiveAccount
// to persist 0 (unlimited) while keeping zero-valued struct literals defaulting to 2.
const UnlimitedConcurrencySentinel = -1

// CreateHiveAccount persists a new HiveAccount, its initial Identity, and an audit entry atomically.
func (s *Store) CreateHiveAccount(ctx context.Context, acc HiveAccount, id *identity.Identity, actor string) error {
	if err := id.Validate(); err != nil {
		return fmt.Errorf("validate identity: %w", err)
	}
	if acc.ID == "" {
		return errors.New("account id is required")
	}
	if acc.Status == "" {
		acc.Status = hive.StatusProvisioning
	}
	if acc.MaxActiveConcurrency == UnlimitedConcurrencySentinel {
		acc.MaxActiveConcurrency = 0
	} else if acc.MaxActiveConcurrency <= 0 {
		acc.MaxActiveConcurrency = 2
	}
	if acc.MaxParkedSlots <= 0 {
		acc.MaxParkedSlots = 16
	}
	if acc.FamilyLimitsJSON == "" {
		acc.FamilyLimitsJSON = "{}"
	}
	normalizedModels, err := provider.NormalizeModelList(acc.AllowedModels)
	if err != nil {
		return err
	}
	allowedModelsBytes, _ := json.Marshal(normalizedModels)
	now := time.Now().UTC().Format(time.RFC3339)

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if acc.EgressNodeID != "" {
		var taintedRaw string
		if err := tx.QueryRowContext(ctx, `SELECT tainted_providers_json FROM egress_nodes WHERE id = ?`, acc.EgressNodeID).Scan(&taintedRaw); err != nil {
			return fmt.Errorf("出口节点 %s 不存在", acc.EgressNodeID)
		}
		if strings.Contains(taintedRaw, `"`+string(acc.Provider)+`"`) {
			return fmt.Errorf("出口节点 %s 已被标记为 %s 污染节点，禁止绑定", acc.EgressNodeID, acc.Provider)
		}
	}

	warmupInt := 0
	if acc.WarmupEnabled {
		warmupInt = 1
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO hive_accounts (
			id, provider, group_id, label, email, status, egress_node_id, runtime_version,
			max_active_concurrency, max_parked_slots, quota_5h_used_pct, quota_7d_used_pct,
			reset_5h_at, reset_7d_at, family_limits_json, allowed_models_json, cooldown_until,
			warmup_enabled, last_warmed_at, volume_path, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		acc.ID, string(acc.Provider), strings.TrimSpace(acc.GroupID), acc.Label, acc.Email, string(acc.Status),
		acc.EgressNodeID, acc.RuntimeVersion, acc.MaxActiveConcurrency, acc.MaxParkedSlots,
		acc.Quota5hUsedPct, acc.Quota7dUsedPct, acc.Reset5hAt, acc.Reset7dAt,
		acc.FamilyLimitsJSON, string(allowedModelsBytes), acc.CooldownUntil, warmupInt, acc.LastWarmedAt,
		acc.VolumePath, now, now,
	)
	if err != nil {
		return fmt.Errorf("insert hive_account: %w", err)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO hive_identities (
			account_id, generation, hostname, container_uuid, guest_mac,
			gateway_mac, linux_user, linux_uid, tz, lang, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		acc.ID, id.Generation, id.Hostname, id.ContainerUUID, id.GuestMAC,
		id.GatewayMAC, id.LinuxUser, id.LinuxUID, id.Timezone, id.Lang, now,
	)
	if err != nil {
		return fmt.Errorf("insert hive_identity: %w", err)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'hive_account', ?, 'create', '', ?, '{}', ?)`,
		actor, acc.ID, string(acc.Status), now,
	)
	if err != nil {
		return fmt.Errorf("insert audit_log: %w", err)
	}
	return tx.Commit()
}

// UpdateHiveConcurrency updates a HiveAccount's per-account active concurrency limit (0 = unlimited, 1..20)
// and records an audit entry atomically.
func (s *Store) UpdateHiveConcurrency(ctx context.Context, accountID string, maxActive int, actor string) error {
	if maxActive < 0 || maxActive > 20 {
		return errors.New("max_active_concurrency must be between 0 (unlimited) and 20")
	}
	now := time.Now().UTC().Format(time.RFC3339)

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var prev int
	if err := tx.QueryRowContext(ctx, `SELECT max_active_concurrency FROM hive_accounts WHERE id = ?`, accountID).Scan(&prev); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE hive_accounts SET max_active_concurrency = ?, updated_at = ? WHERE id = ?`, maxActive, now, accountID); err != nil {
		return fmt.Errorf("update hive concurrency: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'hive_account', ?, 'update_concurrency', ?, ?, '{}', ?)`,
		actor, accountID, strconv.Itoa(prev), strconv.Itoa(maxActive), now,
	); err != nil {
		return fmt.Errorf("insert concurrency audit: %w", err)
	}
	return tx.Commit()
}

// UpdateHiveGroup updates a HiveAccount's group_id with an audit record.
func (s *Store) UpdateHiveGroup(ctx context.Context, accountID, groupID, actor string) error {
	now := time.Now().UTC().Format(time.RFC3339)

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var prev string
	if err := tx.QueryRowContext(ctx, `SELECT group_id FROM hive_accounts WHERE id = ?`, accountID).Scan(&prev); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE hive_accounts SET group_id = ?, updated_at = ? WHERE id = ?`, groupID, now, accountID); err != nil {
		return fmt.Errorf("update hive group: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'hive_account', ?, 'update_group', ?, ?, '{}', ?)`,
		actor, accountID, prev, groupID, now,
	); err != nil {
		return fmt.Errorf("insert group audit: %w", err)
	}
	return tx.Commit()
}

// TransitionHiveStatus validates and atomically updates a HiveAccount's status with an audit record.
func (s *Store) TransitionHiveStatus(ctx context.Context, accountID string, to hive.Status, actor, detailJSON string) error {
	if detailJSON == "" {
		detailJSON = "{}"
	}
	now := time.Now().UTC().Format(time.RFC3339)

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var current string
	if err := tx.QueryRowContext(ctx, `SELECT status FROM hive_accounts WHERE id = ?`, accountID).Scan(&current); err != nil {
		return fmt.Errorf("read hive status %s: %w", accountID, err)
	}
	if err := transitionHiveTx(ctx, tx, accountID, hive.Status(current), to, actor, detailJSON, now); err != nil {
		return err
	}
	return tx.Commit()
}

// RestoreAgySignIn commits both transitions and their audit rows together.
// A cancelled poll must never leave an account stranded in PROBE_EGRESS.
func (s *Store) RestoreAgySignIn(ctx context.Context, id string) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var state hive.Status
	if err := tx.QueryRowContext(ctx, `SELECT status FROM hive_accounts WHERE id=? AND provider=? AND status=?`, id, provider.ProviderAgy, hive.StatusAuthExpired).Scan(&state); err != nil {
		return err
	}
	now := time.Now().UTC().Format(time.RFC3339)
	for _, to := range []hive.Status{hive.StatusProbeEgress, hive.StatusReady} {
		if err := transitionHiveTx(ctx, tx, id, state, to, "usage_probe", `{"reason":"agy_usage_renewed"}`, now); err != nil {
			return err
		}
		state = to
	}
	return tx.Commit()
}

func transitionHiveTx(ctx context.Context, tx *sql.Tx, accountID string, from, to hive.Status, actor, detailJSON, now string) error {
	if err := hive.ValidateTransition(from, to); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE hive_accounts SET status = ?, updated_at = ? WHERE id = ?`, string(to), now, accountID); err != nil {
		return fmt.Errorf("update hive status: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'hive_account', ?, 'transition', ?, ?, ?, ?)`,
		actor, accountID, string(from), string(to), detailJSON, now,
	); err != nil {
		return fmt.Errorf("insert transition audit: %w", err)
	}
	return nil
}

func decodeAllowedModelsJSON(raw string) []string {
	if raw == "" || raw == "[]" {
		return []string{}
	}
	var out []string
	if err := json.Unmarshal([]byte(raw), &out); err != nil || out == nil {
		return []string{}
	}
	return out
}

func formatAllowedModelsAudit(models []string) string {
	if len(models) == 0 {
		return "ALL"
	}
	return strings.Join(models, ",")
}

// UpdateHiveAllowedModels updates the per-account allowed model scope ([] = all entitled models)
// and appends an audit log atomically.
func (s *Store) UpdateHiveAllowedModels(ctx context.Context, accountID string, allowedModels []string, actor string) ([]string, error) {
	normalized, err := provider.NormalizeModelList(allowedModels)
	if err != nil {
		return nil, err
	}
	encodedBytes, _ := json.Marshal(normalized)
	now := time.Now().UTC().Format(time.RFC3339)

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var prevRaw string
	if err := tx.QueryRowContext(ctx, `SELECT allowed_models_json FROM hive_accounts WHERE id = ?`, accountID).Scan(&prevRaw); err != nil {
		return nil, err
	}
	prev := decodeAllowedModelsJSON(prevRaw)

	if _, err := tx.ExecContext(ctx,
		`UPDATE hive_accounts SET allowed_models_json = ?, updated_at = ? WHERE id = ?`,
		string(encodedBytes), now, accountID,
	); err != nil {
		return nil, fmt.Errorf("update hive allowed_models: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'hive_account', ?, 'update_models', ?, ?, '{}', ?)`,
		actor, accountID, formatAllowedModelsAudit(prev), formatAllowedModelsAudit(normalized), now,
	); err != nil {
		return nil, fmt.Errorf("insert update_models audit: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return normalized, nil
}

// UpdateHiveEmailIfEmpty populates an account's email when discovered from OAuth state if currently blank.
func (s *Store) UpdateHiveEmailIfEmpty(ctx context.Context, accountID, email string) error {
	email = strings.TrimSpace(email)
	if accountID == "" || email == "" {
		return nil
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, err := s.writeDB.ExecContext(ctx,
		`UPDATE hive_accounts SET email = ?, updated_at = ? WHERE id = ? AND email = ''`,
		email, now, accountID,
	)
	return err
}

// SetHiveEmail replaces the account label and accepts an empty email after credential import.
func (s *Store) SetHiveEmail(ctx context.Context, accountID, email string) error {
	email = strings.TrimSpace(email)
	if accountID == "" {
		return nil
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, err := s.writeDB.ExecContext(ctx,
		`UPDATE hive_accounts SET email = ?, updated_at = ? WHERE id = ?`,
		email, now, accountID,
	)
	return err
}

// FindDuplicateHiveByEmail returns another HiveAccount under the same provider that already owns email
// (case-insensitive, excluding excludeID). Mirrors Magpie's single-holder invariant so two hives never
// compete on the same OAuth refresh token and sign each other out.
func (s *Store) FindDuplicateHiveByEmail(ctx context.Context, prov provider.ProviderName, email, excludeID string) (*HiveAccount, error) {
	clean := strings.ToLower(strings.TrimSpace(email))
	if clean == "" || !strings.Contains(clean, "@") || prov == "" {
		return nil, nil
	}
	var a HiveAccount
	var provStr, statusStr string
	err := s.readDB.QueryRowContext(ctx, `
		SELECT id, provider, group_id, label, email, status
		FROM hive_accounts
		WHERE provider = ? AND LOWER(TRIM(email)) = ? AND id <> ?
		ORDER BY created_at ASC
		LIMIT 1`,
		string(prov), clean, strings.TrimSpace(excludeID),
	).Scan(&a.ID, &provStr, &a.GroupID, &a.Label, &a.Email, &statusStr)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	a.Provider = provider.ProviderName(provStr)
	a.Status = hive.Status(statusStr)
	return &a, nil
}

// DeleteHiveAccount atomically removes a HiveAccount, its identities, and its auth_sessions
// (while preserving historical usage_rollups, guard_events, and audit_logs) and records a delete audit entry.
func (s *Store) DeleteHiveAccount(ctx context.Context, accountID, actor string) (*HiveAccount, error) {
	if accountID == "" {
		return nil, errors.New("account id is required")
	}
	now := time.Now().UTC().Format(time.RFC3339)

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var a HiveAccount
	var provStr, statusStr, allowedRaw string
	var warmupInt int
	if err := tx.QueryRowContext(ctx, `
		SELECT id, provider, group_id, label, email, status, egress_node_id, runtime_version,
		       max_active_concurrency, max_parked_slots, quota_5h_used_pct, quota_7d_used_pct,
		       reset_5h_at, reset_7d_at, family_limits_json, allowed_models_json, cooldown_until,
		       warmup_enabled, last_warmed_at, volume_path, created_at, updated_at
		FROM hive_accounts WHERE id = ?`, accountID).Scan(
		&a.ID, &provStr, &a.GroupID, &a.Label, &a.Email, &statusStr, &a.EgressNodeID, &a.RuntimeVersion,
		&a.MaxActiveConcurrency, &a.MaxParkedSlots, &a.Quota5hUsedPct, &a.Quota7dUsedPct,
		&a.Reset5hAt, &a.Reset7dAt, &a.FamilyLimitsJSON, &allowedRaw, &a.CooldownUntil,
		&warmupInt, &a.LastWarmedAt, &a.VolumePath, &a.CreatedAt, &a.UpdatedAt,
	); err != nil {
		return nil, err
	}
	a.Provider = provider.ProviderName(provStr)
	a.Status = hive.Status(statusStr)
	a.AllowedModels = decodeAllowedModelsJSON(allowedRaw)
	a.WarmupEnabled = warmupInt != 0

	if _, err := tx.ExecContext(ctx, `DELETE FROM auth_sessions WHERE account_id = ?`, accountID); err != nil {
		return nil, fmt.Errorf("delete auth_sessions: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM hive_identities WHERE account_id = ?`, accountID); err != nil {
		return nil, fmt.Errorf("delete hive_identities: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM hive_accounts WHERE id = ?`, accountID); err != nil {
		return nil, fmt.Errorf("delete hive_account: %w", err)
	}
	detailBytes, _ := json.Marshal(map[string]any{
		"provider":       provStr,
		"email":          a.Email,
		"egress_node_id": a.EgressNodeID,
	})
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'hive_account', ?, 'delete', ?, 'DELETED', ?, ?)`,
		actor, accountID, statusStr, string(detailBytes), now,
	); err != nil {
		return nil, fmt.Errorf("insert delete audit: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &a, nil
}

// GetHiveAccount fetches one persisted HiveAccount by ID.
func (s *Store) GetHiveAccount(ctx context.Context, accountID string) (*HiveAccount, error) {
	return getHiveAccount(ctx, s.readDB, accountID)
}

func getHiveAccount(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, accountID string) (*HiveAccount, error) {
	var a HiveAccount
	var provStr, statusStr, allowedRaw string
	var warmupInt int
	err := db.QueryRowContext(ctx, `
		SELECT id, provider, group_id, label, email, status, egress_node_id, runtime_version,
		       max_active_concurrency, max_parked_slots, quota_5h_used_pct, quota_7d_used_pct,
		       reset_5h_at, reset_7d_at, family_limits_json, allowed_models_json, cooldown_until,
		       warmup_enabled, last_warmed_at, last_used_at, volume_path, created_at, updated_at
		FROM hive_accounts WHERE id = ?`, accountID).Scan(
		&a.ID, &provStr, &a.GroupID, &a.Label, &a.Email, &statusStr, &a.EgressNodeID, &a.RuntimeVersion,
		&a.MaxActiveConcurrency, &a.MaxParkedSlots, &a.Quota5hUsedPct, &a.Quota7dUsedPct,
		&a.Reset5hAt, &a.Reset7dAt, &a.FamilyLimitsJSON, &allowedRaw, &a.CooldownUntil,
		&warmupInt, &a.LastWarmedAt, &a.LastUsedAt, &a.VolumePath, &a.CreatedAt, &a.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	a.Provider = provider.ProviderName(provStr)
	a.Status = hive.Status(statusStr)
	a.AllowedModels = decodeAllowedModelsJSON(allowedRaw)
	a.WarmupEnabled = warmupInt != 0
	return &a, nil
}

// UpdateHiveQuotaSnapshot persists fresh 5-hour and 7-day quota utilization percentages and reset RFC3339 timestamps.
func (s *Store) UpdateHiveQuotaSnapshot(ctx context.Context, accountID string, q5h, q7d float64, reset5h, reset7d string) error {
	if accountID == "" {
		return errors.New("account id is required")
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, err := s.writeDB.ExecContext(ctx, `
		UPDATE hive_accounts
		SET quota_5h_used_pct = ?, quota_7d_used_pct = ?, reset_5h_at = ?, reset_7d_at = ?, updated_at = ?
		WHERE id = ?`,
		q5h, q7d, strings.TrimSpace(reset5h), strings.TrimSpace(reset7d), now, accountID,
	)
	return err
}

// MergeHiveQuotaReport merges a partial or multi-pool UsageReport into hive_accounts without
// clobbering unreported windows (e.g. Codex 5h-only headers never zero out 7d) and records
// per-pool exhaustion for multi-pool providers (e.g. Agy) into family_limits_json so one full
// pool never blocks healthy sibling pools on the same account.
func (s *Store) MergeHiveQuotaReport(ctx context.Context, accountID string, prov provider.ProviderName, rep *provider.UsageReport) error {
	if accountID == "" || rep == nil {
		return nil
	}
	now := time.Now().UTC()
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var cur5h, cur7d float64
	var curReset5h, curReset7d, rawFam string
	if err := tx.QueryRowContext(ctx,
		`SELECT quota_5h_used_pct, quota_7d_used_pct, reset_5h_at, reset_7d_at, family_limits_json FROM hive_accounts WHERE id = ?`,
		accountID,
	).Scan(&cur5h, &cur7d, &curReset5h, &curReset7d, &rawFam); err != nil {
		return err
	}

	limits := make(map[string]string)
	_ = json.Unmarshal([]byte(rawFam), &limits)

	if prov == provider.ProviderAgy && len(rep.Windows) > 0 {
		summary := mergeAgyWindows(limits, rep, now)
		if rep.UsageScope != "partial" {
			cur5h, cur7d = summary.Used5h, summary.Used7d
			curReset5h, curReset7d = "", ""
			if !summary.Reset5h.IsZero() {
				curReset5h = summary.Reset5h.Format(time.RFC3339)
			}
			if !summary.Reset7d.IsZero() {
				curReset7d = summary.Reset7d.Format(time.RFC3339)
			}
		}
		if pt := strings.TrimSpace(rep.PlanType); pt != "" {
			limits["meta:plan_type"] = pt
		}
	} else {
		has5h := rep.Quota5hUsedPct > 0 || strings.TrimSpace(rep.Reset5hAt) != ""
		has7d := rep.Quota7dUsedPct > 0 || strings.TrimSpace(rep.Reset7dAt) != ""
		for _, w := range rep.Windows {
			id := strings.ToLower(strings.TrimSpace(w.Key))
			switch id {
			case "5h", "five_hour", "primary", "session":
				has5h = true
			case "7d", "seven_day", "secondary", "weekly":
				has7d = true
			}
		}
		isFull := strings.EqualFold(strings.TrimSpace(rep.UsageScope), "full")
		mergeWindow := func(used float64, reset string, next float64, reported string) (float64, string) {
			reported = strings.TrimSpace(reported)
			if !isFull && reported == "" {
				if next <= 0 && used > 0 && isFutureRFC3339(reset, now) {
					return used, reset
				}
				return next, reset
			}
			// Codex also reports relative resets. The scheduler uses this
			// timestamp as the hold: prefer the later deadline for small
			// shifts while both readings are still full and in the future.
			if prov == provider.ProviderCodex && used >= 100 && next >= 100 {
				const resetDrift = 10 * time.Minute
				old, _ := time.Parse(time.RFC3339, reset)
				at, err := time.Parse(time.RFC3339, reported)
				if err == nil && at.After(now) && at.Before(old) && old.Sub(at) <= resetDrift {
					return next, reset
				}
			}
			return next, reported
		}
		if has5h {
			cur5h, curReset5h = mergeWindow(cur5h, curReset5h, rep.Quota5hUsedPct, rep.Reset5hAt)
		}
		if has7d {
			cur7d, curReset7d = mergeWindow(cur7d, curReset7d, rep.Quota7dUsedPct, rep.Reset7dAt)
		}
		if prov == provider.ProviderCodex || prov == provider.ProviderClaudeCode {
			hasPositiveCredits := rep.Unlimited || (rep.HasCredits && (prov == provider.ProviderClaudeCode || hasPositiveCreditsBalance(rep.CreditsBalance)))
			if hasPositiveCredits {
				limits["meta:extra_usage"] = "1"
			} else if isFull || (rep.CreditsBalance != "" && !hasPositiveCreditsBalance(rep.CreditsBalance)) {
				delete(limits, "meta:extra_usage")
			}
			if prov == provider.ProviderCodex {
				if pt := strings.TrimSpace(rep.PlanType); pt != "" {
					limits["meta:plan_type"] = pt
				}
			}
		}
	}

	encodedFam, _ := json.Marshal(limits)
	if _, err := tx.ExecContext(ctx, `
		UPDATE hive_accounts
		SET quota_5h_used_pct = ?, quota_7d_used_pct = ?, reset_5h_at = ?, reset_7d_at = ?, family_limits_json = ?, updated_at = ?
		WHERE id = ?`,
		cur5h, cur7d, curReset5h, curReset7d, string(encodedFam), now.Format(time.RFC3339), accountID,
	); err != nil {
		return err
	}
	return tx.Commit()
}

// GetLatestHiveIdentity returns the highest-generation identity for accountID.
func (s *Store) GetLatestHiveIdentity(ctx context.Context, accountID string) (*identity.Identity, error) {
	var id identity.Identity
	err := s.readDB.QueryRowContext(ctx, `
		SELECT generation, hostname, container_uuid, guest_mac, gateway_mac,
		       linux_user, linux_uid, tz, lang
		FROM hive_identities
		WHERE account_id = ?
		ORDER BY generation DESC
		LIMIT 1`, accountID).Scan(
		&id.Generation, &id.Hostname, &id.ContainerUUID, &id.GuestMAC, &id.GatewayMAC,
		&id.LinuxUser, &id.LinuxUID, &id.Timezone, &id.Lang,
	)
	if err != nil {
		return nil, err
	}
	return &id, nil
}

// ListHiveAccounts returns persisted HiveAccounts, optionally filtered by provider.
func (s *Store) ListHiveAccounts(ctx context.Context, prov provider.ProviderName) ([]HiveAccount, error) {
	return s.ListHiveAccountsByGroup(ctx, prov, "")
}

// ListHiveAccountsByGroup returns persisted HiveAccounts, optionally filtered by provider and/or groupID.
func (s *Store) ListHiveAccountsByGroup(ctx context.Context, prov provider.ProviderName, groupID string) ([]HiveAccount, error) {
	query := `
		SELECT id, provider, group_id, label, email, status, egress_node_id, runtime_version,
		       max_active_concurrency, max_parked_slots, quota_5h_used_pct, quota_7d_used_pct,
		       reset_5h_at, reset_7d_at, family_limits_json, allowed_models_json, cooldown_until,
		       warmup_enabled, last_warmed_at, last_used_at, volume_path, created_at, updated_at
		FROM hive_accounts`
	var clauses []string
	var args []any
	if prov != "" {
		clauses = append(clauses, `provider = ?`)
		args = append(args, string(prov))
	}
	if strings.TrimSpace(groupID) != "" {
		clauses = append(clauses, `group_id = ?`)
		args = append(args, strings.TrimSpace(groupID))
	}
	if len(clauses) > 0 {
		query += ` WHERE ` + strings.Join(clauses, ` AND `)
	}
	query += ` ORDER BY created_at ASC`

	rows, err := s.readDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []HiveAccount
	for rows.Next() {
		var a HiveAccount
		var provStr, statusStr, allowedRaw string
		var warmupInt int
		if err := rows.Scan(
			&a.ID, &provStr, &a.GroupID, &a.Label, &a.Email, &statusStr, &a.EgressNodeID, &a.RuntimeVersion,
			&a.MaxActiveConcurrency, &a.MaxParkedSlots, &a.Quota5hUsedPct, &a.Quota7dUsedPct,
			&a.Reset5hAt, &a.Reset7dAt, &a.FamilyLimitsJSON, &allowedRaw, &a.CooldownUntil,
			&warmupInt, &a.LastWarmedAt, &a.LastUsedAt, &a.VolumePath, &a.CreatedAt, &a.UpdatedAt,
		); err != nil {
			return nil, err
		}
		a.Provider = provider.ProviderName(provStr)
		a.Status = hive.Status(statusStr)
		a.AllowedModels = decodeAllowedModelsJSON(allowedRaw)
		a.WarmupEnabled = warmupInt != 0
		out = append(out, a)
	}
	return out, rows.Err()
}

// RecordGuardEvent appends one safety/audit event.
func (s *Store) RecordGuardEvent(ctx context.Context, ev GuardEvent) error {
	shadowInt := 0
	if ev.Shadow {
		shadowInt = 1
	}
	now := time.Now().UTC().Format(time.RFC3339)
	_, err := s.writeDB.ExecContext(ctx, `
		INSERT INTO guard_events (request_id, gateway_key_id, account_id, model, layer, action, shadow, rule, latency_ms, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		ev.RequestID, ev.GatewayKeyID, ev.AccountID, ev.Model, ev.Layer, ev.Action, shadowInt, ev.Rule, ev.LatencyMs, now,
	)
	return err
}

// Overview computes summary counts for /api/v1/overview.
func (s *Store) Overview(ctx context.Context) (OverviewStats, error) {
	var stats OverviewStats
	if err := s.readDB.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(CASE WHEN status = 'READY' THEN 1 ELSE 0 END), 0) FROM hive_accounts`).
		Scan(&stats.HivesTotal, &stats.HivesReady); err != nil {
		return stats, err
	}
	since := time.Now().UTC().Add(-24 * time.Hour).Format(time.RFC3339)
	if err := s.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM guard_events WHERE action = 'BLOCK' AND shadow = 0 AND created_at >= ?`, since).
		Scan(&stats.GuardBlocks24h); err != nil {
		return stats, err
	}
	return stats, nil
}

// PruneOldLogs deletes old guard_events, audit_logs, and expired auth_sessions atomically, then runs PRAGMA optimize.
func (s *Store) PruneOldLogs(ctx context.Context, retention time.Duration) (int64, error) {
	if retention <= 0 {
		retention = 30 * 24 * time.Hour
	}
	now := time.Now().UTC().Format(time.RFC3339)
	cutoff := time.Now().UTC().Add(-retention).Format(time.RFC3339)

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	res1, err := tx.ExecContext(ctx, `DELETE FROM guard_events WHERE created_at < ?`, cutoff)
	if err != nil {
		return 0, err
	}
	res2, err := tx.ExecContext(ctx, `DELETE FROM audit_logs WHERE created_at < ?`, cutoff)
	if err != nil {
		return 0, err
	}
	res3, err := tx.ExecContext(ctx, `DELETE FROM auth_sessions WHERE expires_at != '' AND expires_at < ?`, now)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	_, _ = s.writeDB.ExecContext(ctx, `PRAGMA optimize`)
	n1, _ := res1.RowsAffected()
	n2, _ := res2.RowsAffected()
	n3, _ := res3.RowsAffected()
	return n1 + n2 + n3, nil
}

// RecordFamilyCooldown marks a single model family on accountID as rate-limited until now+dur
// without blocking other unaffected model families on the same subscription.
func (s *Store) RecordFamilyCooldown(ctx context.Context, accountID, family string, dur time.Duration) error {
	if family == "" {
		family = "default"
	}
	if dur <= 0 {
		dur = 5 * time.Minute
	}
	now := time.Now().UTC()
	until := now.Add(dur).Format(time.RFC3339)

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var raw string
	if err := tx.QueryRowContext(ctx, `SELECT family_limits_json FROM hive_accounts WHERE id = ?`, accountID).Scan(&raw); err != nil {
		return err
	}
	limits := make(map[string]string)
	_ = json.Unmarshal([]byte(raw), &limits)
	limits[family] = until
	encoded, _ := json.Marshal(limits)

	if _, err := tx.ExecContext(ctx,
		`UPDATE hive_accounts SET family_limits_json = ?, updated_at = ? WHERE id = ?`,
		string(encoded), now.Format(time.RFC3339), accountID,
	); err != nil {
		return err
	}
	return tx.Commit()
}

// RecordAccountCooldown sets an account-wide cooldown_until across all model pools on accountID
// (used e.g. for agy_credits_low where AI credits exhaustion affects every model on the account).
func (s *Store) RecordAccountCooldown(ctx context.Context, accountID string, dur time.Duration) error {
	if dur <= 0 {
		dur = 5 * time.Minute
	}
	now := time.Now().UTC()
	until := now.Add(dur).Format(time.RFC3339)
	_, err := s.writeDB.ExecContext(ctx,
		`UPDATE hive_accounts SET cooldown_until = ?, updated_at = ? WHERE id = ?`,
		until, now.Format(time.RFC3339), accountID,
	)
	return err
}

// SetAccountAlert persists or clears an actionable upstream account alert (such as
// agy_verification_required or agy_license_invalid) in family_limits_json so admin UIs
// and downstream platforms (e.g. SubRouter) can surface it to the account owner.
func (s *Store) SetAccountAlert(ctx context.Context, accountID, alertCode, alertMessage string) error {
	_, err := s.SetAccountAlertChanged(ctx, accountID, alertCode, alertMessage)
	return err
}

// SetAccountAlertChanged updates meta:alert_code/meta:alert_message and reports whether the
// stored value actually changed. A fast readDB check avoids acquiring a write transaction on
// every healthy 2xx turn when no alert is present.
func (s *Store) SetAccountAlertChanged(ctx context.Context, accountID, alertCode, alertMessage string) (bool, error) {
	code := strings.TrimSpace(alertCode)
	msg := strings.TrimSpace(alertMessage)
	if len(msg) > 600 {
		msg = msg[:600]
	}

	var cachedRaw string
	if err := s.readDB.QueryRowContext(ctx, `SELECT family_limits_json FROM hive_accounts WHERE id = ?`, accountID).Scan(&cachedRaw); err == nil {
		if !accountAlertNeedsWrite(cachedRaw, code, msg) {
			return false, nil
		}
	}

	now := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var raw string
	if err := tx.QueryRowContext(ctx, `SELECT family_limits_json FROM hive_accounts WHERE id = ?`, accountID).Scan(&raw); err != nil {
		return false, err
	}
	limits := make(map[string]string)
	_ = json.Unmarshal([]byte(raw), &limits)

	if code == "" {
		if limits["meta:alert_code"] == "" && limits["meta:alert_message"] == "" {
			return false, nil
		}
		delete(limits, "meta:alert_code")
		delete(limits, "meta:alert_message")
	} else {
		if limits["meta:alert_code"] == code && limits["meta:alert_message"] == msg {
			return false, nil
		}
		limits["meta:alert_code"] = code
		limits["meta:alert_message"] = msg
	}

	encoded, _ := json.Marshal(limits)
	if _, err := tx.ExecContext(ctx,
		`UPDATE hive_accounts SET family_limits_json = ?, updated_at = ? WHERE id = ?`,
		string(encoded), now, accountID,
	); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func accountAlertNeedsWrite(raw, code, msg string) bool {
	if raw == "" || raw == "{}" {
		return code != ""
	}
	limits := make(map[string]string)
	if json.Unmarshal([]byte(raw), &limits) != nil {
		return true
	}
	if code == "" {
		return limits["meta:alert_code"] != "" || limits["meta:alert_message"] != ""
	}
	return limits["meta:alert_code"] != code || limits["meta:alert_message"] != msg
}

// ClearFamilyCooldown removes the cooldown entry for a single model family (and clears any
// account-level COOLDOWN/RESTING state) after a successful response or probe.
// Returns true if any persisted cooldown state was actually cleared.
func (s *Store) ClearFamilyCooldown(ctx context.Context, accountID, family string) (bool, error) {
	if family == "" {
		family = "default"
	}
	now := time.Now().UTC().Format(time.RFC3339)

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var status, cooldownUntil, raw string
	if err := tx.QueryRowContext(ctx,
		`SELECT status, cooldown_until, family_limits_json FROM hive_accounts WHERE id = ?`, accountID,
	).Scan(&status, &cooldownUntil, &raw); err != nil {
		return false, err
	}
	limits := make(map[string]string)
	_ = json.Unmarshal([]byte(raw), &limits)
	quotaKey := "quota:" + family
	_, hadFamily := limits[family]
	_, hadQuota := limits[quotaKey]
	hadHold := false
	for k := range limits {
		if strings.HasPrefix(k, "hold:") {
			hadHold = true
			break
		}
	}
	hadGlobal := cooldownUntil != "" || status == string(hive.StatusCooldown) || status == string(hive.StatusResting)
	hadAlert := limits["meta:alert_code"] != "" || limits["meta:alert_message"] != ""
	if !hadFamily && !hadQuota && !hadHold && !hadGlobal && !hadAlert {
		return false, nil
	}
	delete(limits, family)
	delete(limits, quotaKey)
	for k := range limits {
		if strings.HasPrefix(k, "hold:") {
			delete(limits, k)
		}
	}
	delete(limits, "meta:alert_code")
	delete(limits, "meta:alert_message")
	encoded, _ := json.Marshal(limits)
	nextStatus := status
	if status == string(hive.StatusCooldown) || status == string(hive.StatusResting) {
		nextStatus = string(hive.StatusReady)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE hive_accounts SET status = ?, cooldown_until = '', family_limits_json = ?, updated_at = ? WHERE id = ?`,
		nextStatus, string(encoded), now, accountID,
	); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// ClearAccountCooldown clears all account-level and model-family cooldowns (plus stale alerts)
// for accountID while preserving non-alert meta:* metadata (e.g. meta:plan_type, meta:extra_usage),
// and restores COOLDOWN/RESTING accounts back to READY (Magpie-style "Try now" / Unrest).
func (s *Store) ClearAccountCooldown(ctx context.Context, accountID string) error {
	now := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var raw string
	if err := tx.QueryRowContext(ctx,
		`SELECT family_limits_json FROM hive_accounts WHERE id = ?`, accountID,
	).Scan(&raw); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}
	limits := make(map[string]string)
	_ = json.Unmarshal([]byte(raw), &limits)
	kept := make(map[string]string)
	for k, v := range limits {
		if strings.HasPrefix(k, "meta:") && k != "meta:alert_code" && k != "meta:alert_message" {
			kept[k] = v
		}
	}
	encoded := "{}"
	if len(kept) > 0 {
		if b, merr := json.Marshal(kept); merr == nil {
			encoded = string(b)
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE hive_accounts
		SET status = CASE WHEN status IN ('COOLDOWN', 'RESTING') THEN 'READY' ELSE status END,
		    cooldown_until = '',
		    family_limits_json = ?,
		    updated_at = ?
		WHERE id = ?`,
		encoded, now, accountID,
	); err != nil {
		return err
	}
	return tx.Commit()
}

// RecoverExpiredCooldowns transitions COOLDOWN / RESTING accounts whose cooldown_until has passed back to READY
// and prunes expired model-family 429 entries from family_limits_json.
func (s *Store) RecoverExpiredCooldowns(ctx context.Context) (int64, error) {
	nowTime := time.Now().UTC()
	now := nowTime.Format(time.RFC3339)
	res, err := s.writeDB.ExecContext(ctx, `
		UPDATE hive_accounts
		SET status = 'READY', cooldown_until = '', updated_at = ?
		WHERE status IN ('COOLDOWN', 'RESTING') AND cooldown_until != '' AND cooldown_until <= ?`,
		now, now,
	)
	if err != nil {
		return 0, err
	}
	totalRecovered, _ := res.RowsAffected()

	rows, qerr := s.readDB.QueryContext(ctx, `SELECT id, status, family_limits_json FROM hive_accounts WHERE family_limits_json != '' AND family_limits_json != '{}'`)
	if qerr != nil {
		return totalRecovered, nil
	}
	type famUpdate struct {
		id      string
		encoded string
	}
	var updates []famUpdate
	for rows.Next() {
		var id, status, raw string
		if rows.Scan(&id, &status, &raw) != nil {
			continue
		}
		var m map[string]string
		if json.Unmarshal([]byte(raw), &m) != nil || len(m) == 0 {
			continue
		}
		changed := false
		remainingCooldowns := 0
		for fam, ts := range m {
			if strings.HasPrefix(fam, "meta:") {
				continue
			}
			if t, perr := time.Parse(time.RFC3339, ts); perr != nil || !t.After(nowTime) {
				delete(m, fam)
				changed = true
			} else {
				remainingCooldowns++
			}
		}
		if changed && remainingCooldowns == 0 && status != string(hive.StatusPaused) {
			delete(m, "meta:alert_code")
			delete(m, "meta:alert_message")
		}
		if changed {
			enc := "{}"
			if len(m) > 0 {
				if b, merr := json.Marshal(m); merr == nil {
					enc = string(b)
				}
			}
			updates = append(updates, famUpdate{id: id, encoded: enc})
		}
	}
	_ = rows.Close()

	for _, u := range updates {
		if _, uerr := s.writeDB.ExecContext(ctx, `UPDATE hive_accounts SET family_limits_json = ?, updated_at = ? WHERE id = ?`, u.encoded, now, u.id); uerr == nil {
			totalRecovered++
		}
	}
	return totalRecovered, nil
}

// UpdateHiveEgress updates a HiveAccount's bound egress_node_id (empty string unbinds)
// after checking that any non-empty target node exists and is not tainted for the account's provider.
func (s *Store) UpdateHiveEgress(ctx context.Context, accountID, egressNodeID, actor string) error {
	now := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var provStr, oldEgress string
	if err := tx.QueryRowContext(ctx, `SELECT provider, egress_node_id FROM hive_accounts WHERE id = ?`, accountID).
		Scan(&provStr, &oldEgress); err != nil {
		return fmt.Errorf("read hive %s: %w", accountID, err)
	}
	var nodeTZ, nodeLang string
	if egressNodeID != "" {
		var taintedRaw string
		if err := tx.QueryRowContext(ctx, `SELECT tainted_providers_json, timezone, lang FROM egress_nodes WHERE id = ?`, egressNodeID).
			Scan(&taintedRaw, &nodeTZ, &nodeLang); err != nil {
			return fmt.Errorf("出口节点 %s 不存在", egressNodeID)
		}
		if strings.Contains(taintedRaw, `"`+provStr+`"`) {
			return fmt.Errorf("出口节点 %s 已被标记为 %s 污染节点，禁止绑定", egressNodeID, provStr)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE hive_accounts SET egress_node_id = ?, updated_at = ? WHERE id = ?`, egressNodeID, now, accountID); err != nil {
		return err
	}
	if nodeTZ != "" {
		if nodeLang == "" {
			nodeLang = "en_US.UTF-8"
		}
		_, _ = tx.ExecContext(ctx, `
			UPDATE hive_identities
			SET tz = ?, lang = ?
			WHERE account_id = ? AND generation = (
				SELECT MAX(generation) FROM hive_identities WHERE account_id = ?
			)`,
			nodeTZ, nodeLang, accountID, accountID,
		)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'hive_account', ?, 'update_egress', ?, ?, '{}', ?)`,
		actor, accountID, oldEgress, egressNodeID, now,
	); err != nil {
		return err
	}
	return tx.Commit()
}

// ResetHiveIdentity atomically rotates a HiveAccount's machine identity (incrementing generation),
// marks its previous egress node tainted for that provider, optionally assigns newEgressNodeID,
// and resets status to NEED_AUTH.
func (s *Store) ResetHiveIdentity(ctx context.Context, accountID, newEgressNodeID, tz, lang, actor string) (*identity.Identity, error) {
	now := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var provStr, oldStatus, oldEgress string
	if err := tx.QueryRowContext(ctx, `SELECT provider, status, egress_node_id FROM hive_accounts WHERE id = ?`, accountID).
		Scan(&provStr, &oldStatus, &oldEgress); err != nil {
		return nil, fmt.Errorf("read hive %s: %w", accountID, err)
	}
	if hive.Status(oldStatus) == hive.StatusReady {
		return nil, fmt.Errorf("cannot reset identity while hive %s is READY; drain or stop it first", accountID)
	}
	if newEgressNodeID != "" {
		var taintedRaw string
		if err := tx.QueryRowContext(ctx, `SELECT tainted_providers_json FROM egress_nodes WHERE id = ?`, newEgressNodeID).Scan(&taintedRaw); err != nil {
			return nil, fmt.Errorf("目标出口节点 %s 不存在", newEgressNodeID)
		}
		if strings.Contains(taintedRaw, `"`+provStr+`"`) {
			return nil, fmt.Errorf("目标出口节点 %s 已被标记为 %s 污染节点，禁止绑定", newEgressNodeID, provStr)
		}
	}

	var maxGen int
	_ = tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(generation), 0) FROM hive_identities WHERE account_id = ?`, accountID).Scan(&maxGen)

	newID, err := identity.Generate(maxGen+1, tz, lang)
	if err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO hive_identities (
			account_id, generation, hostname, container_uuid, guest_mac,
			gateway_mac, linux_user, linux_uid, tz, lang, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		accountID, newID.Generation, newID.Hostname, newID.ContainerUUID, newID.GuestMAC,
		newID.GatewayMAC, newID.LinuxUser, newID.LinuxUID, newID.Timezone, newID.Lang, now,
	); err != nil {
		return nil, fmt.Errorf("insert rotated identity: %w", err)
	}

	nextEgress := newEgressNodeID
	if nextEgress == "" {
		if hive.Status(oldStatus) == hive.StatusBanned {
			// Never keep a banned dirty IP bound when resetting identity without selecting a clean node.
			nextEgress = ""
		} else {
			nextEgress = oldEgress
		}
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE hive_accounts
		SET status = 'NEED_AUTH', email = '', egress_node_id = ?, quota_5h_used_pct = 0, quota_7d_used_pct = 0,
		    family_limits_json = '{}', cooldown_until = '', updated_at = ?
		WHERE id = ?`,
		nextEgress, now, accountID,
	); err != nil {
		return nil, fmt.Errorf("update hive for reset: %w", err)
	}

	shouldTaintOld := oldEgress != "" && (hive.Status(oldStatus) == hive.StatusBanned || oldEgress != nextEgress)
	if shouldTaintOld {
		if err := markEgressTaintedTx(ctx, tx, oldEgress, provider.ProviderName(provStr), actor, now); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("mark old egress tainted: %w", err)
		}
	}

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'hive_account', ?, 'reset_identity', ?, 'NEED_AUTH', ?, ?)`,
		actor, accountID, oldStatus, fmt.Sprintf(`{"generation":%d,"old_egress":%q,"new_egress":%q}`, newID.Generation, oldEgress, nextEgress), now,
	); err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return newID, nil
}

func isFutureRFC3339(raw string, now time.Time) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	t, err := time.Parse(time.RFC3339, s)
	return err == nil && t.After(now)
}

func hasPositiveCreditsBalance(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "<nil>") {
		return true
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return true
	}
	return v > 0
}
