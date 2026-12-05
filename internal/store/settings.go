package store

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// GetSetting retrieves a persisted system setting by key, returning ("", false, nil) if unset.
func (s *Store) GetSetting(ctx context.Context, key string) (string, bool, error) {
	var val string
	err := s.readDB.QueryRowContext(ctx, `SELECT value FROM system_settings WHERE key = ?`, key).Scan(&val)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return val, true, nil
}

// UpsertSetting atomically persists a system setting and records an audit trail entry.
func (s *Store) UpsertSetting(ctx context.Context, key, value, actor string) error {
	now := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO system_settings (key, value, updated_at)
		VALUES (?, ?, ?)
		ON CONFLICT(key) DO UPDATE SET
			value = excluded.value,
			updated_at = excluded.updated_at`,
		key, value, now,
	); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'system_setting', ?, 'UPSERT', '', 'UPDATED', '{}', ?)`,
		actor, key, now,
	); err != nil {
		return err
	}
	return tx.Commit()
}

// AuditEntry represents a recent administrative action recorded in audit_logs.
type AuditEntry struct {
	ID          int64  `json:"id"`
	Actor       string `json:"actor"`
	TargetType  string `json:"target_type"`
	TargetID    string `json:"target_id"`
	Action      string `json:"action"`
	BeforeState string `json:"before_state"`
	AfterState  string `json:"after_state"`
	CreatedAt   string `json:"created_at"`
}

// ListAuditLogs returns the most recent administrative audit log entries.
func (s *Store) ListAuditLogs(ctx context.Context, limit int) ([]AuditEntry, error) {
	if limit <= 0 || limit > 200 {
		limit = 20
	}
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT id, actor, target_type, target_id, action, before_state, after_state, created_at
		FROM audit_logs
		ORDER BY id DESC
		LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []AuditEntry
	for rows.Next() {
		var e AuditEntry
		if err := rows.Scan(&e.ID, &e.Actor, &e.TargetType, &e.TargetID, &e.Action, &e.BeforeState, &e.AfterState, &e.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// RecordUsageRollup atomically increments the hourly usage_rollups counter for platform analytics.
func (s *Store) RecordUsageRollup(ctx context.Context, accountID, gatewayKeyID, prov, model string, inTok, outTok, ccTok, crTok int64, statusCode int) error {
	bucket := time.Now().UTC().Format("2006-01-02T15:00:00Z")
	var e400, e401, e429, e529 int
	switch statusCode {
	case 400:
		e400 = 1
	case 401:
		e401 = 1
	case 429:
		e429 = 1
	case 529:
		e529 = 1
	}
	_, err := s.writeDB.ExecContext(ctx, `
		INSERT INTO usage_rollups (
			bucket_hour, account_id, gateway_key_id, provider, model,
			requests, input_tokens, output_tokens, cache_creation_tokens, cache_read_tokens,
			error_400_safety, error_401, error_429, error_529, avg_ttft_ms
		) VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, 0)
		ON CONFLICT(bucket_hour, account_id, gateway_key_id, provider, model) DO UPDATE SET
			requests = usage_rollups.requests + 1,
			input_tokens = usage_rollups.input_tokens + excluded.input_tokens,
			output_tokens = usage_rollups.output_tokens + excluded.output_tokens,
			cache_creation_tokens = usage_rollups.cache_creation_tokens + excluded.cache_creation_tokens,
			cache_read_tokens = usage_rollups.cache_read_tokens + excluded.cache_read_tokens,
			error_400_safety = usage_rollups.error_400_safety + excluded.error_400_safety,
			error_401 = usage_rollups.error_401 + excluded.error_401,
			error_429 = usage_rollups.error_429 + excluded.error_429,
			error_529 = usage_rollups.error_529 + excluded.error_529`,
		bucket, accountID, gatewayKeyID, prov, model,
		inTok, outTok, ccTok, crTok,
		e400, e401, e429, e529,
	)
	return err
}
