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
