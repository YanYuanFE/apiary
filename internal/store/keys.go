package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

// GatewayKey is a persisted API key issued to SubRouterAI or external clients.
type GatewayKey struct {
	ID               string   `json:"id"`
	Name             string   `json:"name"`
	KeyPrefix        string   `json:"key_prefix"`
	BoundGroupID     string   `json:"bound_group_id"`
	AllowedProviders []string `json:"allowed_providers"`
	RPMLimit         int      `json:"rpm_limit"`
	ConcurrencyLimit int      `json:"concurrency_limit"`
	RiskScore        int      `json:"risk_score"`
	Status           string   `json:"status"` // ACTIVE | REVOKED
	CreatedAt        string   `json:"created_at"`
}

func hashAPIKey(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// CreateGatewayKey mints a new `apy-...` key and persists only its SHA-256 hash.
func (s *Store) CreateGatewayKey(ctx context.Context, id, name string, allowed []string, rpm, conc int) (GatewayKey, string, error) {
	return s.CreateGatewayKeyWithGroup(ctx, id, name, allowed, rpm, conc, "")
}

// CreateGatewayKeyWithGroup mints a new `apy-...` key optionally scoped to boundGroupID
// (empty boundGroupID accesses the global/unscoped pool; non-empty restricts routing strictly to matching HiveAccount.GroupID).
func (s *Store) CreateGatewayKeyWithGroup(ctx context.Context, id, name string, allowed []string, rpm, conc int, boundGroupID string) (GatewayKey, string, error) {
	if id == "" || name == "" {
		return GatewayKey{}, "", errors.New("id and name are required")
	}
	var rnd [24]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return GatewayKey{}, "", err
	}
	plaintext := "apy-" + hex.EncodeToString(rnd[:])
	prefix := plaintext[:12]
	if rpm <= 0 {
		rpm = 60
	}
	if conc <= 0 {
		conc = 10
	}
	allowed = nonNilStrings(allowed)
	allowedJSON, _ := json.Marshal(allowed)
	now := time.Now().UTC().Format(time.RFC3339)

	_, err := s.writeDB.ExecContext(ctx, `
		INSERT INTO gateway_keys (id, name, key_hash, key_prefix, bound_group_id, allowed_providers, rpm_limit, concurrency_limit, risk_score, status, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, 'ACTIVE', ?, ?)`,
		id, name, hashAPIKey(plaintext), prefix, boundGroupID, string(allowedJSON), rpm, conc, now, now,
	)
	if err != nil {
		return GatewayKey{}, "", err
	}
	return GatewayKey{
		ID:               id,
		Name:             name,
		KeyPrefix:        prefix,
		BoundGroupID:     boundGroupID,
		AllowedProviders: allowed,
		RPMLimit:         rpm,
		ConcurrencyLimit: conc,
		Status:           "ACTIVE",
		CreatedAt:        now,
	}, plaintext, nil
}

// LookupGatewayKey authenticates a plaintext API key and returns its active record.
func (s *Store) LookupGatewayKey(ctx context.Context, plaintext string) (*GatewayKey, error) {
	if plaintext == "" {
		return nil, errors.New("empty api key")
	}
	var k GatewayKey
	var allowedRaw string
	err := s.readDB.QueryRowContext(ctx, `
		SELECT id, name, key_prefix, bound_group_id, allowed_providers, rpm_limit, concurrency_limit, risk_score, status, created_at
		FROM gateway_keys WHERE key_hash = ? AND status = 'ACTIVE'`, hashAPIKey(plaintext)).Scan(
		&k.ID, &k.Name, &k.KeyPrefix, &k.BoundGroupID, &allowedRaw, &k.RPMLimit, &k.ConcurrencyLimit, &k.RiskScore, &k.Status, &k.CreatedAt,
	)
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(allowedRaw), &k.AllowedProviders)
	k.AllowedProviders = nonNilStrings(k.AllowedProviders)
	return &k, nil
}

func (s *Store) ListGatewayKeys(ctx context.Context) ([]GatewayKey, error) {
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT id, name, key_prefix, bound_group_id, allowed_providers, rpm_limit, concurrency_limit, risk_score, status, created_at
		FROM gateway_keys ORDER BY created_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []GatewayKey
	for rows.Next() {
		var k GatewayKey
		var allowedRaw string
		if err := rows.Scan(&k.ID, &k.Name, &k.KeyPrefix, &k.BoundGroupID, &allowedRaw, &k.RPMLimit, &k.ConcurrencyLimit, &k.RiskScore, &k.Status, &k.CreatedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(allowedRaw), &k.AllowedProviders)
		k.AllowedProviders = nonNilStrings(k.AllowedProviders)
		out = append(out, k)
	}
	return out, rows.Err()
}

func (s *Store) RevokeGatewayKey(ctx context.Context, id string) error {
	now := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx, `UPDATE gateway_keys SET status = 'REVOKED', updated_at = ? WHERE id = ?`, now, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES ('admin', 'gateway_key', ?, 'revoke', 'ACTIVE', 'REVOKED', '{}', ?)`,
		id, now,
	); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ListGuardEvents(ctx context.Context, limit int) ([]GuardEvent, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT request_id, gateway_key_id, account_id, model, layer, action, shadow, rule, latency_ms
		FROM guard_events ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []GuardEvent
	for rows.Next() {
		var e GuardEvent
		var shadow int
		if err := rows.Scan(&e.RequestID, &e.GatewayKeyID, &e.AccountID, &e.Model, &e.Layer, &e.Action, &shadow, &e.Rule, &e.LatencyMs); err != nil {
			return nil, err
		}
		e.Shadow = shadow != 0
		out = append(out, e)
	}
	return out, rows.Err()
}
