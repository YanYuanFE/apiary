package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

const baseEgressLocalPort = 18100

// EgressNode represents a persisted upstream proxy node managed by host Mihomo shards.
type EgressNode struct {
	ID               string   `json:"id"`
	Name             string   `json:"name"`
	ShardID          string   `json:"shard_id"`
	LocalPort        int      `json:"local_port"`
	Protocol         string   `json:"protocol"`
	EncryptedConfig  string   `json:"-"` // never exposed in JSON responses
	LastIP           string   `json:"last_ip"`
	Country          string   `json:"country"`
	Timezone         string   `json:"timezone"`
	Lang             string   `json:"lang"`
	LatencyMs        int64    `json:"latency_ms"`
	Status           string   `json:"status"` // UNPROBED | HEALTHY | DEGRADED | OFFLINE
	TaintedProviders []string `json:"tainted_providers"`
	BoundAccounts    int      `json:"bound_accounts"`
	LastProbeAt      string   `json:"last_probe_at"`
	CreatedAt        string   `json:"created_at"`
	UpdatedAt        string   `json:"updated_at"`
}

func allocateNextLocalPortTx(ctx context.Context, tx *sql.Tx) (int, error) {
	rows, err := tx.QueryContext(ctx, `SELECT local_port FROM egress_nodes WHERE local_port > 0`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	used := make(map[int]bool)
	for rows.Next() {
		var p int
		if err := rows.Scan(&p); err == nil && p > 0 {
			used[p] = true
		}
	}
	for port := baseEgressLocalPort; port < 60000; port++ {
		if !used[port] {
			return port, nil
		}
	}
	return 0, errors.New("exhausted local ports for egress nodes")
}

func backfillEgressLocalPortsTx(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `SELECT id FROM egress_nodes WHERE local_port <= 0 ORDER BY created_at ASC, id ASC`)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	rows.Close()
	for _, id := range ids {
		port, err := allocateNextLocalPortTx(ctx, tx)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE egress_nodes SET local_port = ? WHERE id = ?`, port, id); err != nil {
			return err
		}
	}
	return nil
}

// UpsertEgressNode creates or updates an egress node with AES-GCM encrypted credentials
// and a permanently pinned local_port (preventing cross-account proxy port drift).
func (s *Store) UpsertEgressNode(ctx context.Context, node EgressNode, actor string) error {
	if node.ID == "" || node.Name == "" || node.Protocol == "" || node.EncryptedConfig == "" {
		return errors.New("egress node id, name, protocol, and encrypted_config are required")
	}
	if node.ShardID == "" {
		node.ShardID = "shard-0"
	}
	if node.Status == "" {
		node.Status = "UNPROBED"
	}
	taintedBytes, _ := json.Marshal(nonNilStrings(node.TaintedProviders))
	now := time.Now().UTC().Format(time.RFC3339)

	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var existingPort int
	_ = tx.QueryRowContext(ctx, `SELECT local_port FROM egress_nodes WHERE id = ?`, node.ID).Scan(&existingPort)
	localPort := existingPort
	if localPort <= 0 {
		localPort, err = allocateNextLocalPortTx(ctx, tx)
		if err != nil {
			return err
		}
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO egress_nodes (
			id, name, shard_id, local_port, protocol, encrypted_config, last_ip, country, timezone, lang,
			latency_ms, status, tainted_providers_json, last_probe_at, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			name = excluded.name,
			shard_id = excluded.shard_id,
			protocol = excluded.protocol,
			encrypted_config = excluded.encrypted_config,
			updated_at = excluded.updated_at`,
		node.ID, node.Name, node.ShardID, localPort, node.Protocol, node.EncryptedConfig,
		node.LastIP, node.Country, node.Timezone, node.Lang, node.LatencyMs,
		node.Status, string(taintedBytes), node.LastProbeAt, now, now,
	)
	if err != nil {
		return fmt.Errorf("upsert egress_node: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'egress_node', ?, 'upsert', '', ?, '{}', ?)`,
		actor, node.ID, node.Status, now,
	); err != nil {
		return fmt.Errorf("audit egress upsert: %w", err)
	}
	return tx.Commit()
}

// UpdateEgressProbe stores the latest probe result (IP, geo, timezone, latency, status)
// and synchronizes tz/lang onto the active identity of any Hive account bound to this egress node.
// When ip is empty (failed/offline probe), previously detected last_ip/country/timezone/lang are preserved.
func (s *Store) UpdateEgressProbe(ctx context.Context, id, ip, country, tz, lang, status string, latencyMs int64) error {
	now := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var res sql.Result
	if strings.TrimSpace(ip) != "" {
		res, err = tx.ExecContext(ctx, `
			UPDATE egress_nodes
			SET last_ip = ?, country = ?, timezone = ?, lang = ?, latency_ms = ?, status = ?, last_probe_at = ?, updated_at = ?
			WHERE id = ?`,
			ip, country, tz, lang, latencyMs, status, now, now, id,
		)
	} else {
		res, err = tx.ExecContext(ctx, `
			UPDATE egress_nodes
			SET latency_ms = ?, status = ?, last_probe_at = ?, updated_at = ?
			WHERE id = ?`,
			latencyMs, status, now, now, id,
		)
	}
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("egress node %q not found", id)
	}
	if strings.TrimSpace(tz) != "" {
		effLang := strings.TrimSpace(lang)
		if effLang == "" {
			effLang = "en_US.UTF-8"
		}
		_, _ = tx.ExecContext(ctx, `
			UPDATE hive_identities
			SET tz = ?, lang = ?
			WHERE (account_id, generation) IN (
				SELECT a.id, MAX(hi.generation)
				FROM hive_accounts a
				JOIN hive_identities hi ON hi.account_id = a.id
				WHERE a.egress_node_id = ?
				GROUP BY a.id
			)`,
			strings.TrimSpace(tz), effLang, id,
		)
	}
	return tx.Commit()
}

// MarkEgressTainted records that an egress node has been associated with a banned account
// for prov so one-click identity reset will never reassign a tainted IP to a fresh account.
func (s *Store) MarkEgressTainted(ctx context.Context, id string, prov provider.ProviderName, actor string) error {
	now := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if err := markEgressTaintedTx(ctx, tx, id, prov, actor, now); err != nil {
		return err
	}
	return tx.Commit()
}

func markEgressTaintedTx(ctx context.Context, tx *sql.Tx, id string, prov provider.ProviderName, actor, now string) error {
	var raw string
	if err := tx.QueryRowContext(ctx, `SELECT tainted_providers_json FROM egress_nodes WHERE id = ?`, id).Scan(&raw); err != nil {
		return fmt.Errorf("read egress tainted %s: %w", id, err)
	}
	var list []string
	_ = json.Unmarshal([]byte(raw), &list)
	if !slices.Contains(list, string(prov)) {
		list = append(list, string(prov))
	}
	encoded, _ := json.Marshal(list)
	if _, err := tx.ExecContext(ctx, `UPDATE egress_nodes SET tainted_providers_json = ?, updated_at = ? WHERE id = ?`, string(encoded), now, id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'egress_node', ?, 'mark_tainted', ?, ?, '{}', ?)`,
		actor, id, raw, string(encoded), now,
	); err != nil {
		return err
	}
	return nil
}

// ListEgressNodes returns all egress nodes along with the number of bound Hive accounts.
func (s *Store) ListEgressNodes(ctx context.Context) ([]EgressNode, error) {
	rows, err := s.readDB.QueryContext(ctx, `
		SELECT e.id, e.name, e.shard_id, e.local_port, e.protocol, e.encrypted_config,
		       e.last_ip, e.country, e.timezone, e.lang, e.latency_ms,
		       e.status, e.tainted_providers_json, e.last_probe_at, e.created_at, e.updated_at,
		       COUNT(h.id) AS bound_accounts
		FROM egress_nodes e
		LEFT JOIN hive_accounts h ON h.egress_node_id = e.id AND h.status != 'BANNED'
		GROUP BY e.id
		ORDER BY e.created_at ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []EgressNode
	for rows.Next() {
		var n EgressNode
		var taintedRaw string
		if err := rows.Scan(
			&n.ID, &n.Name, &n.ShardID, &n.LocalPort, &n.Protocol, &n.EncryptedConfig,
			&n.LastIP, &n.Country, &n.Timezone, &n.Lang, &n.LatencyMs,
			&n.Status, &taintedRaw, &n.LastProbeAt, &n.CreatedAt, &n.UpdatedAt,
			&n.BoundAccounts,
		); err != nil {
			return nil, err
		}
		_ = json.Unmarshal([]byte(taintedRaw), &n.TaintedProviders)
		n.TaintedProviders = nonNilStrings(n.TaintedProviders)
		out = append(out, n)
	}
	return out, rows.Err()
}

// GetEgressNode returns one egress node by ID.
func (s *Store) GetEgressNode(ctx context.Context, id string) (*EgressNode, error) {
	var n EgressNode
	var taintedRaw string
	err := s.readDB.QueryRowContext(ctx, `
		SELECT e.id, e.name, e.shard_id, e.local_port, e.protocol, e.encrypted_config,
		       e.last_ip, e.country, e.timezone, e.lang, e.latency_ms,
		       e.status, e.tainted_providers_json, e.last_probe_at, e.created_at, e.updated_at,
		       (SELECT COUNT(*) FROM hive_accounts h WHERE h.egress_node_id = e.id AND h.status != 'BANNED')
		FROM egress_nodes e WHERE e.id = ?`, id).Scan(
		&n.ID, &n.Name, &n.ShardID, &n.LocalPort, &n.Protocol, &n.EncryptedConfig,
		&n.LastIP, &n.Country, &n.Timezone, &n.Lang, &n.LatencyMs,
		&n.Status, &taintedRaw, &n.LastProbeAt, &n.CreatedAt, &n.UpdatedAt,
		&n.BoundAccounts,
	)
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal([]byte(taintedRaw), &n.TaintedProviders)
	n.TaintedProviders = nonNilStrings(n.TaintedProviders)
	return &n, nil
}

// DeleteEgressNode removes an egress node if no non-banned Hive accounts are bound to it.
func (s *Store) DeleteEgressNode(ctx context.Context, id, actor string) error {
	now := time.Now().UTC().Format(time.RFC3339)
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var bound int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM hive_accounts WHERE egress_node_id = ? AND status != 'BANNED'`, id).Scan(&bound); err != nil {
		return err
	}
	if bound > 0 {
		return fmt.Errorf("仍有 %d 个未封禁实例绑定在该出口节点，请先解绑或更换出口后再删除", bound)
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM egress_nodes WHERE id = ?`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return sql.ErrNoRows
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO audit_logs (actor, target_type, target_id, action, before_state, after_state, detail_json, created_at)
		VALUES (?, 'egress_node', ?, 'delete', '', 'DELETED', '{}', ?)`,
		actor, id, now,
	); err != nil {
		return err
	}
	return tx.Commit()
}

func nonNilStrings(in []string) []string {
	if in == nil {
		return []string{}
	}
	return in
}
