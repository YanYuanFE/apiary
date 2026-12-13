package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

// CheckpointWriter identifies the only account able to read a native
// compaction. A removed account must remain identifiable until expiration.
type CheckpointWriter struct {
	AccountID string
	Provider  provider.ProviderName
}

const checkpointTTL = 30 * 24 * time.Hour

// LatestCheckpoint returns the last known writer in input order. The
// database only sees SHA-256 digests, never the conversation or its seals.
func (s *Store) LatestCheckpoint(ctx context.Context, digests []string) (CheckpointWriter, error) {
	var writer CheckpointWriter
	if len(digests) == 0 {
		return writer, nil
	}
	b, err := json.Marshal(digests)
	if err != nil {
		return writer, err
	}
	err = s.readDB.QueryRowContext(ctx, `SELECT c.account_id, c.provider
		FROM json_each(?) AS it JOIN response_checkpoints AS c ON c.digest = it.value
		WHERE c.created_at >= ? ORDER BY it.key DESC LIMIT 1`,
		string(b), time.Now().Add(-checkpointTTL).UnixNano()).Scan(&writer.AccountID, &writer.Provider)
	if errors.Is(err, sql.ErrNoRows) {
		return CheckpointWriter{}, nil
	}
	return writer, err
}

func (s *Store) RecordCheckpoint(ctx context.Context, digest string, writer CheckpointWriter) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	now := time.Now()
	if _, err = tx.ExecContext(ctx, `INSERT OR REPLACE INTO response_checkpoints
		(digest, account_id, provider, created_at) VALUES (?, ?, ?, ?)`,
		digest, writer.AccountID, writer.Provider, now.UnixNano()); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM response_checkpoints WHERE created_at < ?
		OR rowid IN (SELECT rowid FROM response_checkpoints ORDER BY created_at DESC, rowid DESC LIMIT -1 OFFSET 1024)`,
		now.Add(-checkpointTTL).UnixNano()); err != nil {
		return err
	}
	return tx.Commit()
}
