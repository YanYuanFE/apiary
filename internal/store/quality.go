package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/apiary-dev/apiary/internal/quality"
)

func (s *Store) QualitySummaries(ctx context.Context) (map[string]quality.Summary, error) {
	rows, err := s.readDB.QueryContext(ctx, `SELECT account_id,state FROM codex_quality`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]quality.Summary{}
	for rows.Next() {
		var id string
		var rawState []byte
		if err := rows.Scan(&id, &rawState); err != nil {
			return nil, err
		}
		var st quality.State
		if len(rawState) > 0 && json.Unmarshal(rawState, &st) == nil && st.LastRun != nil {
			out[id] = quality.Summary{LastRun: st.LastRun}
		}
	}
	return out, rows.Err()
}

func (s *Store) SaveQualityResult(ctx context.Context, id string, res *quality.Result) error {
	if res == nil {
		return errors.New("missing quality result")
	}
	data, err := json.Marshal(quality.State{LastRun: res})
	if err != nil {
		return err
	}
	_, err = s.writeDB.ExecContext(ctx, `INSERT INTO codex_quality(account_id,state)
 SELECT id,? FROM hive_accounts WHERE id=? AND provider='codex'
 ON CONFLICT(account_id) DO UPDATE SET state=excluded.state`, string(data), id)
	return err
}

func (s *Store) ClearQuality(ctx context.Context, id string) error {
	_, err := s.writeDB.ExecContext(ctx, "DELETE FROM codex_quality WHERE account_id=?", id)
	return err
}

// ReplaceCodexSubscription clears old quality probe evidence in the same
// write transaction as local credential installation. Failed installs roll back.
func (s *Store) ReplaceCodexSubscription(ctx context.Context, id string, install func() error) error {
	if install == nil {
		return errors.New("missing credential installer")
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "DELETE FROM codex_quality WHERE account_id=?", id); err != nil {
		return err
	}
	if err := install(); err != nil {
		return err
	}
	return tx.Commit()
}
