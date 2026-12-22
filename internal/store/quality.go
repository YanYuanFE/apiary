package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/apiary-dev/apiary/internal/quality"
)

func (s *Store) ObserveModel(ctx context.Context, id string, o quality.Observation) error {
	b, err := json.Marshal(o)
	if err != nil {
		return err
	}
	_, err = s.writeDB.ExecContext(ctx, `INSERT INTO codex_quality(account_id,observed,mismatches,last,mismatch)
 SELECT id,1,?,?,CASE WHEN ? THEN ? ELSE 'null' END FROM hive_accounts WHERE id=? AND provider='codex'
 ON CONFLICT(account_id) DO UPDATE SET observed=observed+1, mismatches=mismatches+excluded.mismatches,
 last=excluded.last,mismatch=CASE WHEN excluded.mismatches THEN excluded.last ELSE mismatch END`,
		o.Mismatch, string(b), o.Mismatch, string(b), id)
	return err
}

func (s *Store) QualitySummaries(ctx context.Context) (map[string]quality.Summary, error) {
	rows, err := s.readDB.QueryContext(ctx, `SELECT account_id,state,observed,mismatches,last,mismatch FROM codex_quality`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]quality.Summary{}
	for rows.Next() {
		var id string
		var rawState, rawLast, rawMiss []byte
		var v quality.Summary
		if err := rows.Scan(&id, &rawState, &v.Observed, &v.Mismatches, &rawLast, &rawMiss); err != nil {
			return nil, err
		}
		var st quality.State
		if len(rawState) > 0 && json.Unmarshal(rawState, &st) == nil {
			v.LastRun = st.LastRun
		}
		if len(rawLast) > 0 {
			_ = json.Unmarshal(rawLast, &v.Last)
		}
		if len(rawMiss) > 0 {
			_ = json.Unmarshal(rawMiss, &v.Mismatch)
		}
		out[id] = v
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

// ReplaceCodexSubscription clears old probe/observation evidence in the same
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
