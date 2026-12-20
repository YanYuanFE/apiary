package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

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
		var state, last, miss []byte
		var v quality.Summary
		if err := rows.Scan(&id, &state, &v.Observed, &v.Mismatches, &last, &miss); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(state, &v.State); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(last, &v.Last); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(miss, &v.Mismatch); err != nil {
			return nil, err
		}
		out[id] = v
	}
	return out, rows.Err()
}

func auditQuality(ctx context.Context, tx *sql.Tx, actor, id, action, before, after string, runID int64) error {
	detail, _ := json.Marshal(map[string]int64{"run_id": runID})
	_, err := tx.ExecContext(ctx, `INSERT INTO audit_logs(actor,target_type,target_id,action,before_state,after_state,detail_json,created_at)
 VALUES(?,'codex_quality',?,?,?,?,?,?)`, actor, id, action, before, after, string(detail), time.Now().UTC().Format(time.RFC3339))
	return err
}

// A manual clear retains the audit history. Credential replacement also
// invalidates baselines and peer samples linked to the old identity.
func (s *Store) ClearQuality(ctx context.Context, id string) error {
	return s.resetQuality(ctx, id, nil)
}

// ReplaceCodexSubscription resets the old evidence in the same write transaction
// as the local credential installation. Failed file writes roll back the reset.
func (s *Store) ReplaceCodexSubscription(ctx context.Context, id string, install func() error) error {
	if install == nil {
		return errors.New("missing credential installer")
	}
	return s.resetQuality(ctx, id, install)
}
func (s *Store) resetQuality(ctx context.Context, id string, install func() error) error {
	replace := install != nil
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var previous string
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(json_extract(state,'$.status')),'unknown') FROM codex_quality WHERE account_id=?`, id).Scan(&previous); err != nil {
		return err
	}
	action := "clear"
	if replace {
		action = "replace_subscription"
	}
	if err := auditQuality(ctx, tx, "admin", id, action, previous, quality.Unknown, 0); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM codex_quality WHERE account_id=?", id); err != nil {
		return err
	}
	if replace {
		if _, err = tx.ExecContext(ctx, "DELETE FROM codex_model_catalog WHERE account_id=?", id); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM codex_quality_runs WHERE account_id=?", id); err != nil {
			return err
		}
		if err := install(); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) QualityHistory(ctx context.Context, id string) ([]quality.Run, error) {
	rows, err := s.readDB.QueryContext(ctx, `SELECT id,result FROM codex_quality_runs WHERE account_id=? ORDER BY id DESC LIMIT 100`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []quality.Run{}
	for rows.Next() {
		var num int64
		var b []byte
		var r quality.Run
		if err := rows.Scan(&num, &b); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(b, &r); err != nil {
			return nil, err
		}
		r.ID = num
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) Calibrate(ctx context.Context, account string, id int64) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `INSERT INTO codex_quality_baselines(group_id,profile,run_id)
 SELECT r.group_id,profile,r.id FROM codex_quality_runs r JOIN hive_accounts h ON h.id=r.account_id AND h.group_id=r.group_id
 WHERE r.account_id=? AND r.id=? AND r.score>0 AND h.provider='codex'
 ON CONFLICT(group_id,profile) DO UPDATE SET run_id=excluded.run_id`, account, id)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return errors.New("invalid calibration")
	}
	if err := auditQuality(ctx, tx, "admin", account, "calibrate", "", "calibrated", id); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) QualityBaselines(ctx context.Context) ([]quality.Baseline, error) {
	rows, err := s.readDB.QueryContext(ctx, `SELECT r.id,r.account_id,r.group_id,r.profile,r.score FROM codex_quality_baselines b JOIN codex_quality_runs r ON b.run_id=r.id JOIN hive_accounts h ON h.id=r.account_id AND h.group_id=b.group_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []quality.Baseline{}
	for rows.Next() {
		var b quality.Baseline
		var profile []byte
		if err := rows.Scan(&b.ID, &b.Account, &b.Group, &profile, &b.Score); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(profile, &b.Profile); err != nil {
			return nil, err
		}
		items = append(items, b)
	}
	return items, rows.Err()
}

// Compare just the latest valid sample of each other account. A stale control,
// disabled peer, different group or widespread regression cannot authorize a hold.
func healthyControl(ctx context.Context, tx *sql.Tx, r *quality.Run, b quality.Baseline, profile string) (bool, error) {
	rows, err := tx.QueryContext(ctx, `WITH latest AS (
 SELECT MAX(id) id FROM codex_quality_runs
 WHERE group_id=? AND profile=? AND account_id<>? AND score IS NOT NULL AND finished>=?
 GROUP BY account_id)
 SELECT r.account_id,r.score,r.finished,q.state,q.mismatch
 FROM latest JOIN codex_quality_runs r ON r.id=latest.id JOIN codex_quality q ON q.account_id=r.account_id`,
		b.Group, profile, r.Account, r.Finished.Add(-6*time.Hour).Unix())
	if err != nil {
		return false, err
	}
	defer rows.Close()
	var healthy, total int
	for rows.Next() {
		var id string
		var score float64
		var finished int64
		var raw, miss []byte
		if err := rows.Scan(&id, &score, &finished, &raw, &miss); err != nil {
			return false, err
		}
		a, err := getHiveAccount(ctx, tx, id)
		if err != nil {
			return false, err
		}
		if a.GroupID != b.Group || !a.CanProbe(r.Model) {
			continue
		}
		var state quality.State
		var mismatch quality.Observation
		if err := json.Unmarshal(raw, &state); err != nil {
			return false, err
		}
		if err := json.Unmarshal(miss, &mismatch); err != nil {
			return false, err
		}
		total++
		if (state.Status == quality.Healthy || state.Status == quality.Unknown) && state.Error == "" && b.Passing(score) && mismatch.At.Unix() < finished {
			healthy++
		}
	}
	return healthy > total/2, rows.Err()
}

func (s *Store) SaveQualityRun(ctx context.Context, r *quality.Run) error {
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	a, err := getHiveAccount(ctx, tx, r.Account)
	if err != nil {
		return err
	}
	group := r.Group
	if r.Error == "" && (group != a.GroupID || !a.CanProbe(r.Model)) {
		r.Error = "account_changed"
		r.Score = nil
		r.Fingerprint = nil
		r.Dimensions = nil
	}
	var raw []byte
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(q.state,'{}') FROM hive_accounts h LEFT JOIN codex_quality q ON h.id=q.account_id WHERE h.id=? AND h.provider='codex'`, r.Account).Scan(&raw); err != nil {
		return err
	}
	var state quality.State
	if err := json.Unmarshal(raw, &state); err != nil {
		return err
	}
	key, err := json.Marshal(r.Profile)
	if err != nil {
		return err
	}
	b := quality.Baseline{Profile: r.Profile, Group: group}
	err = tx.QueryRowContext(ctx, `SELECT r.id,r.score FROM codex_quality_baselines b JOIN codex_quality_runs r ON r.id=b.run_id JOIN hive_accounts h ON h.id=r.account_id AND h.group_id=b.group_id WHERE b.group_id=? AND b.profile=?`, group, string(key)).Scan(&b.ID, &b.Score)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var control bool
	if r.Mode == "full" && r.Score != nil && b.Severe(*r.Score) {
		control, err = healthyControl(ctx, tx, r, b, string(key))
		if err != nil {
			return err
		}
	}
	before := state.Status
	if before == "" {
		before = quality.Unknown
	}
	state.Apply(r, b, control)
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO codex_quality_runs(account_id,group_id,profile,finished,score,result) VALUES(?,?,?,?,?,?)`, r.Account, group, string(key), r.Finished.Unix(), r.Score, string(data))
	if err != nil {
		return err
	}
	r.ID, err = res.LastInsertId()
	if err != nil {
		return err
	}
	if before != state.Status || r.Source == "manual" {
		actor := "system"
		if r.Source == "manual" {
			actor = "admin"
		}
		if err := auditQuality(ctx, tx, actor, r.Account, "assess", before, state.Status, r.ID); err != nil {
			return err
		}
	}
	state.Latest = r.ID
	data, err = json.Marshal(state)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO codex_quality(account_id,state) VALUES(?,?) ON CONFLICT(account_id) DO UPDATE SET state=excluded.state`, r.Account, string(data)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM codex_quality_runs WHERE id IN (SELECT id FROM codex_quality_runs WHERE account_id=? ORDER BY id DESC LIMIT -1 OFFSET 200) AND id NOT IN (SELECT run_id FROM codex_quality_baselines)`, r.Account); err != nil {
		return err
	}
	return tx.Commit()
}

// Reserve attempts before contacting a Worker, including failures and
// cancellations. A server restart must not replenish the day's allowance.
func (s *Store) ReserveQualityBudget(ctx context.Context, now time.Time, limit int) (bool, error) {
	res, err := s.writeDB.ExecContext(ctx, `INSERT INTO codex_quality_budget(day,used) VALUES(?,1)
 ON CONFLICT(day) DO UPDATE SET used=used+1 WHERE used<?`, now.UTC().Format(time.DateOnly), limit)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}
func (s *Store) QualityBudget(ctx context.Context, now time.Time, limit int) (int, error) {
	var used int
	err := s.readDB.QueryRowContext(ctx, `SELECT COALESCE(MAX(used),0) FROM codex_quality_budget WHERE day=?`, now.UTC().Format(time.DateOnly)).Scan(&used)
	return max(0, limit-used), err
}

func (s *Store) QualityRouting(ctx context.Context) (map[string]string, error) {
	rows, err := s.readDB.QueryContext(ctx, `SELECT account_id,json_extract(state,'$.status') FROM codex_quality`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var id, status string
		if err := rows.Scan(&id, &status); err != nil {
			return nil, err
		}
		out[id] = status
	}
	return out, rows.Err()
}
