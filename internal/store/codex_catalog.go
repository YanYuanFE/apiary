package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

// A failed refresh leaves the last good, account-specific list in place.
type CodexCatalog struct {
	Models               []provider.ModelOption
	Attempted, Refreshed time.Time
}

func (s *Store) CodexCatalogs(ctx context.Context) (map[string]CodexCatalog, error) {
	return s.codexCatalogs(ctx, "")
}

func (s *Store) CodexCatalogFor(ctx context.Context, id string) (CodexCatalog, error) {
	items, err := s.codexCatalogs(ctx, id)
	return items[id], err
}

func (s *Store) codexCatalogs(ctx context.Context, id string) (map[string]CodexCatalog, error) {
	query := "SELECT account_id,models,attempted,refreshed FROM codex_model_catalog"
	var args []any
	if id != "" {
		query += " WHERE account_id=?"
		args = append(args, id)
	}
	rows, err := s.readDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]CodexCatalog{}
	for rows.Next() {
		var id string
		var raw []byte
		var attempted, refreshed int64
		if err := rows.Scan(&id, &raw, &attempted, &refreshed); err != nil {
			return nil, err
		}
		var models []provider.ModelOption
		if err := json.Unmarshal(raw, &models); err != nil {
			return nil, err
		}
		out[id] = CodexCatalog{Models: models, Attempted: time.Unix(0, attempted), Refreshed: time.Unix(0, refreshed)}
	}
	return out, rows.Err()
}

// The timestamp also fences slow reads. A new refresh supersedes it, and a
// subscription replacement deletes it in the credential swap transaction.
func (s *Store) BeginCodexCatalog(ctx context.Context, id string, at time.Time) error {
	_, err := s.writeDB.ExecContext(ctx, `INSERT INTO codex_model_catalog(account_id,attempted)
 VALUES(?,?) ON CONFLICT(account_id) DO UPDATE SET attempted=excluded.attempted
 WHERE excluded.attempted > codex_model_catalog.attempted`, id, at.UnixNano())
	return err
}

func (s *Store) SaveCodexCatalog(ctx context.Context, id string, at time.Time, models []provider.ModelOption) error {
	if len(models) == 0 {
		return nil
	}
	raw, err := json.Marshal(models)
	if err != nil {
		return err
	}
	_, err = s.writeDB.ExecContext(ctx, `UPDATE codex_model_catalog SET models=?,refreshed=attempted
 WHERE account_id=? AND attempted=?`, string(raw), id, at.UnixNano())
	return err
}
