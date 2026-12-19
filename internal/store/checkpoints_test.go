package store

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/apiary-dev/apiary/internal/provider"
)

func TestCheckpointRetentionAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "apiary.db")
	ctx := t.Context()
	s, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	first := CheckpointWriter{AccountID: "a", Provider: provider.ProviderCodex, GroupKnown: true, GroupID: "group"}
	last := CheckpointWriter{AccountID: "b", Provider: provider.ProviderCodex}
	for digest, writer := range map[string]CheckpointWriter{"first": first, "last": last} {
		if err := s.RecordCheckpoint(ctx, digest, writer); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	find := func(want CheckpointWriter) {
		t.Helper()
		got, err := s.LatestCheckpoint(ctx, []string{"first", "last", "unrecognized"})
		if err != nil || got != want {
			t.Fatalf("found %+v, want %+v, err %v", got, want, err)
		}
	}
	find(last)
	if _, err := s.writeDB.ExecContext(ctx, `UPDATE response_checkpoints SET created_at=? WHERE digest='last'`, time.Now().Add(-31*24*time.Hour).UnixNano()); err != nil {
		t.Fatal(err)
	}
	find(first)
	if _, err := s.writeDB.ExecContext(ctx, `WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i < 1024)
		INSERT INTO response_checkpoints(digest, account_id, provider, created_at) SELECT 'digest-'||i, 'b', 'codex', ?+i FROM n`, time.Now().UnixNano()); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordCheckpoint(ctx, "fresh", first); err != nil {
		t.Fatal(err)
	}
	find(CheckpointWriter{})
	var count int
	if err := s.readDB.QueryRowContext(ctx, `SELECT count(*) FROM response_checkpoints`).Scan(&count); err != nil || count != 1024 {
		t.Fatal(count, err)
	}
}
