package main

import (
	"context"
	"errors"
	"os"

	"github.com/apiary-dev/apiary/internal/codexbridge"
	"github.com/apiary-dev/apiary/internal/store"
)

// Callers hold the Hive operation lock. Both credential writers replace
// auth.json by rename, so a hard link preserves the old inode for rollback.
func replaceSubscription(ctx context.Context, db *store.Store, id, dir string, save func() error) error {
	auth := codexbridge.AuthFilePath(dir)
	backup := auth + ".apiary-quality-swap"
	err := os.Link(auth, backup)
	hadOld := err == nil
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	installed := false
	err = db.ReplaceCodexSubscription(ctx, id, func() error {
		if err := save(); err != nil {
			return err
		}
		installed = true
		return nil
	})
	if err != nil && installed {
		// SQLite commit failed after a successful filesystem rename.
		if hadOld {
			return errors.Join(err, os.Rename(backup, auth))
		}
		return errors.Join(err, os.Remove(auth))
	}
	if hadOld {
		err = errors.Join(err, os.Remove(backup))
	}
	return err
}

// On interruption between rename and commit, never start the new worker
// with the old subscription's scores. Repeating an already committed reset
// is safe because no new probes were admitted before backup removal.
func recoverSubscription(ctx context.Context, db *store.Store, id, dir string) error {
	auth := codexbridge.AuthFilePath(dir)
	backup := auth + ".apiary-quality-swap"
	old, err := os.Stat(backup)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	current, err := os.Stat(auth)
	if err != nil {
		return err
	}
	if !os.SameFile(current, old) {
		if err := db.ReplaceCodexSubscription(ctx, id, func() error { return nil }); err != nil {
			return err
		}
	}
	return os.Remove(backup)
}
