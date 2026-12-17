package agybridge

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

const (
	maxSnapshotBytes = 64 << 20
	maxSnapshots     = 8
)

func snapshotRoot(home string) string { return filepath.Join(home, "agy-tui-snapshots") }
func brainDir(home, id string) string {
	return filepath.Join(home, ".gemini", "antigravity-cli", "brain", id)
}

// Copy regular files only. Neither links in a brain nor an unusually large
// file may cause the worker to copy arbitrary account data or block a turn.
func copyTree(ctx context.Context, src, dst string, budget int64) error {
	return filepath.WalkDir(src, func(file string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rel, err := filepath.Rel(src, file)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0700)
		}
		if !d.Type().IsRegular() {
			return errors.New("non-regular snapshot file")
		}
		stat, err := d.Info()
		if err != nil {
			return err
		}
		if stat.Size() > budget {
			return errors.New("snapshot too large")
		}
		in, err := os.Open(file)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.OpenFile(target, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		n, err := io.Copy(out, io.LimitReader(in, budget+1))
		closeErr := out.Close()
		if err != nil {
			return err
		}
		if n != stat.Size() {
			return errors.New("snapshot changed during copy")
		}
		budget -= n
		return closeErr
	})
}

func copyStore(ctx context.Context, src, dst string) bool {
	// VACUUM INTO reads a single committed view, including uncheckpointed WAL.
	u := url.URL{Scheme: "file", Path: src, RawQuery: "mode=ro&_pragma=busy_timeout(5000)"}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return false
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, "VACUUM INTO ?", dst); err != nil {
		return false
	}
	if os.Chmod(dst, 0600) != nil {
		return false
	}
	out, err := sql.Open("sqlite", dst)
	if err != nil {
		return false
	}
	defer out.Close()
	var mode string
	return out.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode) == nil && strings.EqualFold(mode, "wal")
}

func takeSnapshot(ctx context.Context, home, id string, beforeSwap func() bool) bool {
	src := ConversationDBPath(home, id)
	if src == "" {
		return false
	}
	budget := int64(maxSnapshotBytes)
	for _, file := range []string{src, src + "-wal"} {
		if st, err := os.Lstat(file); err == nil {
			if !st.Mode().IsRegular() {
				return false
			}
			budget -= st.Size()
		} else if !os.IsNotExist(err) {
			return false
		}
	}
	if budget < 0 || os.MkdirAll(snapshotRoot(home), 0700) != nil {
		return false
	}
	stage, err := os.MkdirTemp(snapshotRoot(home), ".take-*")
	if err != nil {
		return false
	}
	defer os.RemoveAll(stage)
	if copyTree(ctx, brainDir(home, id), filepath.Join(stage, "brain"), budget) != nil || !copyStore(ctx, src, filepath.Join(stage, "conversation.db")) || ctx.Err() != nil {
		return false
	}
	dest := filepath.Join(snapshotRoot(home), id)
	return beforeSwap() && os.RemoveAll(dest) == nil && os.Rename(stage, dest) == nil
}

func restoreSnapshot(ctx context.Context, home, id string, spares *agySparePool, beforeSwap func() bool) bool {
	db := ConversationDBPath(home, id)
	if db == "" {
		return false
	}
	stage, err := os.MkdirTemp(snapshotRoot(home), ".stage-*")
	if err != nil {
		return false
	}
	defer os.RemoveAll(stage)
	if copyTree(ctx, filepath.Join(snapshotRoot(home), id), stage, maxSnapshotBytes) != nil {
		return false
	}
	staged := filepath.Join(stage, "conversation.db")
	if b, err := os.Stat(filepath.Join(stage, "brain")); err != nil || !b.IsDir() {
		return false
	}
	if idx, ok := LastStepIndex(staged); !ok || idx < 0 {
		return false
	}
	if spares != nil {
		spares.dropConversation(id)
	}
	if ctx.Err() != nil {
		return false
	}
	brain := brainDir(home, id)
	if os.MkdirAll(filepath.Dir(brain), 0700) != nil || os.MkdirAll(filepath.Dir(db), 0700) != nil {
		return false
	}
	if !beforeSwap() {
		return false
	}
	// Keep the current files for rollback until both replacements succeed.
	var moved [][2]string
	rollback := func() {
		for i := len(moved) - 1; i >= 0; i-- {
			_ = os.Rename(moved[i][1], moved[i][0])
		}
	}
	for _, file := range []string{db, db + "-wal", db + "-shm", db + "-journal", brain} {
		old := filepath.Join(stage, "old-"+filepath.Base(file))
		if err := os.Rename(file, old); err == nil {
			moved = append(moved, [2]string{file, old})
		} else if !os.IsNotExist(err) {
			rollback()
			return false
		}
	}
	if os.Rename(staged, db) != nil {
		rollback()
		return false
	}
	if os.Rename(filepath.Join(stage, "brain"), brain) != nil {
		_ = os.Remove(db)
		rollback()
		return false
	}
	return true
}
