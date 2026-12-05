package claudelock

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

const (
	RefreshStale = 60 * time.Second
	ConfigStale  = 10 * time.Second
)

var (
	DefaultWait  = 20 * time.Second
	pollInterval = 50 * time.Millisecond
	touchEvery   = 2 * time.Second
	ErrHeld      = errors.New("claude lock held past deadline")
)

func randSuffix() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// Take acquires a proper-lockfile compatible mkdir directory lock, touches its mtime while held,
// and atomically renames stale locks left by crashed holders before removing them (TOCTOU-safe).
func Take(ctx context.Context, lockPath string, stale time.Duration) (func(), error) {
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		return nil, err
	}
	deadline := time.Now().Add(DefaultWait)
	for {
		err := os.Mkdir(lockPath, 0o755)
		if err == nil {
			break
		}
		if !os.IsExist(err) {
			return nil, fmt.Errorf("take lock %s: %w", lockPath, err)
		}
		if fi, serr := os.Stat(lockPath); serr == nil && time.Since(fi.ModTime()) > stale {
			stalePath := lockPath + ".stale." + randSuffix()
			if os.Rename(lockPath, stalePath) == nil {
				_ = os.RemoveAll(stalePath)
				continue
			}
		}
		if time.Now().After(deadline) {
			return nil, ErrHeld
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(pollInterval):
		}
	}

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(touchEvery)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				now := time.Now()
				_ = os.Chtimes(lockPath, now, now)
			}
		}
	}()

	return func() {
		close(stop)
		<-done
		_ = os.Remove(lockPath)
	}, nil
}
