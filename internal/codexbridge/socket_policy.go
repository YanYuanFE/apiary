package codexbridge

import (
	"net/http"
	"sync"
	"time"
)

const socketCooldown = 10 * time.Minute

// Each worker has its own exit route. Never let one worker's handshake
// or message size limit suppress another worker's WebSocket attempts.
type socketLimit struct {
	refusedUntil time.Time
	tooBigUntil  time.Time
	tooBig       int
}
type socketLimits struct {
	mu    sync.Mutex
	hosts map[string]socketLimit
}

func (l *socketLimits) skip(host string, size int, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	limit, ok := l.hosts[host]
	if !ok {
		return false
	}
	if now.Before(limit.refusedUntil) {
		return true
	}
	if now.Before(limit.tooBigUntil) {
		return size >= limit.tooBig
	}
	delete(l.hosts, host)
	return false
}

// A zero size is a failed handshake. A 1009 close only limits messages
// at least as big as the one that was refused, including on kept sockets.
func (l *socketLimits) remember(host string, size int, now time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.hosts == nil {
		l.hosts = make(map[string]socketLimit)
	}
	limit := l.hosts[host]
	if size == 0 {
		limit.refusedUntil = now.Add(socketCooldown)
	} else {
		if !now.Before(limit.tooBigUntil) || size < limit.tooBig {
			limit.tooBig = size
		}
		limit.tooBigUntil = now.Add(socketCooldown)
	}
	l.hosts[host] = limit
}

func cooldownAfterHandshake(status int) bool {
	switch status {
	case http.StatusOK, http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusUpgradeRequired, http.StatusNotImplemented:
		return true
	default:
		return false
	}
}
