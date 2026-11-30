// Package coordination contains small coordinator-control primitives. A real
// deployment should back LeaseElector with a shared strongly consistent store;
// its interface keeps that upgrade separate from task scheduling.
package coordination

import (
	"sync"
	"time"
)

type LeaseElector struct {
	mu       sync.Mutex
	leaderID string
	expires  time.Time
}

// Acquire succeeds if no current lease exists, the previous lease expired, or
// the candidate is renewing its own lease.
func (e *LeaseElector) Acquire(candidateID string, now time.Time, duration time.Duration) bool {
	if candidateID == "" || duration <= 0 {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.leaderID != "" && e.leaderID != candidateID && e.expires.After(now) {
		return false
	}
	e.leaderID = candidateID
	e.expires = now.Add(duration)
	return true
}

func (e *LeaseElector) Leader(now time.Time) (string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.leaderID == "" || !e.expires.After(now) {
		return "", false
	}
	return e.leaderID, true
}
