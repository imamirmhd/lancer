// Package connmgr enforces a global connection limit using atomic counters.
package connmgr

import (
	"sync/atomic"
)

// Manager tracks active connections and enforces a maximum.
type Manager struct {
	current int64
	max     int64
}

// New creates a connection manager with the given maximum.
func New(max int) *Manager {
	return &Manager{max: int64(max)}
}

// Acquire attempts to reserve a connection slot.
// Returns true if the connection is allowed, false if the limit is reached.
func (m *Manager) Acquire() bool {
	for {
		cur := atomic.LoadInt64(&m.current)
		if cur >= m.max {
			return false
		}
		if atomic.CompareAndSwapInt64(&m.current, cur, cur+1) {
			return true
		}
	}
}

// Release frees a connection slot.
func (m *Manager) Release() {
	atomic.AddInt64(&m.current, -1)
}

// Current returns the number of active connections.
func (m *Manager) Current() int64 {
	return atomic.LoadInt64(&m.current)
}
