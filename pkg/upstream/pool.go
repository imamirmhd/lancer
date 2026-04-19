package upstream

import (
	"sync"
	"sync/atomic"
)

// Pool manages healthy and dead upstream sets.
// The healthy slice is stored as an atomic.Value for lock-free reads on the
// hot path (every Pick() call). The mutex only guards structural mutations
// (add/remove/mark-dead/revive), which are infrequent.
type Pool struct {
	mu      sync.Mutex
	healthy atomic.Value // stores []*Upstream
	dead    []*Upstream
}

// NewPool creates an empty pool.
func NewPool() *Pool {
	p := &Pool{}
	p.healthy.Store(([]*Upstream)(nil))
	return p
}

// AddHealthy appends an upstream to the healthy set.
func (p *Pool) AddHealthy(u *Upstream) {
	p.mu.Lock()
	old := p.loadHealthy()
	updated := make([]*Upstream, len(old)+1)
	copy(updated, old)
	updated[len(old)] = u
	p.healthy.Store(updated)
	p.mu.Unlock()
}

// Healthy returns the current healthy upstream slice.
// This is a zero-allocation atomic load — no lock, no copy.
// Callers MUST NOT modify the returned slice.
func (p *Pool) Healthy() []*Upstream {
	return p.loadHealthy()
}

// Dead returns a snapshot of the dead upstream slice.
func (p *Pool) Dead() []*Upstream {
	p.mu.Lock()
	out := make([]*Upstream, len(p.dead))
	copy(out, p.dead)
	p.mu.Unlock()
	return out
}

// MarkDead moves an upstream from healthy to dead.
func (p *Pool) MarkDead(u *Upstream) {
	u.MarkDead()
	p.mu.Lock()
	old := p.loadHealthy()
	p.healthy.Store(removeFrom(old, u))
	p.dead = append(p.dead, u)
	p.mu.Unlock()
}

// Revive moves an upstream from dead to healthy with slow-start reset.
func (p *Pool) Revive(u *Upstream) {
	u.ResetForRevival()
	p.mu.Lock()
	p.dead = removeFrom(p.dead, u)
	old := p.loadHealthy()
	updated := make([]*Upstream, len(old)+1)
	copy(updated, old)
	updated[len(old)] = u
	p.healthy.Store(updated)
	p.mu.Unlock()
}

// RemoveDead permanently removes a dead upstream from the pool.
func (p *Pool) RemoveDead(u *Upstream) {
	p.mu.Lock()
	p.dead = removeFrom(p.dead, u)
	p.mu.Unlock()
}

// HealthyCount returns the number of healthy upstreams.
func (p *Pool) HealthyCount() int {
	return len(p.loadHealthy())
}

// DeadCount returns the number of dead upstreams.
func (p *Pool) DeadCount() int {
	p.mu.Lock()
	n := len(p.dead)
	p.mu.Unlock()
	return n
}

// loadHealthy performs a zero-alloc atomic load of the healthy slice.
func (p *Pool) loadHealthy() []*Upstream {
	v := p.healthy.Load()
	if v == nil {
		return nil
	}
	return v.([]*Upstream)
}

func removeFrom(slice []*Upstream, target *Upstream) []*Upstream {
	for i, u := range slice {
		if u == target {
			// Create a new slice to avoid mutating the old one
			// (which may still be visible to concurrent readers).
			updated := make([]*Upstream, 0, len(slice)-1)
			updated = append(updated, slice[:i]...)
			updated = append(updated, slice[i+1:]...)
			return updated
		}
	}
	return slice
}
