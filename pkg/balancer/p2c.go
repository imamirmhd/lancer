// Package balancer implements upstream selection algorithms.
package balancer

import (
	"errors"
	"math/rand/v2"

	"github.com/imamirmhd/lancer/pkg/upstream"
)

// ErrNoUpstreams is returned when no healthy upstreams are available.
var ErrNoUpstreams = errors.New("balancer: no healthy upstreams available")

// Balancer selects an upstream for a new connection.
type Balancer interface {
	Pick() (*upstream.Upstream, error)
}

// P2C implements the Power of Two Choices algorithm.
type P2C struct {
	pool        *upstream.Pool
	loadPenalty float64
}

// NewP2C creates a P2C balancer.
func NewP2C(pool *upstream.Pool, loadPenalty float64) *P2C {
	return &P2C{
		pool:        pool,
		loadPenalty: loadPenalty,
	}
}

// Pick selects the best of two randomly chosen healthy upstreams.
func (b *P2C) Pick() (*upstream.Upstream, error) {
	healthy := b.pool.Healthy()
	n := len(healthy)

	switch n {
	case 0:
		return nil, ErrNoUpstreams
	case 1:
		return healthy[0], nil
	}

	// Sample two distinct indices.
	i := rand.IntN(n)
	j := rand.IntN(n - 1)
	if j >= i {
		j++
	}

	a, bUp := healthy[i], healthy[j]
	if a.Score(b.loadPenalty) >= bUp.Score(b.loadPenalty) {
		return a, nil
	}
	return bUp, nil
}
