package balancer

import (
	"math"
	"sort"
	"sync/atomic"
)

// PercentileTracker is a lock-free ring buffer for latency samples.
// It supports concurrent recording and periodic percentile queries.
type PercentileTracker struct {
	buf  []uint64 // float64 bits stored atomically
	size int
	idx  int64 // monotonically increasing write index
}

// NewPercentileTracker creates a tracker with the given capacity.
func NewPercentileTracker(size int) *PercentileTracker {
	if size <= 0 {
		size = 256
	}
	return &PercentileTracker{
		buf:  make([]uint64, size),
		size: size,
	}
}

// Record stores a latency sample (in seconds) into the ring buffer.
func (pt *PercentileTracker) Record(latency float64) {
	i := atomic.AddInt64(&pt.idx, 1) - 1
	slot := int(i) % pt.size
	atomic.StoreUint64(&pt.buf[slot], math.Float64bits(latency))
}

// Count returns the number of samples recorded so far (capped at capacity).
func (pt *PercentileTracker) Count() int {
	n := int(atomic.LoadInt64(&pt.idx))
	if n > pt.size {
		return pt.size
	}
	return n
}

// Percentile returns the p-th percentile (0.0–1.0) from the current samples.
// This takes a snapshot and does a partial sort, so it is NOT for the hot path.
// Returns 0 if no samples are available.
func (pt *PercentileTracker) Percentile(p float64) float64 {
	n := pt.Count()
	if n == 0 {
		return 0
	}

	// Snapshot current samples.
	snap := make([]float64, n)
	total := int(atomic.LoadInt64(&pt.idx))
	start := 0
	if total > pt.size {
		start = total - pt.size
	}
	for i := 0; i < n; i++ {
		slot := (start + i) % pt.size
		bits := atomic.LoadUint64(&pt.buf[slot])
		snap[i] = math.Float64frombits(bits)
	}

	sort.Float64s(snap)

	// Nearest-rank method.
	rank := int(math.Ceil(p * float64(n)))
	if rank <= 0 {
		rank = 1
	}
	if rank > n {
		rank = n
	}
	return snap[rank-1]
}

// Median returns p50.
func (pt *PercentileTracker) Median() float64 {
	return pt.Percentile(0.50)
}

// P90 returns the 90th percentile.
func (pt *PercentileTracker) P90() float64 {
	return pt.Percentile(0.90)
}

// P95 returns the 95th percentile.
func (pt *PercentileTracker) P95() float64 {
	return pt.Percentile(0.95)
}
