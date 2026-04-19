// Package upstream manages upstream proxy state with lock-free atomic metrics.
package upstream

import (
	"math"
	"sync/atomic"
	"time"

	"github.com/imamirmhd/lancer/pkg/config"
)

// Health state constants.
const (
	StateHealthy   int32 = 0
	StateUnhealthy int32 = 1
	StateDead      int32 = 2
)

// Upstream represents a single upstream proxy with its runtime metrics.
// All hot-path fields use atomic operations to avoid locking.
type Upstream struct {
	Spec *config.UpstreamSpec

	// Latency EWMA stored as float64 bits in a uint64 for atomic access.
	latencyBits uint64

	// Active connections counter.
	activeConns int64

	// Rolling success/failure counters.
	successes int64
	failures  int64

	// Health state: StateHealthy, StateUnhealthy, StateDead.
	state int32

	// Consecutive health-check failures.
	consecutiveFails int32

	// Dead-state bookkeeping.
	deadSince  int64 // unix timestamp
	deadCycles int32

	// Slow-start weight (0.0–1.0), stored as float64 bits.
	weightBits uint64

	// Reinforcement reward factor, stored as float64 bits.
	// Starts at 1.0; incremented on relay success, decremented on failure.
	rewardBits uint64

	// EWMA smoothing factor.
	alpha float64
}

// New creates a new Upstream from a spec.
func New(spec *config.UpstreamSpec, alpha float64) *Upstream {
	u := &Upstream{
		Spec:  spec,
		alpha: alpha,
	}
	// Initialize latency to 100ms, weight to 1.0, and reward to 1.0.
	atomic.StoreUint64(&u.latencyBits, math.Float64bits(0.1))
	atomic.StoreUint64(&u.weightBits, math.Float64bits(1.0))
	atomic.StoreUint64(&u.rewardBits, math.Float64bits(1.0))
	return u
}

// --- Metric accessors (all lock-free) ---

// LatencyEWMA returns the current smoothed latency in seconds.
func (u *Upstream) LatencyEWMA() float64 {
	return math.Float64frombits(atomic.LoadUint64(&u.latencyBits))
}

// ActiveConns returns the current active connection count.
func (u *Upstream) ActiveConns() int64 {
	return atomic.LoadInt64(&u.activeConns)
}

// SuccessRate returns the ratio of successes to total attempts.
// Returns 1.0 if no attempts yet.
func (u *Upstream) SuccessRate() float64 {
	s := atomic.LoadInt64(&u.successes)
	f := atomic.LoadInt64(&u.failures)
	total := s + f
	if total == 0 {
		return 1.0
	}
	return float64(s) / float64(total)
}

// Weight returns the slow-start weight (0.0–1.0).
func (u *Upstream) Weight() float64 {
	return math.Float64frombits(atomic.LoadUint64(&u.weightBits))
}

// Reward returns the reinforcement reward factor.
func (u *Upstream) Reward() float64 {
	return math.Float64frombits(atomic.LoadUint64(&u.rewardBits))
}

// State returns the current health state.
func (u *Upstream) State() int32 {
	return atomic.LoadInt32(&u.state)
}

// ConsecutiveFails returns the number of consecutive health-check failures.
func (u *Upstream) ConsecutiveFails() int32 {
	return atomic.LoadInt32(&u.consecutiveFails)
}

// DeadSince returns the unix timestamp when the upstream was marked dead.
func (u *Upstream) DeadSince() time.Time {
	ts := atomic.LoadInt64(&u.deadSince)
	if ts == 0 {
		return time.Time{}
	}
	return time.Unix(ts, 0)
}

// DeadCycles returns the number of failed recovery attempts.
func (u *Upstream) DeadCycles() int32 {
	return atomic.LoadInt32(&u.deadCycles)
}

// --- Metric mutators ---

// RecordSuccess updates EWMA latency and increments the success counter.
func (u *Upstream) RecordSuccess(latency time.Duration) {
	lat := latency.Seconds()
	for {
		old := atomic.LoadUint64(&u.latencyBits)
		oldLat := math.Float64frombits(old)
		newLat := u.alpha*lat + (1-u.alpha)*oldLat
		if atomic.CompareAndSwapUint64(&u.latencyBits, old, math.Float64bits(newLat)) {
			break
		}
	}
	atomic.AddInt64(&u.successes, 1)
	atomic.StoreInt32(&u.consecutiveFails, 0)
}

// RecordFailure increments the failure counter and consecutive fail count.
func (u *Upstream) RecordFailure() {
	atomic.AddInt64(&u.failures, 1)
	atomic.AddInt32(&u.consecutiveFails, 1)
}

// ConnAcquire atomically increments the active connection counter.
func (u *Upstream) ConnAcquire() {
	atomic.AddInt64(&u.activeConns, 1)
}

// ConnRelease atomically decrements the active connection counter.
func (u *Upstream) ConnRelease() {
	atomic.AddInt64(&u.activeConns, -1)
}

// SetState atomically sets the health state.
func (u *Upstream) SetState(s int32) {
	atomic.StoreInt32(&u.state, s)
}

// MarkDead transitions the upstream to dead state with a timestamp.
func (u *Upstream) MarkDead() {
	atomic.StoreInt32(&u.state, StateDead)
	atomic.StoreInt64(&u.deadSince, time.Now().Unix())
}

// IncrementDeadCycles increments the dead recovery cycle counter.
func (u *Upstream) IncrementDeadCycles() int32 {
	return atomic.AddInt32(&u.deadCycles, 1)
}

// ResetForRevival resets metrics for a revived upstream and applies slow-start.
func (u *Upstream) ResetForRevival() {
	atomic.StoreInt32(&u.state, StateHealthy)
	atomic.StoreInt32(&u.consecutiveFails, 0)
	atomic.StoreInt32(&u.deadCycles, 0)
	atomic.StoreInt64(&u.deadSince, 0)
	// Start with low weight for slow-start ramp-up.
	atomic.StoreUint64(&u.weightBits, math.Float64bits(0.1))
	// Reset reward to neutral.
	atomic.StoreUint64(&u.rewardBits, math.Float64bits(1.0))
}

// RampWeight gradually increases weight toward 1.0.
func (u *Upstream) RampWeight(step float64) {
	for {
		old := atomic.LoadUint64(&u.weightBits)
		w := math.Float64frombits(old)
		w += step
		if w > 1.0 {
			w = 1.0
		}
		if atomic.CompareAndSwapUint64(&u.weightBits, old, math.Float64bits(w)) {
			break
		}
	}
}

// Score computes the upstream selection score.
// Higher score = better candidate.
// score = successRate * weight * (1 / latency) * (1 / (1 + activeConns * loadPenalty))
func (u *Upstream) Score(loadPenalty float64) float64 {
	sr := u.SuccessRate()
	w := u.Weight()
	lat := u.LatencyEWMA()
	if lat <= 0 {
		lat = 0.001 // floor to 1ms
	}
	conns := float64(u.ActiveConns())
	if conns < 0 {
		conns = 0
	}

	return sr * w * (1.0 / lat) * (1.0 / (1.0 + conns*loadPenalty))
}

// RecordReward atomically adjusts the reinforcement reward factor.
// Positive delta increases future selection probability; negative decreases it.
// The reward is clamped to [0.01, 2.0].
func (u *Upstream) RecordReward(delta float64) {
	for {
		old := atomic.LoadUint64(&u.rewardBits)
		r := math.Float64frombits(old) + delta
		if r < 0.01 {
			r = 0.01
		}
		if r > 2.0 {
			r = 2.0
		}
		if atomic.CompareAndSwapUint64(&u.rewardBits, old, math.Float64bits(r)) {
			return
		}
	}
}
