package balancer

import (
	"context"
	"log"
	"math"
	"math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/imamirmhd/lancer/pkg/config"
	"github.com/imamirmhd/lancer/pkg/upstream"
)

// tier represents a latency tier with its member upstreams and cumulative weight.
type tier struct {
	upstreams []*upstream.Upstream
	weight    float64
}

// tierSnapshot is an atomically-swapped view of the current tier state.
type tierSnapshot struct {
	tiers      []tier
	cumWeights []float64 // cumulative weights for O(1) weighted selection
	totalW     float64
}

// TieredP2C implements the latency-biased tiered Power of Two Choices algorithm.
type TieredP2C struct {
	pool *upstream.Pool
	cfg  config.TieredP2CConfig

	// Atomically-swapped tier snapshot for lock-free hot-path reads.
	snapshot atomic.Value // stores *tierSnapshot

	// Dynamic tuning state (written only by the tuning goroutine).
	latencyExp    uint64 // float64 bits, atomic
	successRateExp uint64
	loadExp       uint64

	// Per-upstream percentile trackers, keyed by upstream pointer.
	trackersMu sync.RWMutex
	trackers   map[*upstream.Upstream]*PercentileTracker

	// Pool-wide aggregate tracker.
	poolTracker *PercentileTracker
}

// NewTieredP2C creates a new tiered P2C balancer.
func NewTieredP2C(pool *upstream.Pool, cfg config.TieredP2CConfig) *TieredP2C {
	tp := &TieredP2C{
		pool:        pool,
		cfg:         cfg,
		trackers:    make(map[*upstream.Upstream]*PercentileTracker),
		poolTracker: NewPercentileTracker(cfg.Dynamic.SamplingWindow),
	}

	// Store initial exponents atomically.
	atomic.StoreUint64(&tp.latencyExp, math.Float64bits(cfg.LatencyExp))
	atomic.StoreUint64(&tp.successRateExp, math.Float64bits(cfg.SuccessRateExp))
	atomic.StoreUint64(&tp.loadExp, math.Float64bits(cfg.LoadExp))

	// Build initial tier snapshot.
	tp.rebuildTiers()

	return tp
}

// getExponents returns current exponents (may be dynamically adjusted).
func (tp *TieredP2C) getExponents() (latExp, srExp, loadExp float64) {
	latExp = math.Float64frombits(atomic.LoadUint64(&tp.latencyExp))
	srExp = math.Float64frombits(atomic.LoadUint64(&tp.successRateExp))
	loadExp = math.Float64frombits(atomic.LoadUint64(&tp.loadExp))
	return
}

// score computes the non-linear selection score for an upstream.
// score = (sr^srExp) * weight * reward * (1 / lat^latExp) * (1 / (1+conns)^loadExp)
func (tp *TieredP2C) score(u *upstream.Upstream) float64 {
	latExp, srExp, loadExp := tp.getExponents()

	sr := u.SuccessRate()
	w := u.Weight()
	reward := u.Reward()
	lat := u.LatencyEWMA()
	if lat <= 0 {
		lat = 0.001
	}
	conns := float64(u.ActiveConns())
	if conns < 0 {
		conns = 0
	}

	// Apply max conns hard cap: if at limit, score drops to near-zero.
	if tp.cfg.MaxConnsPerUpstream > 0 && int(conns) >= tp.cfg.MaxConnsPerUpstream {
		return 1e-9
	}

	srFactor := math.Pow(sr, srExp)
	latFactor := 1.0 / math.Pow(lat, latExp)
	loadFactor := 1.0 / math.Pow(1.0+conns, loadExp)

	return srFactor * w * reward * latFactor * loadFactor
}

// Pick selects an upstream using tiered P2C with optional exploration.
func (tp *TieredP2C) Pick() (*upstream.Upstream, error) {
	healthy := tp.pool.Healthy()
	n := len(healthy)

	switch n {
	case 0:
		return nil, ErrNoUpstreams
	case 1:
		return healthy[0], nil
	}

	// --- Exploration: with small probability, pick a random upstream ---
	if tp.cfg.Dynamic.ExploreRatio > 0 && rand.Float64() < tp.cfg.Dynamic.ExploreRatio {
		return healthy[rand.IntN(n)], nil
	}

	// --- Tier-based selection ---
	snap := tp.loadSnapshot()
	if snap != nil && len(snap.tiers) > 1 && snap.totalW > 0 {
		// Weighted random tier selection.
		r := rand.Float64() * snap.totalW
		tierIdx := sort.SearchFloat64s(snap.cumWeights, r)
		if tierIdx >= len(snap.tiers) {
			tierIdx = len(snap.tiers) - 1
		}

		chosen := snap.tiers[tierIdx]
		if len(chosen.upstreams) >= 2 {
			return tp.p2cFrom(chosen.upstreams), nil
		}
		if len(chosen.upstreams) == 1 {
			return chosen.upstreams[0], nil
		}
		// Empty tier — fall through to global P2C.
	}

	// Fallback: global P2C across all healthy upstreams.
	return tp.p2cFrom(healthy), nil
}

// p2cFrom picks the better of two random candidates from the given slice.
func (tp *TieredP2C) p2cFrom(ups []*upstream.Upstream) *upstream.Upstream {
	n := len(ups)
	if n == 1 {
		return ups[0]
	}

	i := rand.IntN(n)
	j := rand.IntN(n - 1)
	if j >= i {
		j++
	}

	a, b := ups[i], ups[j]
	if tp.score(a) >= tp.score(b) {
		return a
	}
	return b
}

// RecordLatency records a latency sample for both the upstream and pool-wide tracker.
func (tp *TieredP2C) RecordLatency(u *upstream.Upstream, latency time.Duration) {
	lat := latency.Seconds()
	tp.poolTracker.Record(lat)

	tp.trackersMu.RLock()
	t, ok := tp.trackers[u]
	tp.trackersMu.RUnlock()

	if !ok {
		tp.trackersMu.Lock()
		t, ok = tp.trackers[u]
		if !ok {
			t = NewPercentileTracker(tp.cfg.Dynamic.SamplingWindow)
			tp.trackers[u] = t
		}
		tp.trackersMu.Unlock()
	}
	t.Record(lat)
}

// --- Tier management ---

func (tp *TieredP2C) loadSnapshot() *tierSnapshot {
	v := tp.snapshot.Load()
	if v == nil {
		return nil
	}
	return v.(*tierSnapshot)
}

// rebuildTiers assigns healthy upstreams to tiers based on current latency EWMA
// and the configured (or dynamically-computed) tier boundaries.
func (tp *TieredP2C) rebuildTiers() {
	healthy := tp.pool.Healthy()
	if len(healthy) == 0 {
		tp.snapshot.Store(&tierSnapshot{})
		return
	}

	boundaries := tp.cfg.TierBoundaries
	weights := tp.cfg.TierWeights
	numTiers := len(boundaries) + 1

	// Ensure weights slice matches number of tiers.
	if len(weights) < numTiers {
		w := make([]float64, numTiers)
		copy(w, weights)
		for i := len(weights); i < numTiers; i++ {
			w[i] = 1.0
		}
		weights = w
	}

	// Bucket upstreams.
	tiers := make([]tier, numTiers)
	for _, u := range healthy {
		lat := u.LatencyEWMA()
		idx := 0
		for idx < len(boundaries) && lat >= boundaries[idx] {
			idx++
		}
		tiers[idx].upstreams = append(tiers[idx].upstreams, u)
	}

	// Assign weights only to non-empty tiers.
	var cumWeights []float64
	var totalW float64
	for i := range tiers {
		if len(tiers[i].upstreams) > 0 {
			tiers[i].weight = weights[i]
		} else {
			tiers[i].weight = 0
		}
		totalW += tiers[i].weight
		cumWeights = append(cumWeights, totalW)
	}

	tp.snapshot.Store(&tierSnapshot{
		tiers:      tiers,
		cumWeights: cumWeights,
		totalW:     totalW,
	})
}

// --- Dynamic tuning engine ---

// RunTuner starts the background dynamic tuning goroutine.
// It rebuilds tiers, adjusts exponents, and optionally recomputes boundaries.
// Blocks until ctx is cancelled.
func (tp *TieredP2C) RunTuner(ctx context.Context) {
	interval := time.Duration(tp.cfg.Dynamic.RebalanceInterval) * time.Second
	if interval <= 0 {
		interval = 10 * time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tp.tunerTick()
		}
	}
}

func (tp *TieredP2C) tunerTick() {
	// Always rebuild tiers from current pool state.
	if tp.cfg.Dynamic.AutoTiers {
		tp.autoComputeBoundaries()
	}
	tp.rebuildTiers()

	if !tp.cfg.Dynamic.Enabled {
		return
	}

	// Adaptive latency exponent based on latency spread.
	tp.adaptLatencyExponent()
}

// autoComputeBoundaries recomputes tier boundaries from percentile data.
func (tp *TieredP2C) autoComputeBoundaries() {
	if tp.poolTracker.Count() < 10 {
		return // not enough data
	}

	p50 := tp.poolTracker.Median()
	p90 := tp.poolTracker.P90()

	if p50 <= 0 || p90 <= 0 || p90 <= p50 {
		return
	}

	// Set boundaries at p50 and p90.
	tp.cfg.TierBoundaries = []float64{p50, p90}
}

// adaptLatencyExponent adjusts the latency exponent based on the latency spread
// (ratio of p90 to p50). Large spread → raise exponent; small spread → lower it.
func (tp *TieredP2C) adaptLatencyExponent() {
	if tp.poolTracker.Count() < 10 {
		return
	}

	p50 := tp.poolTracker.Median()
	p90 := tp.poolTracker.P90()
	if p50 <= 0 {
		return
	}

	spread := p90 / p50
	currentExp := math.Float64frombits(atomic.LoadUint64(&tp.latencyExp))
	rate := tp.cfg.Dynamic.AdaptationRate
	thresh := tp.cfg.Dynamic.StabilityThresh

	var targetExp float64
	if spread > 3.0 {
		// Large spread: favor fast nodes more aggressively.
		targetExp = currentExp + rate
	} else if spread < 1.5 {
		// Low spread: relax toward uniform distribution.
		targetExp = currentExp - rate
	} else {
		return // within stable range, no change.
	}

	// Clamp.
	targetExp = math.Max(tp.cfg.Dynamic.MinLatencyExp, math.Min(tp.cfg.Dynamic.MaxLatencyExp, targetExp))

	// Only apply if delta exceeds stability threshold.
	if math.Abs(targetExp-currentExp) < thresh {
		return
	}

	atomic.StoreUint64(&tp.latencyExp, math.Float64bits(targetExp))
	log.Printf("[tiered-p2c] adjusted latency exponent: %.2f → %.2f (spread=%.2f)", currentExp, targetExp, spread)
}
