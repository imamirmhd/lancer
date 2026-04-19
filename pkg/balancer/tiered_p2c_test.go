package balancer

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/imamirmhd/lancer/pkg/config"
	"github.com/imamirmhd/lancer/pkg/upstream"
)

func makeTieredCfg() config.TieredP2CConfig {
	cfg := config.TieredP2CConfig{
		LatencyExp:     2.0,
		SuccessRateExp: 1.0,
		LoadExp:        1.0,
		TierBoundaries: []float64{0.05, 0.2},
		TierWeights:    []float64{70, 20, 10},
	}
	cfg.Dynamic.SamplingWindow = 256
	cfg.Dynamic.RebalanceInterval = 60 // won't fire in tests
	cfg.Dynamic.ExploreRatio = 0.0     // disable exploration for deterministic tests
	cfg.Dynamic.MinLatencyExp = 1.0
	cfg.Dynamic.MaxLatencyExp = 4.0
	cfg.Dynamic.AdaptationRate = 0.1
	cfg.Dynamic.StabilityThresh = 0.05
	cfg.Dynamic.PercentileMethod = "p90"
	return cfg
}

func makeTestUpstream(name string, latencyMs float64) *upstream.Upstream {
	spec := &config.UpstreamSpec{
		Scheme: "socks5",
		Host:   name,
		Port:   "1080",
		Raw:    "socks5://" + name + ":1080",
	}
	u := upstream.New(spec, 0.5)
	// Record many successes to set a stable EWMA.
	for i := 0; i < 100; i++ {
		u.RecordSuccess(time.Duration(latencyMs) * time.Millisecond)
	}
	return u
}

func TestTieredP2CBasicPick(t *testing.T) {
	pool := upstream.NewPool()
	u := makeTestUpstream("single", 20)
	pool.AddHealthy(u)

	lb := NewTieredP2C(pool, makeTieredCfg())
	picked, err := lb.Pick()
	if err != nil {
		t.Fatalf("Pick error: %v", err)
	}
	if picked != u {
		t.Error("expected the only upstream to be picked")
	}
}

func TestTieredP2CEmptyPool(t *testing.T) {
	pool := upstream.NewPool()
	lb := NewTieredP2C(pool, makeTieredCfg())

	_, err := lb.Pick()
	if err != ErrNoUpstreams {
		t.Errorf("expected ErrNoUpstreams, got %v", err)
	}
}

func TestTieredP2CLatencyBias(t *testing.T) {
	pool := upstream.NewPool()

	fast := makeTestUpstream("fast", 10)   // 10ms → tier 0 (fast)
	mid := makeTestUpstream("mid", 100)    // 100ms → tier 1 (medium)
	slow := makeTestUpstream("slow", 500)  // 500ms → tier 2 (slow)

	pool.AddHealthy(fast)
	pool.AddHealthy(mid)
	pool.AddHealthy(slow)

	lb := NewTieredP2C(pool, makeTieredCfg())

	counts := map[string]int{"fast": 0, "mid": 0, "slow": 0}
	total := 20000
	for i := 0; i < total; i++ {
		picked, err := lb.Pick()
		if err != nil {
			t.Fatal(err)
		}
		counts[picked.Spec.Host]++
	}

	fastRatio := float64(counts["fast"]) / float64(total)
	slowRatio := float64(counts["slow"]) / float64(total)

	t.Logf("distribution: fast=%.1f%% mid=%.1f%% slow=%.1f%%",
		fastRatio*100,
		float64(counts["mid"])/float64(total)*100,
		slowRatio*100)

	if fastRatio < 0.40 {
		t.Errorf("fast upstream picked only %.1f%% of the time, expected >40%%", fastRatio*100)
	}
	if slowRatio > 0.20 {
		t.Errorf("slow upstream picked %.1f%% of the time, expected <20%%", slowRatio*100)
	}
}

func TestTieredP2CExploration(t *testing.T) {
	pool := upstream.NewPool()

	fast := makeTestUpstream("fast", 5)
	slow := makeTestUpstream("slow", 1000)

	pool.AddHealthy(fast)
	pool.AddHealthy(slow)

	cfg := makeTieredCfg()
	cfg.Dynamic.ExploreRatio = 0.10 // 10% exploration

	lb := NewTieredP2C(pool, cfg)

	slowPicks := 0
	total := 10000
	for i := 0; i < total; i++ {
		picked, err := lb.Pick()
		if err != nil {
			t.Fatal(err)
		}
		if picked == slow {
			slowPicks++
		}
	}

	slowRatio := float64(slowPicks) / float64(total)
	t.Logf("slow upstream picked %.1f%% (with 10%% exploration)", slowRatio*100)

	// With 10% exploration, slow should get at least ~5% of picks.
	if slowRatio < 0.03 {
		t.Errorf("slow upstream picked only %.1f%%, expected >=3%% with exploration", slowRatio*100)
	}
}

func TestTieredP2CMaxConns(t *testing.T) {
	pool := upstream.NewPool()

	a := makeTestUpstream("a", 10)
	b := makeTestUpstream("b", 10)

	pool.AddHealthy(a)
	pool.AddHealthy(b)

	cfg := makeTieredCfg()
	cfg.MaxConnsPerUpstream = 1

	// Saturate upstream 'a'.
	a.ConnAcquire()

	lb := NewTieredP2C(pool, cfg)

	bPicks := 0
	total := 5000
	for i := 0; i < total; i++ {
		picked, err := lb.Pick()
		if err != nil {
			t.Fatal(err)
		}
		if picked == b {
			bPicks++
		}
	}

	bRatio := float64(bPicks) / float64(total)
	t.Logf("b picked %.1f%% when a is at max conns", bRatio*100)

	if bRatio < 0.90 {
		t.Errorf("b should be picked >90%% when a is at max conns, got %.1f%%", bRatio*100)
	}
}

func TestTieredP2CFallbackToP2C(t *testing.T) {
	pool := upstream.NewPool()

	// All upstreams in the same tier with identical latencies → uniform P2C.
	a := makeTestUpstream("a", 10)
	b := makeTestUpstream("b", 10)
	c := makeTestUpstream("c", 10)

	pool.AddHealthy(a)
	pool.AddHealthy(b)
	pool.AddHealthy(c)

	lb := NewTieredP2C(pool, makeTieredCfg())

	counts := map[string]int{}
	total := 10000
	for i := 0; i < total; i++ {
		picked, err := lb.Pick()
		if err != nil {
			t.Fatal(err)
		}
		counts[picked.Spec.Host]++
	}

	// All should get picks (no starvation).
	for _, name := range []string{"a", "b", "c"} {
		if counts[name] < 100 {
			t.Errorf("upstream %s only picked %d times, expected significant share", name, counts[name])
		}
	}
}

func TestTieredP2CScoreFormula(t *testing.T) {
	pool := upstream.NewPool()
	cfg := makeTieredCfg()

	// Create two upstreams with known metrics.
	fast := makeTestUpstream("fast", 10)  // ~10ms EWMA
	slow := makeTestUpstream("slow", 500) // ~500ms EWMA

	pool.AddHealthy(fast)
	pool.AddHealthy(slow)

	lb := NewTieredP2C(pool, cfg)

	fastScore := lb.score(fast)
	slowScore := lb.score(slow)

	t.Logf("fast score=%.4f, slow score=%.4f, ratio=%.1f", fastScore, slowScore, fastScore/slowScore)

	if fastScore <= slowScore {
		t.Errorf("fast score (%.4f) should be > slow score (%.4f)", fastScore, slowScore)
	}

	// With latencyExp=2.0, the ratio should be roughly (500/10)^2 = 2500x.
	ratio := fastScore / slowScore
	if ratio < 100 {
		t.Errorf("score ratio (%.1f) too low for latencyExp=2, expected >100", ratio)
	}
}

func TestTieredP2CRewardInfluence(t *testing.T) {
	pool := upstream.NewPool()

	a := makeTestUpstream("a", 10)
	b := makeTestUpstream("b", 10)

	pool.AddHealthy(a)
	pool.AddHealthy(b)

	// Heavily penalize 'a'.
	for i := 0; i < 50; i++ {
		a.RecordReward(-0.05)
	}

	lb := NewTieredP2C(pool, makeTieredCfg())

	bPicks := 0
	total := 5000
	for i := 0; i < total; i++ {
		picked, err := lb.Pick()
		if err != nil {
			t.Fatal(err)
		}
		if picked == b {
			bPicks++
		}
	}

	bRatio := float64(bPicks) / float64(total)
	t.Logf("b picked %.1f%% when a has low reward", bRatio*100)

	if bRatio < 0.80 {
		t.Errorf("b should be picked >80%% when a is penalized, got %.1f%%", bRatio*100)
	}
}

// --- Percentile tracker tests ---

func TestPercentileBasic(t *testing.T) {
	pt := NewPercentileTracker(100)

	// Record values 1..100.
	for i := 1; i <= 100; i++ {
		pt.Record(float64(i))
	}

	p50 := pt.Percentile(0.50)
	p90 := pt.Percentile(0.90)
	p95 := pt.Percentile(0.95)

	if math.Abs(p50-50) > 2 {
		t.Errorf("p50 = %.1f, expected ~50", p50)
	}
	if math.Abs(p90-90) > 2 {
		t.Errorf("p90 = %.1f, expected ~90", p90)
	}
	if math.Abs(p95-95) > 2 {
		t.Errorf("p95 = %.1f, expected ~95", p95)
	}
}

func TestPercentileRingWrap(t *testing.T) {
	pt := NewPercentileTracker(10)

	// Write 20 values; the ring should only contain the last 10 (11..20).
	for i := 1; i <= 20; i++ {
		pt.Record(float64(i))
	}

	if pt.Count() != 10 {
		t.Errorf("count = %d, want 10", pt.Count())
	}

	p50 := pt.Percentile(0.50)
	// Median of [11..20] = 15.5, nearest rank → 15 or 16.
	if p50 < 14 || p50 > 17 {
		t.Errorf("p50 after wrap = %.1f, expected ~15-16", p50)
	}
}

func TestPercentileConcurrent(t *testing.T) {
	pt := NewPercentileTracker(256)

	var wg sync.WaitGroup
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				pt.Record(float64(i))
			}
		}()
	}
	wg.Wait()

	if pt.Count() != 256 {
		// 1000 writes into 256-cap ring.
		t.Errorf("count = %d, want 256", pt.Count())
	}

	// Just verify no panic on read.
	_ = pt.Percentile(0.90)
}

func TestPercentileEmpty(t *testing.T) {
	pt := NewPercentileTracker(10)
	if pt.Percentile(0.50) != 0 {
		t.Error("expected 0 for empty tracker")
	}
}

// --- Upstream reward tests ---

func TestRewardTracking(t *testing.T) {
	spec := &config.UpstreamSpec{
		Scheme: "socks5",
		Host:   "test",
		Port:   "1080",
	}
	u := upstream.New(spec, 0.2)

	if u.Reward() != 1.0 {
		t.Errorf("initial reward = %f, want 1.0", u.Reward())
	}

	u.RecordReward(0.5)
	if math.Abs(u.Reward()-1.5) > 0.001 {
		t.Errorf("reward after +0.5 = %f, want 1.5", u.Reward())
	}

	u.RecordReward(1.0) // should clamp to 2.0
	if u.Reward() != 2.0 {
		t.Errorf("reward should clamp to 2.0, got %f", u.Reward())
	}

	// Drive it down past floor.
	for i := 0; i < 100; i++ {
		u.RecordReward(-0.1)
	}
	if u.Reward() != 0.01 {
		t.Errorf("reward should clamp to 0.01, got %f", u.Reward())
	}
}

func TestRewardConcurrent(t *testing.T) {
	spec := &config.UpstreamSpec{
		Scheme: "socks5",
		Host:   "test",
		Port:   "1080",
	}
	u := upstream.New(spec, 0.2)

	var wg sync.WaitGroup
	for g := 0; g < 10; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				u.RecordReward(0.001)
			}
		}()
	}
	wg.Wait()

	r := u.Reward()
	if r < 1.0 || r > 2.0 {
		t.Errorf("reward after concurrent updates = %f, expected in [1.0, 2.0]", r)
	}
}

func TestRewardResetOnRevival(t *testing.T) {
	spec := &config.UpstreamSpec{
		Scheme: "socks5",
		Host:   "test",
		Port:   "1080",
	}
	u := upstream.New(spec, 0.2)

	u.RecordReward(0.5) // reward = 1.5
	u.MarkDead()
	u.ResetForRevival()

	if u.Reward() != 1.0 {
		t.Errorf("reward after revival = %f, want 1.0", u.Reward())
	}
}

// --- Dynamic tuning test ---

func TestDynamicTunerAdjustsExponent(t *testing.T) {
	pool := upstream.NewPool()

	fast := makeTestUpstream("fast", 10)
	slow := makeTestUpstream("slow", 1000)

	pool.AddHealthy(fast)
	pool.AddHealthy(slow)

	cfg := makeTieredCfg()
	cfg.Dynamic.Enabled = true
	cfg.Dynamic.AutoTiers = false // test exponent adjustment only

	lb := NewTieredP2C(pool, cfg)

	// Record enough latency samples to enable tuning.
	for i := 0; i < 50; i++ {
		lb.RecordLatency(fast, 10*time.Millisecond)
		lb.RecordLatency(slow, 1000*time.Millisecond)
	}

	initialExp := math.Float64frombits(atomic.LoadUint64(&lb.latencyExp))

	// Manually trigger a tuner tick.
	lb.tunerTick()

	newExp := math.Float64frombits(atomic.LoadUint64(&lb.latencyExp))
	t.Logf("exponent: %.2f → %.2f", initialExp, newExp)

	// With large spread (1000/10 = 100x), exponent should increase.
	if newExp <= initialExp {
		t.Errorf("expected exponent to increase from %.2f, got %.2f", initialExp, newExp)
	}
}
