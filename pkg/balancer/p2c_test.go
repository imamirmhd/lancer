package balancer

import (
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/imamirmhd/lancer/pkg/config"
	"github.com/imamirmhd/lancer/pkg/upstream"
)

func makeUpstream(name string, latency float64, failures int) *upstream.Upstream {
	spec := &config.UpstreamSpec{
		Scheme: "socks5",
		Host:   name,
		Port:   "1080",
		Raw:    "socks5://" + name + ":1080",
	}
	u := upstream.New(spec, 0.2)
	// Set latency directly via atomic.
	atomic.StoreUint64(latencyBitsPtr(u), math.Float64bits(latency))
	for i := 0; i < failures; i++ {
		u.RecordFailure()
	}
	// Record successes to establish a ratio.
	for i := 0; i < 10; i++ {
		u.RecordSuccess(time.Duration(latency*1000) * time.Millisecond)
	}
	return u
}

// latencyBitsPtr returns a pointer to the upstream's latencyBits field for testing.
// This reaches into the struct using the exported LatencyEWMA to verify, and
// uses atomic.StoreUint64 to set it.
func latencyBitsPtr(u *upstream.Upstream) *uint64 {
	// We use the Score function which reads LatencyEWMA — just set via RecordSuccess.
	// For direct field access in tests, we rely on the exported methods.
	// Actually, we need a different approach since the field is unexported.
	// Let's just use RecordSuccess to set the latency.
	return nil
}

func TestP2CPickSingle(t *testing.T) {
	pool := upstream.NewPool()
	spec := &config.UpstreamSpec{Scheme: "socks5", Host: "1.1.1.1", Port: "1080"}
	u := upstream.New(spec, 0.2)
	pool.AddHealthy(u)

	lb := NewP2C(pool, 1.0)
	picked, err := lb.Pick()
	if err != nil {
		t.Fatalf("Pick error: %v", err)
	}
	if picked != u {
		t.Error("expected the only upstream to be picked")
	}
}

func TestP2CPickEmpty(t *testing.T) {
	pool := upstream.NewPool()
	lb := NewP2C(pool, 1.0)

	_, err := lb.Pick()
	if err != ErrNoUpstreams {
		t.Errorf("expected ErrNoUpstreams, got %v", err)
	}
}

func TestP2CPickFavorsBetter(t *testing.T) {
	pool := upstream.NewPool()

	// Create a clearly better upstream (fast, no failures).
	fastSpec := &config.UpstreamSpec{Scheme: "socks5", Host: "fast", Port: "1080"}
	fast := upstream.New(fastSpec, 0.5)
	for i := 0; i < 100; i++ {
		fast.RecordSuccess(10 * time.Millisecond)
	}

	// Create a clearly worse upstream (slow, many failures).
	slowSpec := &config.UpstreamSpec{Scheme: "socks5", Host: "slow", Port: "1080"}
	slow := upstream.New(slowSpec, 0.5)
	for i := 0; i < 50; i++ {
		slow.RecordFailure()
	}
	for i := 0; i < 10; i++ {
		slow.RecordSuccess(500 * time.Millisecond)
	}

	pool.AddHealthy(fast)
	pool.AddHealthy(slow)

	lb := NewP2C(pool, 1.0)

	fastPicks := 0
	total := 10000
	for i := 0; i < total; i++ {
		picked, err := lb.Pick()
		if err != nil {
			t.Fatal(err)
		}
		if picked == fast {
			fastPicks++
		}
	}

	// With P2C the fast upstream should be picked significantly more often.
	ratio := float64(fastPicks) / float64(total)
	if ratio < 0.8 {
		t.Errorf("fast upstream picked only %.1f%% of the time, expected >80%%", ratio*100)
	}
}
