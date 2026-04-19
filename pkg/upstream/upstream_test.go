package upstream

import (
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/imamirmhd/lancer/pkg/config"
)

func makeSpec(addr string) *config.UpstreamSpec {
	return &config.UpstreamSpec{
		Scheme: "socks5",
		Host:   addr,
		Port:   "1080",
		Raw:    "socks5://" + addr + ":1080",
	}
}

func TestNewUpstreamDefaults(t *testing.T) {
	u := New(makeSpec("1.1.1.1"), 0.2)

	if u.State() != StateHealthy {
		t.Errorf("initial state = %d, want %d (healthy)", u.State(), StateHealthy)
	}
	if u.ActiveConns() != 0 {
		t.Errorf("initial activeConns = %d, want 0", u.ActiveConns())
	}
	if u.SuccessRate() != 1.0 {
		t.Errorf("initial success rate = %f, want 1.0", u.SuccessRate())
	}
	if u.Weight() != 1.0 {
		t.Errorf("initial weight = %f, want 1.0", u.Weight())
	}
	// Initial latency should be 0.1s (100ms).
	if math.Abs(u.LatencyEWMA()-0.1) > 0.001 {
		t.Errorf("initial latency = %f, want 0.1", u.LatencyEWMA())
	}
}

func TestRecordSuccessUpdatesEWMA(t *testing.T) {
	u := New(makeSpec("1.1.1.1"), 0.5) // alpha=0.5 for easy math

	// Initial latency = 0.1s. Record 0.3s.
	// New = 0.5 * 0.3 + 0.5 * 0.1 = 0.2
	u.RecordSuccess(300 * time.Millisecond)

	expected := 0.2
	got := u.LatencyEWMA()
	if math.Abs(got-expected) > 0.001 {
		t.Errorf("EWMA after record = %f, want %f", got, expected)
	}

	if u.SuccessRate() != 1.0 {
		t.Errorf("success rate = %f, want 1.0", u.SuccessRate())
	}
}

func TestRecordFailure(t *testing.T) {
	u := New(makeSpec("1.1.1.1"), 0.2)

	u.RecordFailure()
	u.RecordFailure()

	if u.ConsecutiveFails() != 2 {
		t.Errorf("consecutive fails = %d, want 2", u.ConsecutiveFails())
	}
	if u.SuccessRate() != 0.0 {
		t.Errorf("success rate = %f, want 0.0", u.SuccessRate())
	}

	// Success should reset consecutive fails.
	u.RecordSuccess(50 * time.Millisecond)
	if u.ConsecutiveFails() != 0 {
		t.Errorf("consecutive fails after success = %d, want 0", u.ConsecutiveFails())
	}
}

func TestConnAcquireRelease(t *testing.T) {
	u := New(makeSpec("1.1.1.1"), 0.2)

	u.ConnAcquire()
	u.ConnAcquire()
	if u.ActiveConns() != 2 {
		t.Errorf("active conns = %d, want 2", u.ActiveConns())
	}

	u.ConnRelease()
	if u.ActiveConns() != 1 {
		t.Errorf("active conns after release = %d, want 1", u.ActiveConns())
	}
}

func TestScoreOrdering(t *testing.T) {
	// fast upstream: low latency, high success rate.
	fast := New(makeSpec("fast"), 0.2)
	atomic.StoreUint64(&fast.latencyBits, math.Float64bits(0.01))
	fast.RecordSuccess(10 * time.Millisecond)

	// slow upstream: high latency, some failures.
	slow := New(makeSpec("slow"), 0.2)
	atomic.StoreUint64(&slow.latencyBits, math.Float64bits(0.5))
	slow.RecordFailure()
	slow.RecordSuccess(500 * time.Millisecond)

	fastScore := fast.Score(1.0)
	slowScore := slow.Score(1.0)

	if fastScore <= slowScore {
		t.Errorf("fast score (%f) should be > slow score (%f)", fastScore, slowScore)
	}
}

func TestMarkDeadAndRevive(t *testing.T) {
	u := New(makeSpec("1.1.1.1"), 0.2)

	u.MarkDead()
	if u.State() != StateDead {
		t.Errorf("state after MarkDead = %d, want %d", u.State(), StateDead)
	}
	if u.DeadSince().IsZero() {
		t.Error("DeadSince should not be zero after MarkDead")
	}

	u.ResetForRevival()
	if u.State() != StateHealthy {
		t.Errorf("state after ResetForRevival = %d, want %d", u.State(), StateHealthy)
	}
	if u.Weight() >= 0.5 {
		t.Errorf("weight after revival = %f, should be low (slow start)", u.Weight())
	}
}

func TestRampWeight(t *testing.T) {
	u := New(makeSpec("1.1.1.1"), 0.2)
	u.ResetForRevival() // weight = 0.1

	for i := 0; i < 20; i++ {
		u.RampWeight(0.1)
	}
	if u.Weight() != 1.0 {
		t.Errorf("weight after full ramp = %f, want 1.0", u.Weight())
	}
}
