// Package config handles loading and validating the application configuration.
package config

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
)

// Config is the top-level application configuration.
type Config struct {
	Listen     ListenConfig     `json:"listen"`
	Upstream   UpstreamConfig   `json:"upstream"`
	Probe      ProbeConfig      `json:"probe"`
	Balancer   BalancerConfig   `json:"balancer"`
	Connection ConnectionConfig `json:"connection"`
	Retry      RetryConfig      `json:"retry"`
	Tuning     TuningConfig     `json:"tuning"`
}

// ListenConfig holds the server listener address.
type ListenConfig struct {
	Address string `json:"address"`
	Port    int    `json:"port"`
}

// ListenAddr returns "address:port" for use with net.Listen.
func (l ListenConfig) ListenAddr() string {
	return net.JoinHostPort(l.Address, strconv.Itoa(l.Port))
}

// UpstreamConfig holds the path to the upstream proxy list file.
type UpstreamConfig struct {
	File string `json:"file"`
}

// ProbeConfig groups all health-check and dead-state settings.
type ProbeConfig struct {
	Interval    int             `json:"interval"`    // seconds between check rounds
	Timeout     int             `json:"timeout"`     // dial timeout per check (seconds)
	Concurrency int            `json:"concurrency"` // max concurrent checks
	Ping        PingConfig      `json:"ping"`
	DeadState   DeadStateConfig `json:"dead_state"`
}

// PingConfig controls the HTTP probe used for health checks.
type PingConfig struct {
	URL      string `json:"url"`       // URL to GET through upstream (e.g. "https://google.com/generate_204")
	Status   int    `json:"status"`    // expected HTTP status code
	MaxFails int    `json:"max_fails"` // consecutive failures before marking dead
}

// DeadStateConfig controls dead-upstream handling.
type DeadStateConfig struct {
	ReviveIntervalSeconds int `json:"revive_interval_seconds"`
	RemoveAfterCycles     int `json:"remove_after_cycles"`
}

// BalancerConfig controls the load-balancing algorithm.
type BalancerConfig struct {
	Algorithm string          `json:"algorithm"`
	Metrics   MetricsConfig   `json:"metrics"`
	Tiered    TieredP2CConfig `json:"tiered"`
}

// MetricsConfig tunes the scoring function.
type MetricsConfig struct {
	EWMAAlpha   float64 `json:"ewma_alpha"`
	LoadPenalty float64 `json:"load_penalty"`
}

// TieredP2CConfig holds all parameters for the latency-biased tiered P2C balancer.
type TieredP2CConfig struct {
	// Static tuning knobs.
	LatencyExp          float64   `json:"latency_exp"`            // non-linear latency exponent (default 2.0)
	SuccessRateExp      float64   `json:"success_rate_exp"`       // success-rate exponent (default 1.0)
	LoadExp             float64   `json:"load_exp"`               // load penalty exponent (default 1.0)
	TierBoundaries      []float64 `json:"tier_boundaries"`        // latency thresholds in seconds e.g. [0.05, 0.2]
	TierWeights         []float64 `json:"tier_weights"`           // relative traffic share per tier e.g. [70, 20, 10]
	MaxConnsPerUpstream int       `json:"max_conns_per_upstream"` // hard cap (0 = unlimited)

	// Dynamic tuning.
	Dynamic DynamicTuningConfig `json:"dynamic"`
}

// DynamicTuningConfig controls adaptive parameter adjustment at runtime.
type DynamicTuningConfig struct {
	Enabled           bool    `json:"enabled"`
	MinLatencyExp     float64 `json:"min_latency_exp"`      // lower bound for latency exponent (default 1.0)
	MaxLatencyExp     float64 `json:"max_latency_exp"`      // upper bound for latency exponent (default 4.0)
	AdaptationRate    float64 `json:"adaptation_rate"`       // step size per rebalance tick (default 0.1)
	SamplingWindow    int     `json:"sampling_window"`       // ring buffer size for percentile tracking (default 256)
	PercentileMethod  string  `json:"percentile_method"`     // "p50"|"p90"|"p95" (default "p90")
	AutoTiers         bool    `json:"auto_tiers"`            // auto-recompute tier boundaries from percentiles
	StabilityThresh   float64 `json:"stability_threshold"`   // min delta to trigger adjustment (default 0.05)
	RebalanceInterval int     `json:"rebalance_interval"`    // seconds between rebalance ticks (default 10)
	ExploreRatio      float64 `json:"explore_ratio"`         // fraction of picks for exploration (default 0.02)
}

// ConnectionConfig tunes per-connection parameters.
type ConnectionConfig struct {
	BufferSize  int `json:"buffer_size"`
	DialTimeout int `json:"dial_timeout"` // seconds
	IdleTimeout int `json:"idle_timeout"` // seconds
}

// RetryConfig controls retry behaviour on upstream dial failure.
type RetryConfig struct {
	Attempts int `json:"attempts"`
	JitterMs int `json:"jitter_ms"`
}

// TuningConfig holds system-level tuning knobs.
type TuningConfig struct {
	MaxConnections int  `json:"max_connections"`
	EnableSharding bool `json:"enable_sharding"`
	ShardPerCPU    bool `json:"shard_per_cpu"`
}

// Load reads the configuration file at path and returns a Config with defaults applied.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}

	cfg := &Config{}
	if err := json.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("config: parse %s: %w", path, err)
	}

	applyDefaults(cfg)
	return cfg, nil
}

// LoadUpstreamsFromFile reads upstream proxy URIs from a plaintext file.
// Each line should contain a single URI (e.g. "socks5://127.0.0.1:1080").
// Blank lines and lines starting with '#' are ignored.
func LoadUpstreamsFromFile(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("config: open upstream file %s: %w", path, err)
	}
	defer f.Close()

	var uris []string
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		uris = append(uris, line)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("config: read upstream file %s: %w", path, err)
	}
	return uris, nil
}

func applyDefaults(c *Config) {
	// --- Listen defaults ---
	if c.Listen.Address == "" {
		c.Listen.Address = "0.0.0.0"
	}
	if c.Listen.Port <= 0 {
		c.Listen.Port = 1080
	}

	// --- Upstream defaults ---
	if c.Upstream.File == "" {
		c.Upstream.File = "proxy.txt"
	}

	// --- Probe defaults ---
	if c.Probe.Interval <= 0 {
		c.Probe.Interval = 10
	}
	if c.Probe.Timeout <= 0 {
		c.Probe.Timeout = 3
	}
	if c.Probe.Concurrency <= 0 {
		c.Probe.Concurrency = 100
	}
	if c.Probe.Ping.URL == "" {
		c.Probe.Ping.URL = "https://google.com/generate_204"
	}
	if c.Probe.Ping.Status <= 0 {
		c.Probe.Ping.Status = 204
	}
	if c.Probe.Ping.MaxFails <= 0 {
		c.Probe.Ping.MaxFails = 3
	}
	if c.Probe.DeadState.ReviveIntervalSeconds <= 0 {
		c.Probe.DeadState.ReviveIntervalSeconds = 900 // 15 minutes
	}
	if c.Probe.DeadState.RemoveAfterCycles <= 0 {
		c.Probe.DeadState.RemoveAfterCycles = 2
	}

	// --- Balancer defaults ---
	if c.Balancer.Algorithm == "" {
		c.Balancer.Algorithm = "p2c"
	}
	if c.Balancer.Metrics.EWMAAlpha <= 0 {
		c.Balancer.Metrics.EWMAAlpha = 0.2
	}
	if c.Balancer.Metrics.LoadPenalty <= 0 {
		c.Balancer.Metrics.LoadPenalty = 1.0
	}

	// --- Tiered P2C defaults ---
	t := &c.Balancer.Tiered
	if t.LatencyExp <= 0 {
		t.LatencyExp = 2.0
	}
	if t.SuccessRateExp <= 0 {
		t.SuccessRateExp = 1.0
	}
	if t.LoadExp <= 0 {
		t.LoadExp = 1.0
	}
	if len(t.TierBoundaries) == 0 {
		t.TierBoundaries = []float64{0.05, 0.2} // fast <50ms, medium 50-200ms, slow >200ms
	}
	if len(t.TierWeights) == 0 {
		t.TierWeights = []float64{70, 20, 10}
	}
	// Dynamic tuning defaults.
	d := &t.Dynamic
	if d.MinLatencyExp <= 0 {
		d.MinLatencyExp = 1.0
	}
	if d.MaxLatencyExp <= 0 {
		d.MaxLatencyExp = 4.0
	}
	if d.AdaptationRate <= 0 {
		d.AdaptationRate = 0.1
	}
	if d.SamplingWindow <= 0 {
		d.SamplingWindow = 256
	}
	if d.PercentileMethod == "" {
		d.PercentileMethod = "p90"
	}
	if d.StabilityThresh <= 0 {
		d.StabilityThresh = 0.05
	}
	if d.RebalanceInterval <= 0 {
		d.RebalanceInterval = 10
	}
	if d.ExploreRatio <= 0 {
		d.ExploreRatio = 0.02
	}

	// --- Connection defaults ---
	if c.Connection.BufferSize <= 0 {
		c.Connection.BufferSize = 32768
	}
	if c.Connection.DialTimeout <= 0 {
		c.Connection.DialTimeout = 5
	}
	if c.Connection.IdleTimeout <= 0 {
		c.Connection.IdleTimeout = 60
	}

	// --- Retry defaults ---
	if c.Retry.Attempts <= 0 {
		c.Retry.Attempts = 2
	}
	if c.Retry.JitterMs <= 0 {
		c.Retry.JitterMs = 3
	}

	// --- Tuning defaults ---
	if c.Tuning.MaxConnections <= 0 {
		c.Tuning.MaxConnections = 50000
	}
}
