package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoad(t *testing.T) {
	content := `{
  "listen": {"address": "127.0.0.1", "port": 9090},
  "upstream": {"file": "proxies.txt"},
  "probe": {
    "interval": 5, "timeout": 2, "concurrency": 50,
    "ping": {"url": "https://example.com/health", "status": 200, "max_fails": 5},
    "dead_state": {"revive_interval_seconds": 60, "remove_after_cycles": 3}
  },
  "balancer": {"algorithm": "p2c", "metrics": {"ewma_alpha": 0.3, "load_penalty": 2.0}},
  "connection": {"buffer_size": 16384, "dial_timeout": 10, "idle_timeout": 30},
  "retry": {"attempts": 3, "jitter_ms": 5},
  "tuning": {"max_connections": 10000, "enable_sharding": false, "shard_per_cpu": false}
}`
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.Listen.Address != "127.0.0.1" {
		t.Errorf("listen.address = %q, want 127.0.0.1", cfg.Listen.Address)
	}
	if cfg.Listen.Port != 9090 {
		t.Errorf("listen.port = %d, want 9090", cfg.Listen.Port)
	}
	if got := cfg.Listen.ListenAddr(); got != "127.0.0.1:9090" {
		t.Errorf("ListenAddr() = %q, want 127.0.0.1:9090", got)
	}
	if cfg.Upstream.File != "proxies.txt" {
		t.Errorf("upstream.file = %q, want proxies.txt", cfg.Upstream.File)
	}
	if cfg.Probe.Interval != 5 {
		t.Errorf("probe.interval = %d, want 5", cfg.Probe.Interval)
	}
	if cfg.Probe.Ping.URL != "https://example.com/health" {
		t.Errorf("probe.ping.url = %q, want https://example.com/health", cfg.Probe.Ping.URL)
	}
	if cfg.Probe.Ping.Status != 200 {
		t.Errorf("probe.ping.status = %d, want 200", cfg.Probe.Ping.Status)
	}
	if cfg.Probe.Ping.MaxFails != 5 {
		t.Errorf("probe.ping.max_fails = %d, want 5", cfg.Probe.Ping.MaxFails)
	}
	if cfg.Probe.DeadState.ReviveIntervalSeconds != 60 {
		t.Errorf("dead_state.revive_interval_seconds = %d, want 60", cfg.Probe.DeadState.ReviveIntervalSeconds)
	}
	if cfg.Balancer.Metrics.EWMAAlpha != 0.3 {
		t.Errorf("ewma_alpha = %f, want 0.3", cfg.Balancer.Metrics.EWMAAlpha)
	}
	if cfg.Connection.BufferSize != 16384 {
		t.Errorf("buffer_size = %d, want 16384", cfg.Connection.BufferSize)
	}
	if cfg.Retry.Attempts != 3 {
		t.Errorf("attempts = %d, want 3", cfg.Retry.Attempts)
	}
}

func TestLoadDefaults(t *testing.T) {
	content := `{}`
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	os.WriteFile(path, []byte(content), 0644)

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.Listen.Address != "0.0.0.0" {
		t.Errorf("default listen.address = %q, want 0.0.0.0", cfg.Listen.Address)
	}
	if cfg.Listen.Port != 1080 {
		t.Errorf("default listen.port = %d, want 1080", cfg.Listen.Port)
	}
	if cfg.Upstream.File != "proxy.txt" {
		t.Errorf("default upstream.file = %q, want proxy.txt", cfg.Upstream.File)
	}
	if cfg.Probe.Interval != 10 {
		t.Errorf("default probe.interval = %d, want 10", cfg.Probe.Interval)
	}
	if cfg.Probe.Ping.URL != "https://google.com/generate_204" {
		t.Errorf("default probe.ping.url = %q", cfg.Probe.Ping.URL)
	}
	if cfg.Probe.Ping.Status != 204 {
		t.Errorf("default probe.ping.status = %d, want 204", cfg.Probe.Ping.Status)
	}
	if cfg.Probe.Ping.MaxFails != 3 {
		t.Errorf("default probe.ping.max_fails = %d, want 3", cfg.Probe.Ping.MaxFails)
	}
	if cfg.Balancer.Metrics.EWMAAlpha != 0.2 {
		t.Errorf("default ewma_alpha = %f, want 0.2", cfg.Balancer.Metrics.EWMAAlpha)
	}
	if cfg.Connection.BufferSize != 32768 {
		t.Errorf("default buffer_size = %d, want 32768", cfg.Connection.BufferSize)
	}
	if cfg.Tuning.MaxConnections != 50000 {
		t.Errorf("default max_connections = %d, want 50000", cfg.Tuning.MaxConnections)
	}
}

func TestLoadUpstreamsFromFile(t *testing.T) {
	content := `# This is a comment
socks5://127.0.0.1:1080
socks5://admin:admin@127.0.0.1:1081

socks4://10.0.0.1:1080
http://proxy.local:8080
https://secure:pass@proxy.example.com:443
# Another comment
`
	dir := t.TempDir()
	path := filepath.Join(dir, "proxy.txt")
	os.WriteFile(path, []byte(content), 0644)

	uris, err := LoadUpstreamsFromFile(path)
	if err != nil {
		t.Fatalf("LoadUpstreamsFromFile failed: %v", err)
	}

	if len(uris) != 5 {
		t.Fatalf("got %d URIs, want 5", len(uris))
	}
	if uris[0] != "socks5://127.0.0.1:1080" {
		t.Errorf("uri[0] = %q", uris[0])
	}
	if uris[2] != "socks4://10.0.0.1:1080" {
		t.Errorf("uri[2] = %q", uris[2])
	}
}

func TestParseUpstream(t *testing.T) {
	tests := []struct {
		uri    string
		scheme string
		host   string
		port   string
		user   string
		pass   string
	}{
		{"socks5://1.1.1.1:1080", "socks5", "1.1.1.1", "1080", "", ""},
		{"socks4://2.2.2.2:1080", "socks4", "2.2.2.2", "1080", "", ""},
		{"http://user:pass@3.3.3.3:8080", "http", "3.3.3.3", "8080", "user", "pass"},
		{"https://admin:secret@4.4.4.4:443", "https", "4.4.4.4", "443", "admin", "secret"},
		{"socks5://example.com", "socks5", "example.com", "1080", "", ""},
		{"socks4://example.com", "socks4", "example.com", "1080", "", ""},
		{"http://proxy.local", "http", "proxy.local", "8080", "", ""},
		{"https://proxy.local", "https", "proxy.local", "8080", "", ""},
	}

	for _, tt := range tests {
		t.Run(tt.uri, func(t *testing.T) {
			spec, err := ParseUpstream(tt.uri)
			if err != nil {
				t.Fatalf("ParseUpstream(%q) error: %v", tt.uri, err)
			}
			if spec.Scheme != tt.scheme {
				t.Errorf("scheme = %q, want %q", spec.Scheme, tt.scheme)
			}
			if spec.Host != tt.host {
				t.Errorf("host = %q, want %q", spec.Host, tt.host)
			}
			if spec.Port != tt.port {
				t.Errorf("port = %q, want %q", spec.Port, tt.port)
			}
			if spec.User != tt.user {
				t.Errorf("user = %q, want %q", spec.User, tt.user)
			}
			if spec.Pass != tt.pass {
				t.Errorf("pass = %q, want %q", spec.Pass, tt.pass)
			}
		})
	}
}

func TestParseUpstreamInvalid(t *testing.T) {
	_, err := ParseUpstream("ftp://1.1.1.1")
	if err == nil {
		t.Error("expected error for unsupported scheme")
	}
}
