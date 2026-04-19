// Package health performs active upstream health checks and dead-state recovery.
package health

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/imamirmhd/lancer/pkg/config"
	"github.com/imamirmhd/lancer/pkg/dialer"
	"github.com/imamirmhd/lancer/pkg/upstream"
)

// bufReaderPool reduces allocations in probeHTTP.
var bufReaderPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(nil, 1024)
	},
}

// Checker performs periodic health checks on upstream proxies.
type Checker struct {
	pool    *upstream.Pool
	cfg     config.ProbeConfig
	pingURL *url.URL // parsed ping URL, nil if not configured
}

// NewChecker creates a health checker.
func NewChecker(pool *upstream.Pool, cfg config.ProbeConfig) *Checker {
	c := &Checker{pool: pool, cfg: cfg}
	if cfg.Ping.URL != "" {
		u, err := url.Parse(cfg.Ping.URL)
		if err == nil {
			c.pingURL = u
		} else {
			log.Printf("[health] invalid ping url %q, falling back to TCP probe: %v",
				cfg.Ping.URL, err)
		}
	}
	return c
}

// Run starts the periodic health check loop. It blocks until ctx is cancelled.
func (c *Checker) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(c.cfg.Interval) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.checkAll(ctx)
		}
	}
}

func (c *Checker) checkAll(ctx context.Context) {
	healthy := c.pool.Healthy()
	if len(healthy) == 0 {
		return
	}

	sem := make(chan struct{}, c.cfg.Concurrency)
	var wg sync.WaitGroup

	for _, u := range healthy {
		select {
		case <-ctx.Done():
			break
		case sem <- struct{}{}:
		}

		wg.Add(1)
		go func(u *upstream.Upstream) {
			defer wg.Done()
			defer func() { <-sem }()
			c.probe(ctx, u)
		}(u)
	}

	wg.Wait()
}

func (c *Checker) probe(ctx context.Context, u *upstream.Upstream) {
	timeout := time.Duration(c.cfg.Timeout) * time.Second
	start := time.Now()

	var err error
	if c.pingURL != nil {
		err = c.probeHTTP(ctx, u, timeout)
	} else {
		err = c.probeTCP(u, timeout)
	}
	elapsed := time.Since(start)

	if err != nil {
		u.RecordFailure()
		if u.ConsecutiveFails() >= int32(c.cfg.Ping.MaxFails) {
			log.Printf("[health] upstream %s marked DEAD after %d consecutive failures",
				u.Spec.Addr(), u.ConsecutiveFails())
			c.pool.MarkDead(u)
		}
		return
	}
	u.RecordSuccess(elapsed)
}

// probeTCP performs a simple TCP dial to the upstream.
func (c *Checker) probeTCP(u *upstream.Upstream, timeout time.Duration) error {
	conn, err := net.DialTimeout("tcp", u.Spec.Addr(), timeout)
	if err != nil {
		return err
	}
	conn.Close()
	return nil
}

// probeHTTP dials through the upstream to the ping URL and checks the response.
func (c *Checker) probeHTTP(ctx context.Context, u *upstream.Upstream, timeout time.Duration) error {
	// Determine the target address from the ping URL.
	host := c.pingURL.Hostname()
	port := c.pingURL.Port()
	if port == "" {
		if c.pingURL.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	target := net.JoinHostPort(host, port)

	// Dial through the upstream to the ping target.
	rawConn, err := dialer.DialThrough(ctx, u.Spec, target, timeout)
	if err != nil {
		return fmt.Errorf("probe dial: %w", err)
	}
	defer rawConn.Close()

	// Wrap with TLS if the ping URL is HTTPS.
	var conn net.Conn = rawConn
	if c.pingURL.Scheme == "https" {
		tlsConn := tls.Client(rawConn, &tls.Config{ServerName: host})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			return fmt.Errorf("probe tls: %w", err)
		}
		conn = tlsConn
	}

	conn.SetDeadline(time.Now().Add(timeout))

	// Send a minimal HTTP GET request.
	reqLine := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n",
		c.pingURL.RequestURI(), host)
	if _, err := conn.Write([]byte(reqLine)); err != nil {
		return fmt.Errorf("probe write: %w", err)
	}

	// Read HTTP response — use pooled bufio.Reader.
	br := bufReaderPool.Get().(*bufio.Reader)
	br.Reset(conn)
	resp, err := http.ReadResponse(br, nil)
	bufReaderPool.Put(br)
	if err != nil {
		return fmt.Errorf("probe read response: %w", err)
	}
	resp.Body.Close()

	// Check expected status code.
	expectedStatus := c.cfg.Ping.Status
	if expectedStatus > 0 {
		if resp.StatusCode != expectedStatus {
			return fmt.Errorf("probe status %d (expected %d)", resp.StatusCode, expectedStatus)
		}
		return nil
	}

	// Fallback: accept any 2xx or 3xx as healthy.
	if resp.StatusCode >= 200 && resp.StatusCode < 400 {
		return nil
	}
	return fmt.Errorf("probe status %d", resp.StatusCode)
}
