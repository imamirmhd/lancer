package health

import (
	"context"
	"log"
	"net"
	"time"

	"github.com/imamirmhd/lancer/pkg/config"
	"github.com/imamirmhd/lancer/pkg/deadfile"
	"github.com/imamirmhd/lancer/pkg/upstream"
)

// Reviver periodically attempts to recover dead upstreams.
type Reviver struct {
	pool     *upstream.Pool
	cfg      config.ProbeConfig
	deadFile *deadfile.Writer
}

// NewReviver creates a dead-upstream recovery manager.
func NewReviver(pool *upstream.Pool, cfg config.ProbeConfig, df *deadfile.Writer) *Reviver {
	return &Reviver{pool: pool, cfg: cfg, deadFile: df}
}

// Run starts the periodic revival loop. It blocks until ctx is cancelled.
func (r *Reviver) Run(ctx context.Context) {
	interval := time.Duration(r.cfg.DeadState.ReviveIntervalSeconds) * time.Second
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.tryReviveAll(ctx)
		}
	}
}

func (r *Reviver) tryReviveAll(ctx context.Context) {
	dead := r.pool.Dead()
	for _, u := range dead {
		select {
		case <-ctx.Done():
			return
		default:
		}

		timeout := time.Duration(r.cfg.Timeout) * time.Second
		conn, err := net.DialTimeout("tcp", u.Spec.Addr(), timeout)
		if err != nil {
			cycles := u.IncrementDeadCycles()
			if int(cycles) >= r.cfg.DeadState.RemoveAfterCycles {
				log.Printf("[reviver] upstream %s permanently dead after %d cycles, archiving",
					u.Spec.Addr(), cycles)
				r.pool.RemoveDead(u)
				r.archiveDead(u)
			} else {
				log.Printf("[reviver] upstream %s still dead (cycle %d/%d)",
					u.Spec.Addr(), cycles, r.cfg.DeadState.RemoveAfterCycles)
			}
			continue
		}
		conn.Close()

		log.Printf("[reviver] upstream %s recovered, reintroducing with slow start",
			u.Spec.Addr())
		r.pool.Revive(u)
	}
}

func (r *Reviver) archiveDead(u *upstream.Upstream) {
	entry := deadfile.DeadEntry{
		URI:         u.Spec.Raw,
		LastFailure: time.Now().UTC().Format(time.RFC3339),
		FailCount:   int(u.DeadCycles()),
		RemovedAt:   time.Now().UTC().Format(time.RFC3339),
	}
	if err := r.deadFile.Append(entry); err != nil {
		log.Printf("[reviver] failed to archive dead upstream %s: %v", u.Spec.Addr(), err)
	}
}
