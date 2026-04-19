// Package shard provides SO_REUSEPORT-based listener sharding.
package shard

import (
	"context"
	"fmt"
	"log"
	"net"
	"runtime"
	"syscall"

	"golang.org/x/sys/unix"
)

// ListenerFactory creates sharded listeners bound to the same address.
type ListenerFactory struct {
	addr   string
	shards int
}

// New creates a ListenerFactory. If shardPerCPU is true, shards = NumCPU.
func New(addr string, shards int, shardPerCPU bool) *ListenerFactory {
	if shardPerCPU {
		shards = runtime.NumCPU()
	}
	if shards < 1 {
		shards = 1
	}
	return &ListenerFactory{addr: addr, shards: shards}
}

// Count returns the number of shards.
func (sf *ListenerFactory) Count() int {
	return sf.shards
}

// CreateListeners creates sharded listeners with SO_REUSEPORT.
func (sf *ListenerFactory) CreateListeners(ctx context.Context) ([]net.Listener, error) {
	if sf.shards <= 1 {
		// No sharding — use a normal listener.
		lc := net.ListenConfig{}
		ln, err := lc.Listen(ctx, "tcp", sf.addr)
		if err != nil {
			return nil, err
		}
		return []net.Listener{ln}, nil
	}

	listeners := make([]net.Listener, 0, sf.shards)
	for i := 0; i < sf.shards; i++ {
		lc := net.ListenConfig{
			Control: func(network, address string, c syscall.RawConn) error {
				var opErr error
				err := c.Control(func(fd uintptr) {
					opErr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEPORT, 1)
				})
				if err != nil {
					return err
				}
				return opErr
			},
		}
		ln, err := lc.Listen(ctx, "tcp", sf.addr)
		if err != nil {
			// Close any already-created listeners.
			for _, l := range listeners {
				l.Close()
			}
			return nil, fmt.Errorf("shard: create listener %d: %w", i, err)
		}
		listeners = append(listeners, ln)
	}

	log.Printf("[shard] created %d listeners on %s", sf.shards, sf.addr)
	return listeners, nil
}
