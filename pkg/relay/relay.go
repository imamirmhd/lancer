// Package relay provides bidirectional data forwarding with pooled buffers.
package relay

import (
	"io"
	"net"
	"sync"
)

// bufPool is a global pool of reusable byte buffers for data relay.
var bufPool = sync.Pool{
	New: func() any {
		// Default size; overridden per-call if needed.
		buf := make([]byte, 32768)
		return &buf
	},
}

// SetBufferSize updates the default buffer size for newly allocated buffers.
// Must be called before any Relay calls (typically at startup).
func SetBufferSize(size int) {
	bufPool = sync.Pool{
		New: func() any {
			buf := make([]byte, size)
			return &buf
		},
	}
}

// Relay performs bidirectional data copy between a and b.
// On Linux, if both sides are *net.TCPConn, Go will automatically use
// splice(2) for zero-copy kernel-to-kernel transfer via ReadFrom/WriteTo.
// Falls back to pooled-buffer io.CopyBuffer for non-TCP connections.
func Relay(a, b net.Conn) (aToB, bToA int64, err error) {
	var wg sync.WaitGroup
	var errA, errB error

	wg.Add(2)

	go func() {
		defer wg.Done()
		aToB, errA = transfer(b, a)
		// Signal the other direction to stop.
		if tc, ok := b.(interface{ CloseWrite() error }); ok {
			tc.CloseWrite()
		} else {
			b.Close()
		}
	}()

	go func() {
		defer wg.Done()
		bToA, errB = transfer(a, b)
		if tc, ok := a.(interface{ CloseWrite() error }); ok {
			tc.CloseWrite()
		} else {
			a.Close()
		}
	}()

	wg.Wait()

	if errA != nil {
		err = errA
	} else {
		err = errB
	}
	return
}

// transfer copies data from src to dst.
// If dst implements io.ReaderFrom (e.g. *net.TCPConn), it uses ReadFrom
// which on Linux triggers splice(2) for zero-copy transfer.
// Otherwise falls back to io.CopyBuffer with pooled buffers.
func transfer(dst, src net.Conn) (int64, error) {
	// Attempt zero-copy path: if dst supports ReadFrom (TCPConn does),
	// Go's net package will use splice(2) on Linux automatically.
	if rf, ok := dst.(io.ReaderFrom); ok {
		return rf.ReadFrom(src)
	}

	// Fallback: buffered copy through userspace.
	bufPtr := bufPool.Get().(*[]byte)
	defer bufPool.Put(bufPtr)
	return io.CopyBuffer(dst, src, *bufPtr)
}
