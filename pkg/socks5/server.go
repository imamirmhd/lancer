package socks5

import (
	"context"
	"log"
	"net"
	"time"
)

// Handler is called for each accepted SOCKS5 connection with the parsed request.
type Handler func(ctx context.Context, conn net.Conn, req *Request)

// Server is the SOCKS5 listener.
type Server struct {
	addr        string
	handler     Handler
	idleTimeout time.Duration
}

// NewServer creates a SOCKS5 server.
func NewServer(addr string, handler Handler, idleTimeout time.Duration) *Server {
	return &Server{
		addr:        addr,
		handler:     handler,
		idleTimeout: idleTimeout,
	}
}

// ListenAndServe starts accepting connections. Blocks until ctx is cancelled.
func (s *Server) ListenAndServe(ctx context.Context) error {
	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", s.addr)
	if err != nil {
		return err
	}
	log.Printf("[socks5] listening on %s", s.addr)

	go func() {
		<-ctx.Done()
		ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
				log.Printf("[socks5] accept error: %v", err)
				continue
			}
		}

		// Tune TCP socket for low latency and connection stability.
		tuneConn(conn)

		go s.handleConn(ctx, conn)
	}
}

// ListenAndServeOnListener accepts connections on an existing listener.
func (s *Server) ListenAndServeOnListener(ctx context.Context, ln net.Listener) error {
	go func() {
		<-ctx.Done()
		ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
				log.Printf("[socks5] accept error: %v", err)
				continue
			}
		}

		// Tune TCP socket for low latency and connection stability.
		tuneConn(conn)

		go s.handleConn(ctx, conn)
	}
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	if s.idleTimeout > 0 {
		conn.SetDeadline(time.Now().Add(s.idleTimeout))
	}

	if err := Handshake(conn); err != nil {
		log.Printf("[socks5] handshake failed: %v", err)
		return
	}

	req, err := ReadRequest(conn)
	if err != nil {
		log.Printf("[socks5] request failed: %v", err)
		return
	}

	// Clear the deadline before handing off to the connection handler;
	// the handler will manage its own timeouts.
	conn.SetDeadline(time.Time{})

	s.handler(ctx, conn, req)
}

// tuneConn enables TCP_NODELAY and keepalive on accepted connections.
// TCP_NODELAY disables Nagle's algorithm for lower latency.
// Keepalive detects dead connections and prevents lingering state.
func tuneConn(conn net.Conn) {
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
		tc.SetKeepAlive(true)
		tc.SetKeepAlivePeriod(30 * time.Second)
	}
}
