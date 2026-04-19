// Package dialer establishes connections through upstream proxies.
package dialer

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/imamirmhd/lancer/pkg/config"
)

// bufReaderPool pools bufio.Readers to reduce allocations during
// SOCKS5 and HTTP CONNECT negotiations.
var bufReaderPool = sync.Pool{
	New: func() any {
		return bufio.NewReaderSize(nil, 512)
	},
}

// DialThrough connects to the target address through the given upstream proxy.
func DialThrough(ctx context.Context, spec *config.UpstreamSpec, target string, timeout time.Duration) (net.Conn, error) {
	switch spec.Scheme {
	case "socks4":
		return dialSOCKS4(ctx, spec, target, timeout)
	case "socks5":
		return dialSOCKS5(ctx, spec, target, timeout)
	case "http":
		return dialHTTPConnect(ctx, spec, target, timeout)
	case "https":
		return dialHTTPSConnect(ctx, spec, target, timeout)
	default:
		return nil, fmt.Errorf("dialer: unsupported scheme %q", spec.Scheme)
	}
}

// ---------------------------------------------------------------------------
// SOCKS4 / SOCKS4a
// ---------------------------------------------------------------------------

func dialSOCKS4(ctx context.Context, spec *config.UpstreamSpec, target string, timeout time.Duration) (net.Conn, error) {
	d := net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", spec.Addr())
	if err != nil {
		return nil, fmt.Errorf("dialer: connect to upstream %s: %w", spec.Addr(), err)
	}

	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}

	conn.SetDeadline(time.Now().Add(timeout))

	host, portStr, err := net.SplitHostPort(target)
	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("dialer: invalid target %q: %w", target, err)
	}
	portNum, _ := strconv.Atoi(portStr)

	// SOCKS4 request:
	//   VN(1) CD(1) DSTPORT(2) DSTIP(4) USERID(variable) NULL(1) [DOMAIN NULL]
	//   VN = 0x04, CD = 0x01 (CONNECT)
	var reqBuf [512]byte
	reqBuf[0] = 0x04 // VN
	reqBuf[1] = 0x01 // CD: CONNECT
	binary.BigEndian.PutUint16(reqBuf[2:4], uint16(portNum))
	n := 4

	ip := net.ParseIP(host)
	if ip != nil {
		v4 := ip.To4()
		if v4 == nil {
			conn.Close()
			return nil, fmt.Errorf("dialer: socks4 does not support IPv6")
		}
		copy(reqBuf[n:], v4)
		n += 4
	} else {
		// SOCKS4a: set IP to 0.0.0.x (x != 0) and append domain after userid.
		reqBuf[n] = 0x00
		reqBuf[n+1] = 0x00
		reqBuf[n+2] = 0x00
		reqBuf[n+3] = 0x01
		n += 4
	}

	// USERID (use spec.User if set, otherwise empty).
	if spec.User != "" {
		n += copy(reqBuf[n:], spec.User)
	}
	reqBuf[n] = 0x00 // NULL terminator for userid
	n++

	// SOCKS4a: append domain name + NULL.
	if ip == nil {
		n += copy(reqBuf[n:], host)
		reqBuf[n] = 0x00 // NULL terminator for domain
		n++
	}

	if _, err := conn.Write(reqBuf[:n]); err != nil {
		conn.Close()
		return nil, fmt.Errorf("dialer: socks4 connect write: %w", err)
	}

	// Read reply: VN(1) CD(1) DSTPORT(2) DSTIP(4) = 8 bytes.
	var reply [8]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		conn.Close()
		return nil, fmt.Errorf("dialer: socks4 connect reply: %w", err)
	}
	// CD = 0x5A (90) means success.
	if reply[1] != 0x5A {
		conn.Close()
		return nil, fmt.Errorf("dialer: socks4 connect failed: cd=%d", reply[1])
	}

	conn.SetDeadline(time.Time{})
	return conn, nil
}

// ---------------------------------------------------------------------------
// SOCKS5
// ---------------------------------------------------------------------------

func dialSOCKS5(ctx context.Context, spec *config.UpstreamSpec, target string, timeout time.Duration) (net.Conn, error) {
	d := net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", spec.Addr())
	if err != nil {
		return nil, fmt.Errorf("dialer: connect to upstream %s: %w", spec.Addr(), err)
	}

	// Enable TCP_NODELAY for low-latency negotiation.
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}

	// Set a deadline for the entire SOCKS5 negotiation.
	conn.SetDeadline(time.Now().Add(timeout))

	// Use a pooled buffered reader to batch small reads into one syscall.
	br := bufReaderPool.Get().(*bufio.Reader)
	br.Reset(conn)

	// --- Method negotiation ---
	// Build and write greeting in a single syscall.
	if spec.User != "" {
		// Offer no-auth (0x00) and user/pass (0x02).
		conn.Write([]byte{0x05, 0x02, 0x00, 0x02})
	} else {
		conn.Write([]byte{0x05, 0x01, 0x00})
	}

	var resp [2]byte
	if _, err := io.ReadFull(br, resp[:]); err != nil {
		bufReaderPool.Put(br)
		conn.Close()
		return nil, fmt.Errorf("dialer: socks5 greeting: %w", err)
	}
	if resp[0] != 0x05 {
		bufReaderPool.Put(br)
		conn.Close()
		return nil, fmt.Errorf("dialer: socks5 version %d", resp[0])
	}

	// Handle auth if upstream chose method 0x02.
	if resp[1] == 0x02 {
		if err := socks5Auth(conn, br, spec.User, spec.Pass); err != nil {
			bufReaderPool.Put(br)
			conn.Close()
			return nil, err
		}
	} else if resp[1] != 0x00 {
		bufReaderPool.Put(br)
		conn.Close()
		return nil, fmt.Errorf("dialer: socks5 method %d not supported", resp[1])
	}

	// --- CONNECT request ---
	host, portStr, err := net.SplitHostPort(target)
	if err != nil {
		bufReaderPool.Put(br)
		conn.Close()
		return nil, fmt.Errorf("dialer: invalid target %q: %w", target, err)
	}

	portNum, _ := strconv.Atoi(portStr)

	// Build the entire CONNECT request in a stack buffer for a single write.
	var reqBuf [263]byte // max: 3 + 1 + 1 + 255 + 2 = 262
	reqBuf[0] = 0x05
	reqBuf[1] = 0x01
	reqBuf[2] = 0x00
	rn := 3

	ip := net.ParseIP(host)
	if ip == nil {
		// Domain name.
		reqBuf[rn] = 0x03
		reqBuf[rn+1] = byte(len(host))
		rn += 2
		rn += copy(reqBuf[rn:], host)
	} else if v4 := ip.To4(); v4 != nil {
		reqBuf[rn] = 0x01
		rn++
		rn += copy(reqBuf[rn:], v4)
	} else {
		reqBuf[rn] = 0x04
		rn++
		rn += copy(reqBuf[rn:], ip.To16())
	}

	binary.BigEndian.PutUint16(reqBuf[rn:], uint16(portNum))
	rn += 2

	if _, err := conn.Write(reqBuf[:rn]); err != nil {
		bufReaderPool.Put(br)
		conn.Close()
		return nil, fmt.Errorf("dialer: socks5 connect write: %w", err)
	}

	// Read reply: VER REP RSV ATYP BIND.ADDR BIND.PORT.
	var replyHead [4]byte
	if _, err := io.ReadFull(br, replyHead[:]); err != nil {
		bufReaderPool.Put(br)
		conn.Close()
		return nil, fmt.Errorf("dialer: socks5 connect reply: %w", err)
	}
	if replyHead[1] != 0x00 {
		bufReaderPool.Put(br)
		conn.Close()
		return nil, fmt.Errorf("dialer: socks5 connect failed: rep=%d", replyHead[1])
	}

	// Consume bind address.
	switch replyHead[3] {
	case 0x01:
		var discard [4 + 2]byte
		io.ReadFull(br, discard[:])
	case 0x04:
		var discard [16 + 2]byte
		io.ReadFull(br, discard[:])
	case 0x03:
		var lenBuf [1]byte
		io.ReadFull(br, lenBuf[:])
		discard := make([]byte, int(lenBuf[0])+2)
		io.ReadFull(br, discard)
	}

	// Clear deadline — caller manages from here.
	conn.SetDeadline(time.Time{})

	// If the buffered reader has leftover data, wrap the connection.
	if br.Buffered() > 0 {
		// Don't return br to pool — it's still in use.
		return &bufferedConn{Conn: conn, r: br}, nil
	}

	// Return the reader to the pool.
	bufReaderPool.Put(br)
	return conn, nil
}

func socks5Auth(conn net.Conn, br *bufio.Reader, user, pass string) error {
	// RFC 1929: VER=0x01 ULEN USER PLEN PASS
	// Build in a stack buffer for single write.
	var buf [515]byte // 1 + 1 + 255 + 1 + 255 = 513 max
	buf[0] = 0x01
	buf[1] = byte(len(user))
	n := 2
	n += copy(buf[n:], user)
	buf[n] = byte(len(pass))
	n++
	n += copy(buf[n:], pass)

	if _, err := conn.Write(buf[:n]); err != nil {
		return fmt.Errorf("dialer: socks5 auth write: %w", err)
	}

	var resp [2]byte
	if _, err := io.ReadFull(br, resp[:]); err != nil {
		return fmt.Errorf("dialer: socks5 auth read: %w", err)
	}
	if resp[1] != 0x00 {
		return fmt.Errorf("dialer: socks5 auth rejected (status %d)", resp[1])
	}
	return nil
}

// ---------------------------------------------------------------------------
// HTTP CONNECT
// ---------------------------------------------------------------------------

func dialHTTPConnect(ctx context.Context, spec *config.UpstreamSpec, target string, timeout time.Duration) (net.Conn, error) {
	d := net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", spec.Addr())
	if err != nil {
		return nil, fmt.Errorf("dialer: connect to upstream %s: %w", spec.Addr(), err)
	}

	// Enable TCP_NODELAY.
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}

	conn.SetDeadline(time.Now().Add(timeout))

	connectReq := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\n", target, target)
	if spec.User != "" {
		// Basic auth for HTTP CONNECT.
		credentials := spec.User + ":" + spec.Pass
		encoded := basicAuthEncode(credentials)
		connectReq += fmt.Sprintf("Proxy-Authorization: Basic %s\r\n", encoded)
	}
	connectReq += "\r\n"

	if _, err := conn.Write([]byte(connectReq)); err != nil {
		conn.Close()
		return nil, fmt.Errorf("dialer: http connect write: %w", err)
	}

	br := bufReaderPool.Get().(*bufio.Reader)
	br.Reset(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		bufReaderPool.Put(br)
		conn.Close()
		return nil, fmt.Errorf("dialer: http connect response: %w", err)
	}
	if resp.StatusCode != 200 {
		bufReaderPool.Put(br)
		conn.Close()
		return nil, fmt.Errorf("dialer: http connect status %d", resp.StatusCode)
	}

	conn.SetDeadline(time.Time{})

	// If the buffered reader has leftover data, wrap the connection.
	if br.Buffered() > 0 {
		return &bufferedConn{Conn: conn, r: br}, nil
	}
	bufReaderPool.Put(br)
	return conn, nil
}

// ---------------------------------------------------------------------------
// HTTPS CONNECT (TLS-wrapped HTTP CONNECT)
// ---------------------------------------------------------------------------

func dialHTTPSConnect(ctx context.Context, spec *config.UpstreamSpec, target string, timeout time.Duration) (net.Conn, error) {
	d := net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}
	rawConn, err := d.DialContext(ctx, "tcp", spec.Addr())
	if err != nil {
		return nil, fmt.Errorf("dialer: connect to upstream %s: %w", spec.Addr(), err)
	}

	if tc, ok := rawConn.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}

	rawConn.SetDeadline(time.Now().Add(timeout))

	// Wrap the TCP connection with TLS to the proxy itself.
	tlsConn := tls.Client(rawConn, &tls.Config{
		ServerName:         spec.Host,
		InsecureSkipVerify: true, // proxy certificates are often self-signed
	})
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		rawConn.Close()
		return nil, fmt.Errorf("dialer: https tls handshake to proxy %s: %w", spec.Addr(), err)
	}

	// Now send HTTP CONNECT through the TLS tunnel.
	connectReq := fmt.Sprintf("CONNECT %s HTTP/1.1\r\nHost: %s\r\n", target, target)
	if spec.User != "" {
		credentials := spec.User + ":" + spec.Pass
		encoded := basicAuthEncode(credentials)
		connectReq += fmt.Sprintf("Proxy-Authorization: Basic %s\r\n", encoded)
	}
	connectReq += "\r\n"

	if _, err := tlsConn.Write([]byte(connectReq)); err != nil {
		tlsConn.Close()
		return nil, fmt.Errorf("dialer: https connect write: %w", err)
	}

	br := bufReaderPool.Get().(*bufio.Reader)
	br.Reset(tlsConn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		bufReaderPool.Put(br)
		tlsConn.Close()
		return nil, fmt.Errorf("dialer: https connect response: %w", err)
	}
	if resp.StatusCode != 200 {
		bufReaderPool.Put(br)
		tlsConn.Close()
		return nil, fmt.Errorf("dialer: https connect status %d", resp.StatusCode)
	}

	tlsConn.SetDeadline(time.Time{})

	if br.Buffered() > 0 {
		return &bufferedConn{Conn: tlsConn, r: br}, nil
	}
	bufReaderPool.Put(br)
	return tlsConn, nil
}

// ---------------------------------------------------------------------------
// Base64 encoding (no import needed)
// ---------------------------------------------------------------------------

// basicAuthEncode encodes credentials in base64 for HTTP Basic auth.
func basicAuthEncode(credentials string) string {
	const base64Chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	src := []byte(credentials)
	dst := make([]byte, 0, ((len(src)+2)/3)*4)

	for i := 0; i < len(src); i += 3 {
		var b0, b1, b2 byte
		b0 = src[i]
		if i+1 < len(src) {
			b1 = src[i+1]
		}
		if i+2 < len(src) {
			b2 = src[i+2]
		}

		dst = append(dst, base64Chars[(b0>>2)&0x3F])
		dst = append(dst, base64Chars[((b0<<4)|(b1>>4))&0x3F])

		if i+1 < len(src) {
			dst = append(dst, base64Chars[((b1<<2)|(b2>>6))&0x3F])
		} else {
			dst = append(dst, '=')
		}
		if i+2 < len(src) {
			dst = append(dst, base64Chars[b2&0x3F])
		} else {
			dst = append(dst, '=')
		}
	}
	return string(dst)
}

// ---------------------------------------------------------------------------
// bufferedConn — splice-compatible wrapper
// ---------------------------------------------------------------------------

// bufferedConn wraps a net.Conn with a buffered reader to handle
// leftover data from HTTP CONNECT / SOCKS5 response parsing.
// It implements io.ReaderFrom so that splice(2) can still be used
// after the buffered data is drained.
type bufferedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *bufferedConn) Read(b []byte) (int, error) {
	return c.r.Read(b)
}

// ReadFrom drains the buffered reader first, then delegates to the
// underlying connection's ReadFrom (which triggers splice on Linux).
func (c *bufferedConn) ReadFrom(r io.Reader) (int64, error) {
	// If the underlying conn supports ReadFrom (e.g. *net.TCPConn),
	// delegate to it for splice(2) zero-copy.
	if rf, ok := c.Conn.(io.ReaderFrom); ok {
		return rf.ReadFrom(r)
	}
	// Fallback: manual copy.
	return io.Copy(c.Conn, r)
}

// WriteTo drains the buffered reader first, writing its contents to w,
// then delegates to the underlying connection's WriteTo for splice.
func (c *bufferedConn) WriteTo(w io.Writer) (int64, error) {
	var total int64

	// Drain any buffered data first.
	if c.r.Buffered() > 0 {
		n, err := io.Copy(w, c.r)
		total += n
		if err != nil {
			return total, err
		}
	}

	// Delegate to underlying conn's WriteTo for splice(2).
	if wt, ok := c.Conn.(io.WriterTo); ok {
		n, err := wt.WriteTo(w)
		total += n
		return total, err
	}

	// Fallback: manual copy from conn.
	n, err := io.Copy(w, c.Conn)
	total += n
	return total, err
}
