// Package udprelay implements SOCKS5 UDP ASSOCIATE relay (RFC 1928 §4, §7).
//
// Flow:
//  1. Forward UDP ASSOCIATE to upstream via TCP, get upstream BND address.
//  2. Open local UDP socket for the client.
//  3. Reply to client with local BND address.
//  4. Relay encapsulated SOCKS5 UDP datagrams bidirectionally.
//  5. Tear down when the TCP keepalive connection closes.
package udprelay

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"time"

	"github.com/imamirmhd/lancer/pkg/config"
	"github.com/imamirmhd/lancer/pkg/socks5"
)

const (
	maxUDPPacket = 65535
	// readTimeout is the idle timeout for individual UDP reads.
	readTimeout = 2 * time.Minute
)

// UDPHeader is the SOCKS5 UDP request header (RFC 1928 §7).
//
//	+----+------+------+----------+----------+----------+
//	|RSV | FRAG | ATYP | DST.ADDR | DST.PORT |   DATA   |
//	+----+------+------+----------+----------+----------+
//	| 2  |  1   |  1   | Variable |    2     | Variable |
//	+----+------+------+----------+----------+----------+
type UDPHeader struct {
	Frag     byte
	Atyp     byte
	DstAddr  []byte // raw address bytes
	DstPort  uint16
	Data     []byte
	RawBytes []byte // full raw datagram including header
}

// ParseUDPHeader parses a SOCKS5 UDP datagram.
func ParseUDPHeader(buf []byte) (*UDPHeader, error) {
	if len(buf) < 4 {
		return nil, fmt.Errorf("udprelay: datagram too short (%d bytes)", len(buf))
	}

	h := &UDPHeader{
		Frag: buf[2],
		Atyp: buf[3],
	}

	pos := 4
	switch h.Atyp {
	case socks5.AtypIPv4:
		if len(buf) < pos+4+2 {
			return nil, fmt.Errorf("udprelay: truncated IPv4 datagram")
		}
		h.DstAddr = buf[pos : pos+4]
		pos += 4
	case socks5.AtypDomain:
		if len(buf) < pos+1 {
			return nil, fmt.Errorf("udprelay: truncated domain datagram")
		}
		dLen := int(buf[pos])
		pos++
		if len(buf) < pos+dLen+2 {
			return nil, fmt.Errorf("udprelay: truncated domain datagram")
		}
		// Include the length byte in DstAddr for faithful re-encapsulation.
		h.DstAddr = buf[pos-1 : pos+dLen]
		pos += dLen
	case socks5.AtypIPv6:
		if len(buf) < pos+16+2 {
			return nil, fmt.Errorf("udprelay: truncated IPv6 datagram")
		}
		h.DstAddr = buf[pos : pos+16]
		pos += 16
	default:
		return nil, fmt.Errorf("udprelay: unsupported atyp %d", h.Atyp)
	}

	h.DstPort = binary.BigEndian.Uint16(buf[pos : pos+2])
	pos += 2
	h.Data = buf[pos:]
	h.RawBytes = buf
	return h, nil
}

// BuildUDPDatagram builds a SOCKS5 UDP datagram from its components.
func BuildUDPDatagram(frag byte, atyp byte, dstAddr []byte, dstPort uint16, data []byte) []byte {
	// RSV(2) + FRAG(1) + ATYP(1) + DST.ADDR + DST.PORT(2) + DATA
	out := make([]byte, 0, 4+len(dstAddr)+2+len(data))
	out = append(out, 0x00, 0x00) // RSV
	out = append(out, frag)       // FRAG
	out = append(out, atyp)       // ATYP
	out = append(out, dstAddr...) // DST.ADDR
	portBuf := make([]byte, 2)
	binary.BigEndian.PutUint16(portBuf, dstPort)
	out = append(out, portBuf...) // DST.PORT
	out = append(out, data...)    // DATA
	return out
}

// Run orchestrates a full SOCKS5 UDP ASSOCIATE relay session.
// clientConn is the TCP control connection from the downstream client.
// req contains the parsed UDP ASSOCIATE request.
func Run(ctx context.Context, clientConn net.Conn, req *socks5.Request, spec *config.UpstreamSpec, dialTimeout time.Duration) {
	// 1. Send UDP ASSOCIATE to upstream via TCP.
	upstreamTCP, upstreamBndAddr, upstreamBndPort, err := dialUpstreamUDPAssociate(ctx, spec, req, dialTimeout)
	if err != nil {
		log.Printf("[udprelay] upstream UDP ASSOCIATE failed via %s: %v", spec.Addr(), err)
		socks5.SendReply(clientConn, socks5.RepGeneralFailure, nil, 0)
		return
	}
	defer upstreamTCP.Close()

	// 2. Open local UDP socket for the client.
	localUDP, err := net.ListenPacket("udp", ":0")
	if err != nil {
		log.Printf("[udprelay] failed to open local UDP socket: %v", err)
		socks5.SendReply(clientConn, socks5.RepGeneralFailure, nil, 0)
		return
	}
	defer localUDP.Close()

	localAddr := localUDP.LocalAddr().(*net.UDPAddr)

	// 3. Reply to client with our local UDP socket address.
	if err := socks5.SendReply(clientConn, socks5.RepSuccess, localAddr.IP, uint16(localAddr.Port)); err != nil {
		log.Printf("[udprelay] failed to send reply to client: %v", err)
		return
	}

	// 4. Resolve upstream UDP relay address.
	upstreamUDPAddr, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", upstreamBndAddr, upstreamBndPort))
	if err != nil {
		log.Printf("[udprelay] failed to resolve upstream UDP addr: %v", err)
		return
	}

	// Create a cancellable context for the relay goroutines.
	relayCtx, relayCancel := context.WithCancel(ctx)
	defer relayCancel()

	// 5. Monitor TCP keepalive connection — tear down when it closes.
	go func() {
		buf := make([]byte, 1)
		// Block until the TCP connection closes or errors.
		clientConn.Read(buf)
		relayCancel()
	}()

	// Also monitor upstream TCP.
	go func() {
		buf := make([]byte, 1)
		upstreamTCP.Read(buf)
		relayCancel()
	}()

	// Track the client's UDP address (learned from first packet).
	var clientUDPAddr net.Addr

	// 6. Relay: client → upstream.
	go func() {
		buf := make([]byte, maxUDPPacket)
		for {
			select {
			case <-relayCtx.Done():
				return
			default:
			}
			localUDP.SetReadDeadline(time.Now().Add(readTimeout))
			n, addr, err := localUDP.ReadFrom(buf)
			if err != nil {
				if relayCtx.Err() != nil {
					return
				}
				if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
					continue
				}
				log.Printf("[udprelay] client→upstream read error: %v", err)
				relayCancel()
				return
			}
			clientUDPAddr = addr
			// Forward the raw SOCKS5 UDP datagram to the upstream relay.
			if _, err := localUDP.WriteTo(buf[:n], upstreamUDPAddr); err != nil {
				log.Printf("[udprelay] client→upstream write error: %v", err)
				relayCancel()
				return
			}
		}
	}()

	// 7. Relay: upstream → client.
	buf := make([]byte, maxUDPPacket)
	for {
		select {
		case <-relayCtx.Done():
			return
		default:
		}
		localUDP.SetReadDeadline(time.Now().Add(readTimeout))
		n, _, err := localUDP.ReadFrom(buf)
		if err != nil {
			if relayCtx.Err() != nil {
				return
			}
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			log.Printf("[udprelay] upstream→client read error: %v", err)
			return
		}
		if clientUDPAddr == nil {
			// Haven't seen a packet from the client yet; drop.
			continue
		}
		if _, err := localUDP.WriteTo(buf[:n], clientUDPAddr); err != nil {
			log.Printf("[udprelay] upstream→client write error: %v", err)
			return
		}
	}
}

// dialUpstreamUDPAssociate sends a UDP ASSOCIATE request to the upstream
// SOCKS5 proxy and returns the TCP keepalive connection plus the BND address.
func dialUpstreamUDPAssociate(ctx context.Context, spec *config.UpstreamSpec, req *socks5.Request, timeout time.Duration) (net.Conn, string, uint16, error) {
	d := net.Dialer{Timeout: timeout}
	conn, err := d.DialContext(ctx, "tcp", spec.Addr())
	if err != nil {
		return nil, "", 0, fmt.Errorf("udprelay: connect to upstream %s: %w", spec.Addr(), err)
	}

	conn.SetDeadline(time.Now().Add(timeout))

	// --- Method negotiation ---
	if spec.User != "" {
		conn.Write([]byte{0x05, 0x02, 0x00, 0x02})
	} else {
		conn.Write([]byte{0x05, 0x01, 0x00})
	}

	var resp [2]byte
	if _, err := io.ReadFull(conn, resp[:]); err != nil {
		conn.Close()
		return nil, "", 0, fmt.Errorf("udprelay: socks5 greeting: %w", err)
	}
	if resp[0] != 0x05 {

		conn.Close()
		return nil, "", 0, fmt.Errorf("udprelay: socks5 version %d", resp[0])
	}

	if resp[1] == 0x02 {
		if err := socks5Auth(conn, spec.User, spec.Pass); err != nil {
			conn.Close()
			return nil, "", 0, err
		}
	} else if resp[1] != 0x00 {
		conn.Close()
		return nil, "", 0, fmt.Errorf("udprelay: socks5 method %d not supported", resp[1])
	}

	// --- UDP ASSOCIATE request (CMD=0x03) ---
	// Use the client's declared address from the original request.
	cmdReq := []byte{0x05, 0x03, 0x00} // VER CMD RSV

	ip := net.ParseIP(req.DestHost)
	if ip == nil {
		// Domain name.
		cmdReq = append(cmdReq, socks5.AtypDomain, byte(len(req.DestHost)))
		cmdReq = append(cmdReq, []byte(req.DestHost)...)
	} else if v4 := ip.To4(); v4 != nil {
		cmdReq = append(cmdReq, socks5.AtypIPv4)
		cmdReq = append(cmdReq, v4...)
	} else {
		cmdReq = append(cmdReq, socks5.AtypIPv6)
		cmdReq = append(cmdReq, ip.To16()...)
	}

	var portBytes [2]byte
	binary.BigEndian.PutUint16(portBytes[:], req.DestPort)
	cmdReq = append(cmdReq, portBytes[:]...)

	if _, err := conn.Write(cmdReq); err != nil {
		conn.Close()
		return nil, "", 0, fmt.Errorf("udprelay: socks5 UDP ASSOCIATE write: %w", err)
	}

	// Read reply: VER REP RSV ATYP BND.ADDR BND.PORT
	var replyHead [4]byte
	if _, err := io.ReadFull(conn, replyHead[:]); err != nil {
		conn.Close()
		return nil, "", 0, fmt.Errorf("udprelay: socks5 UDP ASSOCIATE reply: %w", err)
	}
	if replyHead[1] != 0x00 {
		conn.Close()
		return nil, "", 0, fmt.Errorf("udprelay: socks5 UDP ASSOCIATE failed: rep=%d", replyHead[1])
	}

	// Parse BND address.
	var bndHost string
	switch replyHead[3] {
	case socks5.AtypIPv4:
		var addr [4]byte
		if _, err := io.ReadFull(conn, addr[:]); err != nil {
			conn.Close()
			return nil, "", 0, fmt.Errorf("udprelay: read bnd ipv4: %w", err)
		}
		bndHost = net.IP(addr[:]).String()
	case socks5.AtypIPv6:
		var addr [16]byte
		if _, err := io.ReadFull(conn, addr[:]); err != nil {
			conn.Close()
			return nil, "", 0, fmt.Errorf("udprelay: read bnd ipv6: %w", err)
		}
		bndHost = net.IP(addr[:]).String()
	case socks5.AtypDomain:
		var lenBuf [1]byte
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			conn.Close()
			return nil, "", 0, fmt.Errorf("udprelay: read bnd domain len: %w", err)
		}
		domain := make([]byte, lenBuf[0])
		if _, err := io.ReadFull(conn, domain); err != nil {
			conn.Close()
			return nil, "", 0, fmt.Errorf("udprelay: read bnd domain: %w", err)
		}
		bndHost = string(domain)
	default:
		conn.Close()
		return nil, "", 0, fmt.Errorf("udprelay: unsupported bnd atyp %d", replyHead[3])
	}

	var bndPortBuf [2]byte
	if _, err := io.ReadFull(conn, bndPortBuf[:]); err != nil {
		conn.Close()
		return nil, "", 0, fmt.Errorf("udprelay: read bnd port: %w", err)
	}
	bndPort := binary.BigEndian.Uint16(bndPortBuf[:])

	// If the upstream replies with 0.0.0.0, use the upstream's TCP address.
	if bndHost == "0.0.0.0" || bndHost == "::" {
		host, _, _ := net.SplitHostPort(spec.Addr())
		bndHost = host
	}

	// Clear deadline — the TCP connection is now a keepalive.
	conn.SetDeadline(time.Time{})

	return conn, bndHost, bndPort, nil
}

// socks5Auth performs RFC 1929 username/password authentication.
func socks5Auth(conn net.Conn, user, pass string) error {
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
		return fmt.Errorf("udprelay: socks5 auth write: %w", err)
	}

	var resp [2]byte
	if _, err := io.ReadFull(conn, resp[:]); err != nil {
		return fmt.Errorf("udprelay: socks5 auth read: %w", err)
	}
	if resp[1] != 0x00 {
		return fmt.Errorf("udprelay: socks5 auth rejected (status %d)", resp[1])
	}
	return nil
}
