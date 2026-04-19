// Package socks5 implements a minimal SOCKS5 server (RFC 1928).
package socks5

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
)

// SOCKS5 commands.
const (
	CmdConnect      byte = 0x01
	CmdBind         byte = 0x02
	CmdUDPAssociate byte = 0x03
)

// Address types.
const (
	AtypIPv4   byte = 0x01
	AtypDomain byte = 0x03
	AtypIPv6   byte = 0x04
)

// SOCKS5 reply codes.
const (
	RepSuccess          byte = 0x00
	RepGeneralFailure   byte = 0x01
	RepConnNotAllowed   byte = 0x02
	RepNetworkUnreach   byte = 0x03
	RepHostUnreach      byte = 0x04
	RepConnRefused      byte = 0x05
	RepTTLExpired       byte = 0x06
	RepCmdNotSupported  byte = 0x07
	RepAtypNotSupported byte = 0x08
)

// Request holds a parsed SOCKS5 request.
type Request struct {
	Command  byte   // CmdConnect or CmdUDPAssociate
	DestAddr string // host:port
	DestHost string // hostname or IP string
	DestPort uint16
}

// Handshake performs the SOCKS5 method negotiation (no-auth only).
// Uses stack-allocated arrays to avoid heap allocations on the hot path.
func Handshake(conn net.Conn) error {
	// Read version and method count — stack array, zero alloc.
	var header [2]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return fmt.Errorf("socks5: read greeting: %w", err)
	}
	if header[0] != 0x05 {
		return fmt.Errorf("socks5: unsupported version %d", header[0])
	}

	nMethods := int(header[1])
	// Most clients send 1–3 methods; use a stack array for the common case.
	var methodsBuf [8]byte
	methods := methodsBuf[:nMethods]
	if nMethods > len(methodsBuf) {
		methods = make([]byte, nMethods)
	}
	if _, err := io.ReadFull(conn, methods); err != nil {
		return fmt.Errorf("socks5: read methods: %w", err)
	}

	// Accept no-auth (0x00).
	hasNoAuth := false
	for _, m := range methods {
		if m == 0x00 {
			hasNoAuth = true
			break
		}
	}
	if !hasNoAuth {
		conn.Write([]byte{0x05, 0xFF})
		return errors.New("socks5: no acceptable auth method")
	}

	_, err := conn.Write([]byte{0x05, 0x00})
	return err
}

// ReadRequest reads and parses a SOCKS5 request after handshake.
// Supports CMD CONNECT (0x01) and CMD UDP ASSOCIATE (0x03).
// Uses stack-allocated arrays to avoid heap allocations on the hot path.
func ReadRequest(conn net.Conn) (*Request, error) {
	// VER CMD RSV ATYP — stack array, zero alloc.
	var header [4]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil, fmt.Errorf("socks5: read request header: %w", err)
	}
	if header[0] != 0x05 {
		return nil, fmt.Errorf("socks5: request version %d", header[0])
	}
	cmd := header[1]
	if cmd != CmdConnect && cmd != CmdUDPAssociate {
		SendReply(conn, RepCmdNotSupported, nil, 0)
		return nil, fmt.Errorf("socks5: unsupported command %d", cmd)
	}

	req := &Request{Command: cmd}
	atyp := header[3]

	switch atyp {
	case AtypIPv4:
		var addr [4]byte
		if _, err := io.ReadFull(conn, addr[:]); err != nil {
			return nil, fmt.Errorf("socks5: read ipv4: %w", err)
		}
		req.DestHost = net.IP(addr[:]).String()

	case AtypDomain:
		var lenBuf [1]byte
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			return nil, fmt.Errorf("socks5: read domain len: %w", err)
		}
		// Domain names are max 255 bytes; use stack array.
		var domainBuf [255]byte
		domain := domainBuf[:lenBuf[0]]
		if _, err := io.ReadFull(conn, domain); err != nil {
			return nil, fmt.Errorf("socks5: read domain: %w", err)
		}
		req.DestHost = string(domain)

	case AtypIPv6:
		var addr [16]byte
		if _, err := io.ReadFull(conn, addr[:]); err != nil {
			return nil, fmt.Errorf("socks5: read ipv6: %w", err)
		}
		req.DestHost = net.IP(addr[:]).String()

	default:
		SendReply(conn, RepAtypNotSupported, nil, 0)
		return nil, fmt.Errorf("socks5: unsupported atyp %d", atyp)
	}

	// Read port (2 bytes, big-endian) — stack array.
	var portBuf [2]byte
	if _, err := io.ReadFull(conn, portBuf[:]); err != nil {
		return nil, fmt.Errorf("socks5: read port: %w", err)
	}
	req.DestPort = binary.BigEndian.Uint16(portBuf[:])
	req.DestAddr = net.JoinHostPort(req.DestHost, strconv.FormatUint(uint64(req.DestPort), 10))

	return req, nil
}

// SendReply writes a SOCKS5 reply to the client.
// Uses a stack-allocated array to avoid heap allocation.
func SendReply(conn net.Conn, rep byte, bindAddr net.IP, bindPort uint16) error {
	// Max reply size: 3 (header) + 1 (atyp) + 16 (IPv6) + 2 (port) = 22
	var buf [22]byte
	buf[0] = 0x05
	buf[1] = rep
	buf[2] = 0x00

	if bindAddr == nil {
		bindAddr = net.IPv4zero
	}

	n := 3
	if v4 := bindAddr.To4(); v4 != nil {
		buf[n] = AtypIPv4
		n++
		copy(buf[n:], v4)
		n += 4
	} else {
		buf[n] = AtypIPv6
		n++
		copy(buf[n:], bindAddr.To16())
		n += 16
	}

	buf[n] = byte(bindPort >> 8)
	buf[n+1] = byte(bindPort)
	n += 2

	_, err := conn.Write(buf[:n])
	return err
}
