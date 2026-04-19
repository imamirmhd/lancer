package udprelay

import (
	"encoding/binary"
	"net"
	"testing"

	"github.com/imamirmhd/lancer/pkg/socks5"
)

func TestParseUDPHeaderIPv4(t *testing.T) {
	// Build a datagram: RSV(2) + FRAG(1) + ATYP(1) + IPv4(4) + PORT(2) + DATA
	var buf []byte
	buf = append(buf, 0x00, 0x00) // RSV
	buf = append(buf, 0x00)       // FRAG
	buf = append(buf, socks5.AtypIPv4)
	buf = append(buf, net.ParseIP("10.0.0.1").To4()...)
	portBuf := make([]byte, 2)
	binary.BigEndian.PutUint16(portBuf, 53)
	buf = append(buf, portBuf...)
	buf = append(buf, []byte("hello")...)

	h, err := ParseUDPHeader(buf)
	if err != nil {
		t.Fatalf("ParseUDPHeader error: %v", err)
	}
	if h.Frag != 0 {
		t.Errorf("frag = %d, want 0", h.Frag)
	}
	if h.Atyp != socks5.AtypIPv4 {
		t.Errorf("atyp = %d, want %d", h.Atyp, socks5.AtypIPv4)
	}
	if net.IP(h.DstAddr).String() != "10.0.0.1" {
		t.Errorf("dst addr = %s, want 10.0.0.1", net.IP(h.DstAddr).String())
	}
	if h.DstPort != 53 {
		t.Errorf("port = %d, want 53", h.DstPort)
	}
	if string(h.Data) != "hello" {
		t.Errorf("data = %q, want %q", string(h.Data), "hello")
	}
}

func TestParseUDPHeaderDomain(t *testing.T) {
	domain := "example.com"
	var buf []byte
	buf = append(buf, 0x00, 0x00) // RSV
	buf = append(buf, 0x00)       // FRAG
	buf = append(buf, socks5.AtypDomain)
	buf = append(buf, byte(len(domain)))
	buf = append(buf, []byte(domain)...)
	portBuf := make([]byte, 2)
	binary.BigEndian.PutUint16(portBuf, 443)
	buf = append(buf, portBuf...)
	buf = append(buf, []byte("world")...)

	h, err := ParseUDPHeader(buf)
	if err != nil {
		t.Fatalf("ParseUDPHeader error: %v", err)
	}
	if h.Atyp != socks5.AtypDomain {
		t.Errorf("atyp = %d, want %d", h.Atyp, socks5.AtypDomain)
	}
	if h.DstPort != 443 {
		t.Errorf("port = %d, want 443", h.DstPort)
	}
	if string(h.Data) != "world" {
		t.Errorf("data = %q, want %q", string(h.Data), "world")
	}
}

func TestParseUDPHeaderIPv6(t *testing.T) {
	var buf []byte
	buf = append(buf, 0x00, 0x00) // RSV
	buf = append(buf, 0x00)       // FRAG
	buf = append(buf, socks5.AtypIPv6)
	buf = append(buf, net.ParseIP("::1").To16()...)
	portBuf := make([]byte, 2)
	binary.BigEndian.PutUint16(portBuf, 8080)
	buf = append(buf, portBuf...)
	buf = append(buf, []byte("ipv6data")...)

	h, err := ParseUDPHeader(buf)
	if err != nil {
		t.Fatalf("ParseUDPHeader error: %v", err)
	}
	if h.Atyp != socks5.AtypIPv6 {
		t.Errorf("atyp = %d, want %d", h.Atyp, socks5.AtypIPv6)
	}
	if net.IP(h.DstAddr).String() != "::1" {
		t.Errorf("dst addr = %s, want ::1", net.IP(h.DstAddr).String())
	}
	if h.DstPort != 8080 {
		t.Errorf("port = %d, want 8080", h.DstPort)
	}
	if string(h.Data) != "ipv6data" {
		t.Errorf("data = %q, want %q", string(h.Data), "ipv6data")
	}
}

func TestBuildUDPDatagram(t *testing.T) {
	addr := net.ParseIP("10.0.0.1").To4()
	data := []byte("test payload")
	dgram := BuildUDPDatagram(0, socks5.AtypIPv4, addr, 53, data)

	// Parse it back.
	h, err := ParseUDPHeader(dgram)
	if err != nil {
		t.Fatalf("ParseUDPHeader error: %v", err)
	}
	if h.Frag != 0 {
		t.Errorf("frag = %d, want 0", h.Frag)
	}
	if net.IP(h.DstAddr).String() != "10.0.0.1" {
		t.Errorf("dst addr = %s, want 10.0.0.1", net.IP(h.DstAddr).String())
	}
	if h.DstPort != 53 {
		t.Errorf("port = %d, want 53", h.DstPort)
	}
	if string(h.Data) != "test payload" {
		t.Errorf("data = %q, want %q", string(h.Data), "test payload")
	}
}

func TestParseUDPHeaderTooShort(t *testing.T) {
	_, err := ParseUDPHeader([]byte{0x00, 0x00})
	if err == nil {
		t.Fatal("expected error for too-short datagram")
	}
}

func TestBuildAndParseRoundTrip(t *testing.T) {
	tests := []struct {
		name    string
		atyp    byte
		addr    []byte
		port    uint16
		data    []byte
	}{
		{"IPv4", socks5.AtypIPv4, net.ParseIP("192.168.1.1").To4(), 1234, []byte("abc")},
		{"IPv6", socks5.AtypIPv6, net.ParseIP("fe80::1").To16(), 5678, []byte("xyz")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dgram := BuildUDPDatagram(0, tt.atyp, tt.addr, tt.port, tt.data)
			h, err := ParseUDPHeader(dgram)
			if err != nil {
				t.Fatalf("ParseUDPHeader error: %v", err)
			}
			if h.DstPort != tt.port {
				t.Errorf("port = %d, want %d", h.DstPort, tt.port)
			}
			if string(h.Data) != string(tt.data) {
				t.Errorf("data = %q, want %q", string(h.Data), string(tt.data))
			}
		})
	}
}
