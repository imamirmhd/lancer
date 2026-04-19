package socks5

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"
	"time"
)

// mockConn implements net.Conn for testing.
type mockConn struct {
	readBuf  *bytes.Buffer
	writeBuf *bytes.Buffer
}

func newMockConn(input []byte) *mockConn {
	return &mockConn{
		readBuf:  bytes.NewBuffer(input),
		writeBuf: &bytes.Buffer{},
	}
}

func (m *mockConn) Read(b []byte) (int, error)         { return m.readBuf.Read(b) }
func (m *mockConn) Write(b []byte) (int, error)        { return m.writeBuf.Write(b) }
func (m *mockConn) Close() error                       { return nil }
func (m *mockConn) LocalAddr() net.Addr                { return &net.TCPAddr{} }
func (m *mockConn) RemoteAddr() net.Addr               { return &net.TCPAddr{} }
func (m *mockConn) SetDeadline(t time.Time) error      { return nil }
func (m *mockConn) SetReadDeadline(t time.Time) error  { return nil }
func (m *mockConn) SetWriteDeadline(t time.Time) error { return nil }

func TestHandshakeNoAuth(t *testing.T) {
	input := []byte{0x05, 0x01, 0x00}
	conn := newMockConn(input)

	err := Handshake(conn)
	if err != nil {
		t.Fatalf("Handshake error: %v", err)
	}

	reply := conn.writeBuf.Bytes()
	if len(reply) != 2 || reply[0] != 0x05 || reply[1] != 0x00 {
		t.Errorf("reply = %x, want 0500", reply)
	}
}

func TestHandshakeNoAcceptableMethod(t *testing.T) {
	input := []byte{0x05, 0x01, 0x02}
	conn := newMockConn(input)

	err := Handshake(conn)
	if err == nil {
		t.Fatal("expected error for no acceptable method")
	}
}

func TestReadRequestIPv4(t *testing.T) {
	var buf bytes.Buffer
	buf.Write([]byte{0x05, 0x01, 0x00, 0x01})
	buf.Write(net.ParseIP("10.0.0.1").To4())
	binary.Write(&buf, binary.BigEndian, uint16(80))

	conn := newMockConn(buf.Bytes())
	req, err := ReadRequest(conn)
	if err != nil {
		t.Fatalf("ReadRequest error: %v", err)
	}
	if req.DestHost != "10.0.0.1" {
		t.Errorf("host = %q, want 10.0.0.1", req.DestHost)
	}
	if req.DestPort != 80 {
		t.Errorf("port = %d, want 80", req.DestPort)
	}
	if req.DestAddr != "10.0.0.1:80" {
		t.Errorf("addr = %q, want 10.0.0.1:80", req.DestAddr)
	}
}

func TestReadRequestDomain(t *testing.T) {
	var buf bytes.Buffer
	domain := "example.com"
	buf.Write([]byte{0x05, 0x01, 0x00, 0x03})
	buf.WriteByte(byte(len(domain)))
	buf.WriteString(domain)
	binary.Write(&buf, binary.BigEndian, uint16(443))

	conn := newMockConn(buf.Bytes())
	req, err := ReadRequest(conn)
	if err != nil {
		t.Fatalf("ReadRequest error: %v", err)
	}
	if req.DestHost != "example.com" {
		t.Errorf("host = %q, want example.com", req.DestHost)
	}
	if req.DestPort != 443 {
		t.Errorf("port = %d, want 443", req.DestPort)
	}
}

func TestReadRequestIPv6(t *testing.T) {
	var buf bytes.Buffer
	buf.Write([]byte{0x05, 0x01, 0x00, 0x04})
	buf.Write(net.ParseIP("::1").To16())
	binary.Write(&buf, binary.BigEndian, uint16(8080))

	conn := newMockConn(buf.Bytes())
	req, err := ReadRequest(conn)
	if err != nil {
		t.Fatalf("ReadRequest error: %v", err)
	}
	if req.DestHost != "::1" {
		t.Errorf("host = %q, want ::1", req.DestHost)
	}
	if req.DestPort != 8080 {
		t.Errorf("port = %d, want 8080", req.DestPort)
	}
}

func TestSendReply(t *testing.T) {
	conn := newMockConn(nil)
	err := SendReply(conn, RepSuccess, net.IPv4(127, 0, 0, 1), 1080)
	if err != nil {
		t.Fatalf("SendReply error: %v", err)
	}

	reply := conn.writeBuf.Bytes()
	if reply[0] != 0x05 || reply[1] != RepSuccess {
		t.Errorf("reply header = %x, want 05 00", reply[:2])
	}
	if reply[3] != AtypIPv4 {
		t.Errorf("reply atyp = %x, want %x (IPv4)", reply[3], AtypIPv4)
	}
}

func TestReadRequestUDPAssociate(t *testing.T) {
	var buf bytes.Buffer
	// CMD=0x03 (UDP ASSOCIATE), ATYP=0x01 (IPv4), addr=0.0.0.0, port=0
	buf.Write([]byte{0x05, 0x03, 0x00, 0x01})
	buf.Write(net.IPv4zero.To4())
	binary.Write(&buf, binary.BigEndian, uint16(0))

	conn := newMockConn(buf.Bytes())
	req, err := ReadRequest(conn)
	if err != nil {
		t.Fatalf("ReadRequest error: %v", err)
	}
	if req.Command != CmdUDPAssociate {
		t.Errorf("command = %d, want %d (UDP ASSOCIATE)", req.Command, CmdUDPAssociate)
	}
	if req.DestHost != "0.0.0.0" {
		t.Errorf("host = %q, want 0.0.0.0", req.DestHost)
	}
	if req.DestPort != 0 {
		t.Errorf("port = %d, want 0", req.DestPort)
	}
}

func TestReadRequestConnectCommand(t *testing.T) {
	var buf bytes.Buffer
	buf.Write([]byte{0x05, 0x01, 0x00, 0x01})
	buf.Write(net.ParseIP("10.0.0.1").To4())
	binary.Write(&buf, binary.BigEndian, uint16(80))

	conn := newMockConn(buf.Bytes())
	req, err := ReadRequest(conn)
	if err != nil {
		t.Fatalf("ReadRequest error: %v", err)
	}
	if req.Command != CmdConnect {
		t.Errorf("command = %d, want %d (CONNECT)", req.Command, CmdConnect)
	}
}

func TestReadRequestBindRejected(t *testing.T) {
	var buf bytes.Buffer
	// CMD=0x02 (BIND) should be rejected.
	buf.Write([]byte{0x05, 0x02, 0x00, 0x01})
	buf.Write(net.IPv4zero.To4())
	binary.Write(&buf, binary.BigEndian, uint16(80))

	conn := newMockConn(buf.Bytes())
	_, err := ReadRequest(conn)
	if err == nil {
		t.Fatal("expected error for BIND command")
	}
	// Verify CMD_NOT_SUPPORTED reply was sent.
	reply := conn.writeBuf.Bytes()
	if len(reply) < 2 || reply[1] != RepCmdNotSupported {
		t.Errorf("expected RepCmdNotSupported reply, got %x", reply)
	}
}

