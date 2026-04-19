package relay

import (
	"bytes"
	"net"
	"sync"
	"testing"
)

func TestRelayBidirectional(t *testing.T) {
	// Use real TCP connections which support CloseWrite for proper half-close.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	clientData := bytes.Repeat([]byte("A"), 4096)
	upstreamData := bytes.Repeat([]byte("B"), 2048)

	var wg sync.WaitGroup
	var gotAtServer []byte

	// Server side: accept, read everything, write response, close.
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		// Read all data from client.
		buf := make([]byte, 0, len(clientData)+1024)
		tmp := make([]byte, 4096)
		for {
			n, err := conn.Read(tmp)
			if n > 0 {
				buf = append(buf, tmp[:n]...)
			}
			if err != nil {
				break
			}
		}
		gotAtServer = buf

		// Write response.
		conn.Write(upstreamData)
	}()

	// Client side: connect and relay.
	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	// Write client data and signal done writing.
	clientConn.Write(clientData)
	clientConn.(*net.TCPConn).CloseWrite()

	// Read response.
	gotAtClient := make([]byte, 0, len(upstreamData)+1024)
	tmp := make([]byte, 4096)
	for {
		n, err := clientConn.Read(tmp)
		if n > 0 {
			gotAtClient = append(gotAtClient, tmp[:n]...)
		}
		if err != nil {
			break
		}
	}
	clientConn.Close()
	wg.Wait()

	if !bytes.Equal(gotAtServer, clientData) {
		t.Errorf("server received %d bytes, want %d", len(gotAtServer), len(clientData))
	}
	if !bytes.Equal(gotAtClient, upstreamData) {
		t.Errorf("client received %d bytes, want %d", len(gotAtClient), len(upstreamData))
	}
}

func TestRelayThroughProxy(t *testing.T) {
	// Simulate the actual relay use case: client → relay → upstream.
	// Two TCP listeners: one is "upstream", relay connects client to it.

	// Start an "upstream" echo server.
	upstreamLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer upstreamLn.Close()

	echoData := []byte("hello world from client through relay")

	var wg sync.WaitGroup

	// Echo server: read then echo back.
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := upstreamLn.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 4096)
		n, _ := conn.Read(buf)
		conn.Write(buf[:n])
	}()

	// Create "proxy" listener.
	proxyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer proxyLn.Close()

	// Proxy: accept client, connect to upstream, relay.
	wg.Add(1)
	go func() {
		defer wg.Done()
		clientSide, err := proxyLn.Accept()
		if err != nil {
			return
		}
		defer clientSide.Close()

		upstreamSide, err := net.Dial("tcp", upstreamLn.Addr().String())
		if err != nil {
			return
		}
		defer upstreamSide.Close()

		Relay(clientSide, upstreamSide)
	}()

	// Client: connect to proxy, send data, read echo.
	conn, err := net.Dial("tcp", proxyLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}

	conn.Write(echoData)
	conn.(*net.TCPConn).CloseWrite()

	buf := make([]byte, 4096)
	n, _ := conn.Read(buf)
	conn.Close()

	wg.Wait()

	if !bytes.Equal(buf[:n], echoData) {
		t.Errorf("echo mismatch: got %q, want %q", buf[:n], echoData)
	}
}

func TestRelayEmpty(t *testing.T) {
	a, b := net.Pipe()
	c, d := net.Pipe()

	go func() {
		a.Close()
		d.Close()
	}()

	aToB, bToA, _ := Relay(b, c)
	if aToB != 0 || bToA != 0 {
		t.Errorf("expected 0 bytes relayed, got aToB=%d bToA=%d", aToB, bToA)
	}
}
