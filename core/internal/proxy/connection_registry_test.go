package proxy

import (
	"net"
	"testing"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
)

// TestTerminateScopeUnblocksSplicedTunnel reproduces the handler
// topology: a CONNECT tunnel copied with BidirectionalCopy (splice(2)
// on Linux for real TCP sockets) whose upstream conn is registered
// in a scope. Terminating the scope must return promptly and end the
// tunnel copy — a plain conn.Close() from another goroutine can block
// against the SyscallConn callback that splicePump runs inside.
func TestTerminateScopeUnblocksSplicedTunnel(t *testing.T) {
	addr, _ := startMockConnectUpstream(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	type acceptRes struct {
		conn net.Conn
		err  error
	}
	accepted := make(chan acceptRes, 1)
	go func() {
		c, err := ln.Accept()
		accepted <- acceptRes{c, err}
	}()
	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer clientConn.Close()
	serverConn := (<-accepted).conn
	defer serverConn.Close()

	upstreamProxy := &models.Proxy{ID: 11, Address: addr, Protocol: "http", Status: "active"}
	upstreamConn, err := connectViaHTTPStandalone(upstreamProxy, "example.com:443", 5*time.Second)
	if err != nil {
		t.Fatalf("connect via mock upstream: %v", err)
	}
	registry := NewConnectionRegistry()
	// Mirrors the handler: both tunnel ends are registered so
	// termination can shut down both splice directions.
	registry.Register(1, 11, upstreamConn, serverConn)

	copyDone := make(chan error, 1)
	go func() { copyDone <- BidirectionalCopy(serverConn, upstreamConn) }()

	// Sanity: data flows client -> tunnel -> echo mock -> back.
	clientConn.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := clientConn.Write([]byte("ping")); err != nil {
		t.Fatalf("client write: %v", err)
	}
	buf := make([]byte, 4)
	if _, err := clientConn.Read(buf); err != nil {
		t.Fatalf("client read echo: %v", err)
	}
	clientConn.SetDeadline(time.Time{})

	termDone := make(chan int, 1)
	go func() { termDone <- registry.TerminateScope(1) }()
	select {
	case n := <-termDone:
		if n != 1 {
			t.Fatalf("terminated = %d, want 1", n)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("TerminateScope blocked for >3s (blocked conn.Close against splice callback)")
	}

	select {
	case <-copyDone:
	case <-time.After(3 * time.Second):
		t.Fatal("tunnel copy did not end after termination")
	}

	clientConn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := clientConn.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected client connection to be closed after termination")
	}
}
