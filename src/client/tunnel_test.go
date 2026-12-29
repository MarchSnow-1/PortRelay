package client

import (
	"net"
	"testing"
	"time"

	"github.com/MarchSnow-1/PortRelay/config"
	"github.com/MarchSnow-1/PortRelay/protocol"
)

func TestTunnelReconnect(t *testing.T) {
	listen := func() *net.TCPListener {
		l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		return l
	}
	srv := listen()
	c := NewTunnelClient(&config.Proxy{Transport: "tcp", ServerIP: srv.Addr().String()})
	c.tcpListener = listen()
	u, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	c.udpConn = u
	c.reconnectInterval = time.Millisecond
	done := make(chan error, 1)
	go func() { done <- c.connectAndRelay() }()
	defer func() {
		c.Stop()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("Stop blocked")
		}
	}()
	for i := 0; i < 3; i++ {
		deadline := time.Now().Add(3 * time.Second)
		srv.SetDeadline(deadline)
		remote, err := srv.Accept()
		if err != nil {
			t.Fatal(err)
		}
		defer remote.Close()
		remote.SetDeadline(deadline)
		if _, err := protocol.ReadFrame(remote); err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			return
		} // Stop while awaiting handshake.
		ack := protocol.EncodeHandshakeAck(&protocol.HandshakeAck{AcceptedProto: protocol.TransportTCP})
		if err := protocol.WriteFrame(remote, &protocol.Frame{Type: protocol.FrameHandshakeAck, Payload: ack}); err != nil {
			t.Fatal(err)
		}
		local, err := net.DialTimeout("tcp", c.tcpListener.Addr().String(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer local.Close()
		local.SetDeadline(deadline)
		if _, err := local.Write([]byte("hello")); err != nil {
			t.Fatal(err)
		}
		f, err := protocol.ReadFrame(remote)
		if err != nil {
			t.Fatal(err)
		}
		d, err := protocol.DecodeData(f.Payload)
		if err != nil || string(d.InnerPayload) != "hello" {
			t.Fatalf("unexpected data %v %v", d, err)
		}
		if i == 1 {
			payload := protocol.EncodeClose(&protocol.CloseFrame{SessionID: d.SessionID})
			if err := protocol.WriteFrame(remote, &protocol.Frame{Type: protocol.FrameClose, Payload: payload}); err != nil {
				t.Fatal(err)
			}
		} else {
			remote.Close()
		}
		if _, err := local.Read(make([]byte, 1)); err == nil {
			t.Fatal("session still open")
		} else if e, ok := err.(net.Error); ok && e.Timeout() {
			t.Fatal(e)
		}
		remote.Close()
	}
}

func TestTunnelUDPIndex(t *testing.T) {
	c := NewTunnelClient(&config.Proxy{})
	defer c.Stop()
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1234}
	id := c.getOrCreateSession(addr)
	if c.getOrCreateSession(addr) != id || c.sessionsByID[id] != c.sessions[addr.String()] {
		t.Fatal("inconsistent session maps")
	}
	c.removeSession(id)
	if len(c.sessionsByID)+len(c.sessions) != 0 {
		t.Fatal("stale session")
	}
}
