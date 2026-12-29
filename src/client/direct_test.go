package client

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/MarchSnow-1/PortRelay/config"
)

func runDirectTest(t *testing.T, proxy *config.Proxy) (*DirectClient, <-chan error) {
	t.Helper()
	d := NewDirectClient(proxy)
	done := make(chan error, 1)
	go func() { done <- d.Start() }()
	t.Cleanup(d.Stop)
	return d, done
}

func directResult(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("direct client did not exit")
	}
	return nil
}

func TestDirectAllReportsBindFailure(t *testing.T) {
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	_, done := runDirectTest(t, &config.Proxy{Protocol: "all", Listen: busy.Addr().String(), Target: "127.0.0.1:1"})
	if directResult(t, done) == nil {
		t.Fatal("expected TCP bind error")
	}
}

func TestDirectTCPHalfClose(t *testing.T) {
	upstream, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	d := NewDirectClient(&config.Proxy{Target: upstream.Addr().String()})
	defer d.Stop()
	c, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(3 * time.Second))
	local, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	d.wg.Add(1)
	go d.handleTCPConn(local)
	upstream.(*net.TCPListener).SetDeadline(time.Now().Add(3 * time.Second))
	remote, err := upstream.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	remote.SetDeadline(time.Now().Add(3 * time.Second))
	if err := c.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(remote); err != nil {
		t.Fatal(err)
	}
	if _, err := remote.Write([]byte("reply")); err != nil {
		t.Fatal(err)
	}
	remote.Close()
	if got, err := io.ReadAll(c); err != nil || string(got) != "reply" {
		t.Fatalf("reply %q, err %v", got, err)
	}
	d.wg.Wait()
}

func TestDirectUDPStopWithActiveSession(t *testing.T) {
	upstream, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer upstream.Close()
	reserved, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := reserved.LocalAddr()
	reserved.Close()
	c, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	d, done := runDirectTest(t, &config.Proxy{Protocol: "udp", Listen: addr.String(), Target: upstream.LocalAddr().String()})
	var buf [4]byte
	until := time.Now().Add(3 * time.Second)
	for {
		if _, err := c.WriteTo([]byte("ping"), addr); err != nil {
			t.Fatal(err)
		}
		upstream.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		n, peer, err := upstream.ReadFrom(buf[:])
		if err != nil {
			if time.Now().Before(until) {
				continue
			}
			t.Fatal(err)
		}
		if _, err := upstream.WriteTo(buf[:n], peer); err != nil {
			t.Fatal(err)
		}
		break
	}
	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	n, _, err := c.ReadFrom(buf[:])
	if err != nil || string(buf[:n]) != "ping" {
		t.Fatalf("echo %q, err %v", buf[:n], err)
	}
	d.Stop()
	if err := directResult(t, done); err != nil {
		t.Fatal(err)
	}
}
