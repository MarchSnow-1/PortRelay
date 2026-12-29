package transport

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

func TestKCPStream(t *testing.T) {
	listener, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := DialKCP(listener.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server := NewKCPConn(client.ConvID(), listener, client.LocalAddr(), listener.LocalAddr())
	defer server.Close()
	until := time.Now().Add(5 * time.Second)
	server.SetDeadline(until)
	client.SetDeadline(until)
	listener.SetReadDeadline(until)
	go func() {
		buf := make([]byte, 1500)
		for {
			n, _, err := listener.ReadFromUDP(buf)
			if err != nil {
				return
			}
			id, ok := ExtractConvID(buf[:n])
			if ok && id == server.ConvID() {
				server.Input(buf[:n])
			}
		}
	}()
	payload := bytes.Repeat([]byte("abcdefg"), 40000)
	done := make(chan error, 1)
	go func() {
		_, err := client.Write(payload)
		done <- err
	}()
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(server, got[:4]); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(server, got[4:]); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("stream mismatch")
	}
	if _, err := server.Write([]byte("ack")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(client, got[:3]); err != nil || string(got[:3]) != "ack" {
		t.Fatalf("ack %q, err %v", got[:3], err)
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := listener.SetDeadline(time.Time{}); err != nil {
		t.Fatal("shared socket was closed", err)
	}
}

func TestKCPCloseAndDeadline(t *testing.T) {
	listener, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	c, err := DialKCP(listener.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(30 * time.Millisecond))
	if _, err := c.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("deadline: %v", err)
	}
	c.SetDeadline(time.Time{})
	done := make(chan error, 2)
	go func() { _, err := c.Read(make([]byte, 1)); done <- err }()
	go func() { _, err := c.Write(make([]byte, 1<<20)); done <- err }()
	time.Sleep(20 * time.Millisecond)
	c.Close()
	for range 2 {
		select {
		case err := <-done:
			if !errors.Is(err, net.ErrClosed) {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("blocked after close")
		}
	}
	if !errors.Is(c.owned.SetDeadline(time.Time{}), net.ErrClosed) {
		t.Fatal("socket left open")
	}
}
