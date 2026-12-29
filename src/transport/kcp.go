package transport

import (
	"encoding/binary"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/MarchSnow-1/PortRelay/protocol"
	"github.com/xtaci/kcp-go/v5"
)

const (
	kcpMTU      = 1400
	kcpWindow   = 128
	kcpInterval = 10
)

// KCPConn wraps a KCP conversation as a byte stream.
type KCPConn struct {
	convID                uint32
	kcp                   *kcp.KCP
	owned                 *net.UDPConn
	remoteAddr, localAddr net.Addr

	// The low-level KCP API is not safe for concurrent use. Its output
	// callback runs synchronously with mu held.
	mu                          sync.Mutex
	changed                     *sync.Cond
	writeMu                     sync.Mutex // preserve Write boundaries across window waits
	buf, pending                []byte
	closed                      bool
	closeCh                     chan struct{}
	readDeadline, writeDeadline time.Time
}

func DialKCP(address string) (*KCPConn, error) {
	addr, err := net.ResolveUDPAddr("udp", address)
	if err != nil {
		return nil, err
	}
	conn, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		return nil, err
	}
	return FromUDP(conn), nil
}

// FromUDP takes ownership of a connected UDP socket after the handshake.
func FromUDP(conn *net.UDPConn) *KCPConn {
	conn.SetDeadline(time.Time{})
	id := protocol.SecureUint32()
	// The server reserves packets beginning with Magic for native frames.
	for byte(id) == protocol.Magic {
		id = protocol.SecureUint32()
	}
	kc := newKCPConn(id, conn, conn.RemoteAddr(), conn.LocalAddr(), conn)
	go func() {
		defer kc.Close()
		buf := make([]byte, kcpMTU+1)
		for {
			n, err := conn.Read(buf)
			if err != nil {
				return
			}
			kc.Input(buf[:n])
		}
	}()
	return kc
}

// NewKCPConn borrows a shared server socket. The caller dispatches packets via Input.
func NewKCPConn(id uint32, conn net.PacketConn, remote, local net.Addr) *KCPConn {
	return newKCPConn(id, conn, remote, local, nil)
}

func newKCPConn(id uint32, conn net.PacketConn, remote, local net.Addr, owned *net.UDPConn) *KCPConn {
	kc := &KCPConn{convID: id, owned: owned, remoteAddr: remote, localAddr: local, closeCh: make(chan struct{})}
	kc.changed = sync.NewCond(&kc.mu)
	kc.kcp = kcp.NewKCP(id, func(data []byte, n int) {
		if owned != nil {
			owned.Write(data[:n])
		} else {
			conn.WriteTo(data[:n], remote)
		}
	})
	kc.kcp.SetMtu(kcpMTU)
	kc.kcp.WndSize(kcpWindow, kcpWindow)
	kc.kcp.NoDelay(1, kcpInterval, 2, 1)
	go kc.updateLoop()
	return kc
}

func (k *KCPConn) updateLoop() {
	ticker := time.NewTicker(kcpInterval * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-k.closeCh:
			return
		case <-ticker.C:
			k.mu.Lock()
			if !k.closed {
				k.kcp.Update()
			}
			k.mu.Unlock()
		}
	}
}

func (k *KCPConn) Input(data []byte) {
	if len(data) > kcpMTU {
		return
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.closed {
		k.kcp.Input(data, kcp.IKCP_PACKET_REGULAR, false)
		k.changed.Broadcast()
	}
}

// wait sleeps until Input, Close, or a deadline change wakes the caller.
func (k *KCPConn) wait(deadline time.Time) {
	if !deadline.IsZero() {
		timer := time.AfterFunc(time.Until(deadline), func() {
			k.mu.Lock()
			k.changed.Broadcast()
			k.mu.Unlock()
		})
		defer timer.Stop()
	}
	k.changed.Wait()
}

func (k *KCPConn) Read(b []byte) (int, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for {
		if k.closed {
			return 0, net.ErrClosed
		}
		if !k.readDeadline.IsZero() && !time.Now().Before(k.readDeadline) {
			return 0, os.ErrDeadlineExceeded
		}
		if len(b) == 0 {
			return 0, nil
		}
		if len(k.pending) > 0 {
			n := copy(b, k.pending)
			k.pending = k.pending[n:]
			return n, nil
		}
		size := k.kcp.PeekSize()
		if size < 0 {
			k.wait(k.readDeadline)
			continue
		}
		if size <= len(b) {
			if n := k.kcp.Recv(b); n > 0 {
				return n, nil
			}
			continue
		}
		// KCP consumes a complete message at once, even for a 4-byte frame header.
		if cap(k.buf) < size {
			k.buf = make([]byte, size)
		}
		n := k.kcp.Recv(k.buf[:size])
		if n > 0 {
			k.pending = k.buf[:n]
		}
	}
}

func (k *KCPConn) Write(b []byte) (int, error) {
	k.writeMu.Lock()
	defer k.writeMu.Unlock()
	k.mu.Lock()
	defer k.mu.Unlock()
	written := 0
	for {
		if k.closed {
			return written, net.ErrClosed
		}
		if !k.writeDeadline.IsZero() && !time.Now().Before(k.writeDeadline) {
			return written, os.ErrDeadlineExceeded
		}
		if written == len(b) {
			return written, nil
		}
		if k.kcp.WaitSnd() >= kcpWindow {
			k.wait(k.writeDeadline)
			continue
		}
		// Bound both the queue and the number of fragments per KCP message.
		size := min(len(b)-written, 64*1024)
		if k.kcp.Send(b[written:written+size]) < 0 {
			return written, io.ErrShortWrite
		}
		written += size
	}
}

func (k *KCPConn) Close() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !k.closed {
		k.closed = true
		close(k.closeCh)
		k.changed.Broadcast()
		if k.owned != nil {
			return k.owned.Close()
		}
	}
	return nil
}

func (k *KCPConn) IsClosed() bool                     { k.mu.Lock(); defer k.mu.Unlock(); return k.closed }
func (k *KCPConn) LocalAddr() net.Addr                { return k.localAddr }
func (k *KCPConn) RemoteAddr() net.Addr               { return k.remoteAddr }
func (k *KCPConn) SetDeadline(t time.Time) error      { return k.setDeadline(t, true, true) }
func (k *KCPConn) SetReadDeadline(t time.Time) error  { return k.setDeadline(t, true, false) }
func (k *KCPConn) SetWriteDeadline(t time.Time) error { return k.setDeadline(t, false, true) }
func (k *KCPConn) setDeadline(t time.Time, read, write bool) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.closed {
		return net.ErrClosed
	}
	if read {
		k.readDeadline = t
	}
	if write {
		k.writeDeadline = t
	}
	k.changed.Broadcast()
	return nil
}
func (k *KCPConn) ConvID() uint32 { return k.convID }

func ExtractConvID(data []byte) (uint32, bool) {
	if len(data) < kcp.IKCP_OVERHEAD || len(data) > kcpMTU {
		return 0, false
	}
	return binary.LittleEndian.Uint32(data), true
}
