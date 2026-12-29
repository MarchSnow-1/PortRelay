package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"

	logger "github.com/donnie4w/go-logger/logger"

	"github.com/MarchSnow-1/PortRelay/config"
)

type DirectClient struct {
	proxy  *config.Proxy
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func NewDirectClient(proxy *config.Proxy) *DirectClient {
	ctx, cancel := context.WithCancel(context.Background())
	return &DirectClient{
		proxy:  proxy,
		ctx:    ctx,
		cancel: cancel,
	}
}

func (d *DirectClient) Start() error {
	logger.Info("[\"", d.proxy.Name, "\"] Starting ", d.proxy.Protocol, " forwarder: ",
		d.proxy.Listen, " -> ", d.proxy.Target)

	defer d.wg.Wait()
	switch d.proxy.Protocol {
	case "tcp":
		return d.startTCP()
	case "udp":
		return d.startUDP()
	case "all":
		results := make(chan error, 2)
		go func() { results <- d.startTCP() }()
		go func() { results <- d.startUDP() }()
		first := <-results
		d.cancel()
		return errors.Join(first, <-results)
	default:
		return fmt.Errorf("unsupported protocol: %s", d.proxy.Protocol)
	}
}

func (d *DirectClient) Stop() {
	d.cancel()
}

func (d *DirectClient) startTCP() error {
	l, err := net.Listen("tcp", d.proxy.Listen)
	if err != nil {
		return fmt.Errorf("failed to listen TCP on %s: %w", d.proxy.Listen, err)
	}
	defer l.Close()
	defer context.AfterFunc(d.ctx, func() { l.Close() })()

	logger.Info("[\"", d.proxy.Name, "\"] TCP listener on ", d.proxy.Listen)

	for {
		select {
		case <-d.ctx.Done():
			return nil
		default:
		}

		conn, err := l.Accept()
		if err != nil {
			select {
			case <-d.ctx.Done():
				return nil
			default:
				logger.Error("[\"", d.proxy.Name, "\"] TCP accept error: ", err)
				continue
			}
		}

		d.wg.Add(1)
		go d.handleTCPConn(conn)
	}
}

func (d *DirectClient) handleTCPConn(localConn net.Conn) {
	defer d.wg.Done()
	defer localConn.Close()

	dialer := net.Dialer{Timeout: 10 * time.Second}
	remoteConn, err := dialer.DialContext(d.ctx, "tcp", d.proxy.Target)
	if err != nil {
		logger.Error("[\"", d.proxy.Name, "\"] Failed to connect to target ", d.proxy.Target, ": ", err)
		return
	}
	defer remoteConn.Close()

	closeBoth := func() {
		localConn.Close()
		remoteConn.Close()
	}
	defer context.AfterFunc(d.ctx, closeBoth)()

	// A peer may wait for EOF before sending its response.
	copyStream := func(dst, src net.Conn) {
		_, err := io.Copy(dst, src)
		if err == nil {
			if tcp, ok := dst.(*net.TCPConn); ok && tcp.CloseWrite() == nil {
				return
			}
		}
		closeBoth()
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		copyStream(remoteConn, localConn)
	}()
	copyStream(localConn, remoteConn)
	<-done
}

func (d *DirectClient) startUDP() error {
	addr, err := net.ResolveUDPAddr("udp", d.proxy.Listen)
	if err != nil {
		return fmt.Errorf("failed to resolve UDP address %s: %w", d.proxy.Listen, err)
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen UDP on %s: %w", d.proxy.Listen, err)
	}
	defer conn.Close()
	defer context.AfterFunc(d.ctx, func() { conn.Close() })()

	logger.Info("[\"", d.proxy.Name, "\"] UDP listener on ", d.proxy.Listen)

	raddr, err := net.ResolveUDPAddr("udp", d.proxy.Target)
	if err != nil {
		return fmt.Errorf("failed to resolve target UDP address %s: %w", d.proxy.Target, err)
	}

	// Map local client address -> remote connection
	clients := make(map[netip.AddrPort]*net.UDPConn)
	var mu sync.Mutex

	buf := make([]byte, 65535)
	for {
		select {
		case <-d.ctx.Done():
			return nil
		default:
		}

		n, clientAddr, err := conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			select {
			case <-d.ctx.Done():
				return nil
			default:
				logger.Error("[\"", d.proxy.Name, "\"] UDP read error: ", err)
				continue
			}
		}

		mu.Lock()
		remote := clients[clientAddr]
		if remote == nil {
			remote, err = net.DialUDP("udp", nil, raddr)
			if err != nil {
				mu.Unlock()
				logger.Error("[", d.proxy.Name, "] Failed to dial target UDP: ", err)
				continue
			}
			clients[clientAddr] = remote
			d.wg.Add(1)
			go d.handleUDPResponses(conn, remote, clientAddr, &mu, clients)
		}
		mu.Unlock()

		if _, err := remote.Write(buf[:n]); err != nil {
			logger.Debug("UDP write to target failed: ", err)
		}
	}
}

func (d *DirectClient) handleUDPResponses(localConn, remoteConn *net.UDPConn, clientAddr netip.AddrPort, mu *sync.Mutex, clients map[netip.AddrPort]*net.UDPConn) {
	defer d.wg.Done()
	defer remoteConn.Close()
	defer context.AfterFunc(d.ctx, func() { remoteConn.Close() })()
	defer func() {
		mu.Lock()
		delete(clients, clientAddr)
		mu.Unlock()
	}()

	buf := make([]byte, 65535)
	for {
		remoteConn.SetReadDeadline(time.Now().Add(60 * time.Second))
		n, err := remoteConn.Read(buf)
		if err != nil {
			return
		}
		if _, err := localConn.WriteToUDPAddrPort(buf[:n], clientAddr); err != nil {
			return
		}
	}
}
