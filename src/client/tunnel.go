package client

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	logger "github.com/donnie4w/go-logger/logger"

	"github.com/MarchSnow-1/PortRelay/config"
	"github.com/MarchSnow-1/PortRelay/protocol"
	"github.com/MarchSnow-1/PortRelay/transport"
)

type TunnelClient struct {
	proxy  *config.Proxy
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// Local UDP listener
	udpConn *net.UDPConn

	// Local TCP listener (for listen_protocol "all")
	tcpListener *net.TCPListener

	// Transport connection to server
	transportConn net.Conn
	transportType byte // actual transport being used

	// Session tracking: localAddr -> sessionID
	sessions     map[string]*localSession
	sessionsByID map[uint32]*localSession
	sessionsMu   sync.RWMutex

	// TCP session tracking: sessionID -> local TCP connection
	tcpConns map[uint32]net.Conn

	// Reconnect control
	reconnectInterval time.Duration
}

type localSession struct {
	sessionID  uint32
	remoteAddr net.Addr
	createdAt  time.Time
}

func NewTunnelClient(proxy *config.Proxy) *TunnelClient {
	ctx, cancel := context.WithCancel(context.Background())
	return &TunnelClient{
		proxy:             proxy,
		ctx:               ctx,
		cancel:            cancel,
		sessions:          make(map[string]*localSession),
		sessionsByID:      make(map[uint32]*localSession),
		tcpConns:          make(map[uint32]net.Conn),
		reconnectInterval: 3 * time.Second,
	}
}

func (c *TunnelClient) Start() error {
	needUDP := c.proxy.ListenProtocol == "udp" || c.proxy.ListenProtocol == "all"
	needTCP := c.proxy.ListenProtocol == "tcp" || c.proxy.ListenProtocol == "all"

	if needUDP {
		addr, err := net.ResolveUDPAddr("udp", c.proxy.ListenLocal)
		if err != nil {
			return fmt.Errorf("failed to resolve local UDP address %s: %w", c.proxy.ListenLocal, err)
		}
		conn, err := net.ListenUDP("udp", addr)
		if err != nil {
			return fmt.Errorf("failed to listen UDP on %s: %w", c.proxy.ListenLocal, err)
		}
		c.udpConn = conn
		defer conn.Close()
		logger.Info("[\"", c.proxy.Name, "\"] Local UDP listener on ", c.proxy.ListenLocal)
	}

	if needTCP {
		l, err := net.Listen("tcp", c.proxy.ListenLocal)
		if err != nil {
			return fmt.Errorf("failed to listen TCP on %s: %w", c.proxy.ListenLocal, err)
		}
		c.tcpListener = l.(*net.TCPListener)
		defer l.Close()
		logger.Info("[\"", c.proxy.Name, "\"] Local TCP listener on ", c.proxy.ListenLocal)
	}

	logger.Info("[\"", c.proxy.Name, "\"] Listen protocol: ", c.proxy.ListenProtocol,
		" | Transport: ", c.proxy.Transport, " | Server: ", c.proxy.ServerIP)

	return c.connectAndRelay()
}

func (c *TunnelClient) Stop() {
	c.cancel()
}

func (c *TunnelClient) connectAndRelay() error {
	for {
		select {
		case <-c.ctx.Done():
			return nil
		default:
		}

		if err := c.connect(); err != nil {
			logger.Error("[\"", c.proxy.Name, "\"] Connection failed: ", err, ", retrying in ", c.reconnectInterval, "...")
			select {
			case <-c.ctx.Done():
				return nil
			case <-time.After(c.reconnectInterval):
			}
			continue
		}

		// Each transport owns its workers until they have all exited.
		ctx, cancel := context.WithCancel(c.ctx)
		conn := c.transportConn
		stop := context.AfterFunc(ctx, func() { conn.Close() })
		transportName := "TCP"
		if c.transportType == protocol.TransportUDP {
			transportName = "UDP"
		}
		logger.Info("[\"", c.proxy.Name, "\"] Connected | server=", c.proxy.ServerIP,
			" | transport=", transportName, " | listen=", c.proxy.ListenProtocol)

		// Start local listeners
		if c.udpConn != nil {
			c.wg.Add(1)
			c.udpConn.SetReadDeadline(time.Time{})
			go c.handleLocalUDP(ctx)
		}
		if c.tcpListener != nil {
			c.wg.Add(1)
			c.tcpListener.SetDeadline(time.Time{})
			go c.handleLocalTCP(ctx)
		}

		// Read from transport and forward to local
		c.readFromTransport()

		cancel()
		stop()
		conn.Close()
		// Interrupt blocked reads without releasing the local port.
		if c.udpConn != nil {
			c.udpConn.SetReadDeadline(time.Now())
		}
		if c.tcpListener != nil {
			c.tcpListener.SetDeadline(time.Now())
		}
		c.wg.Wait()
		clear(c.sessions)
		clear(c.sessionsByID)
		if c.ctx.Err() != nil {
			return nil
		}
		logger.Warn("Transport connection lost for ", c.proxy.Name, ", reconnecting...")
		select {
		case <-c.ctx.Done():
			return nil
		case <-time.After(c.reconnectInterval):
		}
	}
}

func (c *TunnelClient) connect() error {
	transportProto := c.proxy.Transport
	preferTCP := transportProto == "tcp"
	preferUDP := transportProto == "udp"

	// Try TCP first if preferred or auto
	if preferTCP || transportProto == "auto" {
		conn, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(c.ctx, "tcp", c.proxy.ServerIP)
		if err == nil {
			stop := context.AfterFunc(c.ctx, func() { conn.Close() })
			defer stop()
			conn.SetDeadline(time.Now().Add(10 * time.Second))
			h := &protocol.Handshake{
				TunnelName:     c.proxy.Name,
				Passwd:         c.proxy.ServerPasswd,
				TransportProto: protocol.TransportTCP,
			}
			f := &protocol.Frame{Type: protocol.FrameHandshake, Payload: protocol.EncodeHandshake(h)}
			if err := protocol.WriteFrame(conn, f); err != nil {
				conn.Close()
				goto tryUDP
			}

			ackFrame, err := protocol.ReadFrame(conn)
			if err != nil {
				conn.Close()
				goto tryUDP
			}
			if ackFrame.Type != protocol.FrameHandshakeAck {
				conn.Close()
				goto tryUDP
			}
			ack, err := protocol.DecodeHandshakeAck(ackFrame.Payload)
			if err != nil {
				conn.Close()
				goto tryUDP
			}

			if ack.StatusCode == protocol.StatusOK {
				conn.SetDeadline(time.Time{})
				c.transportConn = conn
				c.transportType = protocol.TransportTCP
				return nil
			}

			conn.Close()
			if ack.StatusCode != protocol.StatusProtocolMismatch && ack.StatusCode != protocol.StatusOK {
				return fmt.Errorf("handshake rejected: status=%d", ack.StatusCode)
			}
		}
	}

tryUDP:
	if preferUDP || transportProto == "auto" || preferTCP {
		if preferTCP {
			logger.Warn("[\"", c.proxy.Name, "\"] TCP transport failed, falling back to UDP")
		}

		// Try UDP transport
		udp, err := (&net.Dialer{Timeout: 10 * time.Second}).DialContext(c.ctx, "udp", c.proxy.ServerIP)
		if err != nil {
			return fmt.Errorf("failed to dial UDP: %w", err)
		}
		conn := udp.(*net.UDPConn)
		stop := context.AfterFunc(c.ctx, func() { conn.Close() })
		defer stop()
		requested := protocol.TransportUDP
		if !preferUDP {
			requested = protocol.TransportTCP
		}

		h := &protocol.Handshake{
			TunnelName:     c.proxy.Name,
			Passwd:         c.proxy.ServerPasswd,
			TransportProto: requested,
		}
		f := &protocol.Frame{Type: protocol.FrameHandshake, Payload: protocol.EncodeHandshake(h)}
		if _, err := conn.Write(protocol.EncodeFrame(f)); err != nil {
			conn.Close()
			return fmt.Errorf("failed to send UDP handshake: %w", err)
		}

		conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		buf := make([]byte, 65535)
		n, err := conn.Read(buf)
		if err != nil {
			conn.Close()
			return fmt.Errorf("failed to read UDP handshake ack: %w", err)
		}
		conn.SetReadDeadline(time.Time{})

		ackFrame, err := protocol.ParseFrameFromDatagram(buf[:n])
		if err != nil {
			conn.Close()
			return fmt.Errorf("failed to parse UDP handshake ack: %w", err)
		}
		if ackFrame.Type != protocol.FrameHandshakeAck {
			conn.Close()
			return fmt.Errorf("unexpected UDP handshake frame type %d", ackFrame.Type)
		}
		ack, err := protocol.DecodeHandshakeAck(ackFrame.Payload)
		if err != nil {
			conn.Close()
			return fmt.Errorf("failed to decode UDP handshake ack: %w", err)
		}

		if ack.StatusCode == protocol.StatusOK {
			if ack.AcceptedProto == protocol.TransportTCP {
				// Server wants KCP (TCP-in-UDP)
				c.transportConn = transport.FromUDP(conn)
				c.transportType = protocol.TransportTCP
				return nil
			}

			c.transportConn = conn
			c.transportType = protocol.TransportUDP
			return nil
		}

		conn.Close()
		return fmt.Errorf("handshake rejected: status=%d", ack.StatusCode)
	}

	return fmt.Errorf("no transport available")
}

func (c *TunnelClient) handleLocalUDP(ctx context.Context) {
	defer c.wg.Done()

	buf := make([]byte, 65535)
	for {
		n, remoteAddr, err := c.udpConn.ReadFrom(buf)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			logger.Error("Local UDP read error: ", err)
			continue
		}

		data := buf[:n]

		// UDP datagrams are atomic and cannot be split; drop oversized ones
		// locally rather than sending a frame the server will reject (which
		// would kill the whole TCP transport).
		maxChunk := protocol.MaxFramePayloadSize - 5 // subtract Data header
		if len(data) > maxChunk {
			logger.Warn("[\"", c.proxy.Name, "\"] Dropping oversized UDP datagram (", len(data), " bytes, limit ", maxChunk, ") from ", remoteAddr)
			continue
		}

		sessionID := c.getOrCreateSession(remoteAddr)

		d := &protocol.Data{
			SessionID:    sessionID,
			InnerProto:   protocol.InnerProtoUDP,
			InnerPayload: data,
		}
		f := &protocol.Frame{Type: protocol.FrameData, Payload: protocol.EncodeData(d)}

		c.sendToTransport(f)
	}
}

func (c *TunnelClient) handleLocalTCP(ctx context.Context) {
	defer c.wg.Done()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		conn, err := c.tcpListener.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return
			default:
				logger.Error("[\"", c.proxy.Name, "\"] Local TCP accept error: ", err)
				continue
			}
		}

		c.sessionsMu.Lock()
		sessionID := c.uniqueSessionIDInLock()
		c.tcpConns[sessionID] = conn
		c.sessionsMu.Unlock()

		c.wg.Add(1)
		go c.handleLocalTCPConn(ctx, conn, sessionID)
	}
}

// Caller must hold sessionsMu until the new session is registered.
func (c *TunnelClient) uniqueSessionIDInLock() uint32 {
	for {
		id := protocol.SecureSessionID()
		if id != 0 && c.tcpConns[id] == nil && c.sessionsByID[id] == nil {
			return id
		}
	}
}

func (c *TunnelClient) handleLocalTCPConn(ctx context.Context, conn net.Conn, sessionID uint32) {
	defer c.wg.Done()
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	defer func() {
		c.sessionsMu.Lock()
		if c.tcpConns[sessionID] != conn {
			c.sessionsMu.Unlock()
			return // Already closed by the peer.
		}
		delete(c.tcpConns, sessionID)
		c.sessionsMu.Unlock()

		cf := &protocol.CloseFrame{SessionID: sessionID, Reason: protocol.CloseNormal}
		f := &protocol.Frame{Type: protocol.FrameClose, Payload: protocol.EncodeClose(cf)}
		c.sendToTransport(f)
	}()

	transportName := "TCP"
	if c.transportType == protocol.TransportUDP {
		transportName = "UDP"
	}
	logger.Info("[\"", c.proxy.Name, "\"] New session | id=0x", fmt.Sprintf("%08X", sessionID),
		" | mode=TCP-in-", transportName, " | from=", conn.RemoteAddr().String())

	buf := make([]byte, 65535)
	maxChunk := protocol.MaxFramePayloadSize - 5 // subtract Data header

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		n, err := conn.Read(buf)
		if err != nil {
			return
		}

		// Chunk large data into multiple frames
		payload := buf[:n]
		for len(payload) > 0 {
			chunkSize := len(payload)
			if chunkSize > maxChunk {
				chunkSize = maxChunk
			}

			d := &protocol.Data{
				SessionID:    sessionID,
				InnerProto:   protocol.InnerProtoTCP,
				InnerPayload: payload[:chunkSize],
			}
			f := &protocol.Frame{Type: protocol.FrameData, Payload: protocol.EncodeData(d)}
			c.sendToTransport(f)

			payload = payload[chunkSize:]
		}
	}
}

func (c *TunnelClient) readFromTransport() {
	// TCP/KCP stream: read frames
	if c.transportType == protocol.TransportTCP {
		for {
			frame, err := protocol.ReadFrame(c.transportConn)
			if err != nil {
				return
			}
			c.processIncomingFrame(frame)
		}
	} else {
		// UDP transport: read datagrams
		conn := c.transportConn.(*net.UDPConn)
		buf := make([]byte, 65535)
		for {
			n, err := conn.Read(buf)
			if err != nil {
				return
			}
			frame, err := protocol.ParseFrameFromDatagram(buf[:n])
			if err != nil {
				logger.Error("[\"", c.proxy.Name, "\"] Failed to parse UDP frame: ", err)
				continue
			}
			c.processIncomingFrame(frame)
		}
	}
}

func (c *TunnelClient) processIncomingFrame(frame *protocol.Frame) {
	switch frame.Type {
	case protocol.FrameData:
		d, err := protocol.DecodeData(frame.Payload)
		if err != nil {
			logger.Error("[\"", c.proxy.Name, "\"] Failed to decode data: ", err)
			return
		}
		c.deliverToLocal(d)

	case protocol.FrameClose:
		cf, err := protocol.DecodeClose(frame.Payload)
		if err != nil {
			return
		}
		logger.Info("[\"", c.proxy.Name, "\"] Close frame: session=", cf.SessionID, " reason=", cf.Reason)
		c.removeSession(cf.SessionID)
	}
}

func (c *TunnelClient) deliverToLocal(d *protocol.Data) {
	c.sessionsMu.RLock()
	conn := c.tcpConns[d.SessionID]
	sess := c.sessionsByID[d.SessionID]
	c.sessionsMu.RUnlock()
	if conn != nil {
		conn.Write(d.InnerPayload)
		return
	}
	if sess != nil && c.udpConn != nil {
		c.udpConn.WriteTo(d.InnerPayload, sess.remoteAddr)
	}
}

func (c *TunnelClient) sendToTransport(f *protocol.Frame) {
	if c.transportType == protocol.TransportTCP {
		if err := protocol.WriteFrame(c.transportConn, f); err != nil {
			c.transportConn.Close()
		}
	} else {
		c.transportConn.Write(protocol.EncodeFrame(f))
	}
}

func (c *TunnelClient) getOrCreateSession(addr net.Addr) uint32 {
	key := addr.String()

	c.sessionsMu.RLock()
	sess, ok := c.sessions[key]
	c.sessionsMu.RUnlock()
	if ok {
		return sess.sessionID
	}

	c.sessionsMu.Lock()
	defer c.sessionsMu.Unlock()

	if sess, ok := c.sessions[key]; ok {
		return sess.sessionID
	}

	// Caller already holds sessionsMu (write lock); use the locked variant
	sessionID := c.uniqueSessionIDInLock()

	c.sessions[key] = &localSession{
		sessionID:  sessionID,
		remoteAddr: addr,
		createdAt:  time.Now(),
	}
	c.sessionsByID[sessionID] = c.sessions[key]

	transportName := "TCP"
	if c.transportType == protocol.TransportUDP {
		transportName = "UDP"
	}
	logger.Info("[\"", c.proxy.Name, "\"] New session | id=0x", fmt.Sprintf("%08X", sessionID),
		" | mode=UDP-in-", transportName, " | from=", addr.String())

	return sessionID
}

func (c *TunnelClient) removeSession(sessionID uint32) {
	// A close frame may target either a UDP session or a local TCP stream.
	// Closing the TCP connection unblocks its reader and prevents leaked goroutines.
	c.sessionsMu.Lock()
	conn := c.tcpConns[sessionID]
	delete(c.tcpConns, sessionID)
	if sess := c.sessionsByID[sessionID]; sess != nil {
		delete(c.sessions, sess.remoteAddr.String())
		delete(c.sessionsByID, sessionID)
	}
	c.sessionsMu.Unlock()
	if conn != nil {
		conn.Close()
	}
}
