// 本文件实现客户端独立的 HTTP(S) 反向代理规则：在 listen 地址接收请求并转发到 target，可选使用自定义 PEM 证书终止入口 TLS，以及使用自定义 CA 校验 HTTPS 源站
// This file implements the standalone client HTTP(S) reverse proxy rule: requests received on listen are forwarded to target, with optional inbound TLS terminated by a custom PEM certificate and optional upstream HTTPS verification against a custom CA

package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	logger "github.com/donnie4w/go-logger/logger"

	"github.com/MarchSnow-1/PortRelay/config"
)

const (
	httpReadHeaderTimeout = 10 * time.Second
	httpIdleTimeout       = 120 * time.Second
	httpShutdownTimeout   = 5 * time.Second
)

type HTTPClient struct {
	proxy  *config.Proxy
	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	server    *http.Server
	listener  net.Listener
	transport *http.Transport
}

func NewHTTPClient(proxy *config.Proxy) *HTTPClient {
	ctx, cancel := context.WithCancel(context.Background())
	return &HTTPClient{
		proxy:  proxy,
		ctx:    ctx,
		cancel: cancel,
	}
}

func (h *HTTPClient) Start() error {
	target, err := url.Parse(h.proxy.Target)
	if err != nil {
		return fmt.Errorf("invalid target URL: %w", err)
	}

	transport, err := newUpstreamTransport(h.proxy.CAFile)
	if err != nil {
		return err
	}

	server := &http.Server{
		Handler:           h.newReverseProxy(target, transport),
		ReadHeaderTimeout: httpReadHeaderTimeout,
		IdleTimeout:       httpIdleTimeout,
		ErrorLog:          log.New(&ruleLogWriter{name: h.proxy.Name}, "", 0),
	}

	if h.proxy.CertFile != "" {
		cert, err := tls.LoadX509KeyPair(h.proxy.CertFile, h.proxy.KeyFile)
		if err != nil {
			transport.CloseIdleConnections()
			return fmt.Errorf("failed to load certificate pair (%s, %s): %w", h.proxy.CertFile, h.proxy.KeyFile, err)
		}
		server.TLSConfig = &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{cert},
		}
	}

	h.mu.Lock()
	if h.ctx.Err() != nil {
		h.mu.Unlock()
		transport.CloseIdleConnections()
		return nil
	}
	h.server = server
	h.transport = transport
	h.mu.Unlock()

	listener, err := net.Listen("tcp", h.proxy.Listen)
	if err != nil {
		transport.CloseIdleConnections()
		return fmt.Errorf("failed to listen on %s: %w", h.proxy.Listen, err)
	}

	h.mu.Lock()
	if h.ctx.Err() != nil {
		h.mu.Unlock()
		_ = listener.Close()
		transport.CloseIdleConnections()
		return nil
	}
	h.listener = listener
	h.mu.Unlock()

	scheme := "http"
	if server.TLSConfig != nil {
		scheme = "https"
	}
	logger.Info("[\"", h.proxy.Name, "\"] ", strings.ToUpper(scheme), " reverse proxy listening on ",
		listener.Addr().String(), " -> ", target.Redacted())

	var serveErr error
	if server.TLSConfig != nil {
		serveErr = server.ServeTLS(listener, "", "")
	} else {
		serveErr = server.Serve(listener)
	}

	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) && h.ctx.Err() == nil {
		return fmt.Errorf("%s reverse proxy stopped: %w", strings.ToUpper(scheme), serveErr)
	}
	return nil
}

func (h *HTTPClient) Stop() {
	h.cancel()

	h.mu.Lock()
	listener := h.listener
	server := h.server
	transport := h.transport
	h.listener = nil
	h.mu.Unlock()

	if listener != nil {
		_ = listener.Close()
	}
	if server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), httpShutdownTimeout)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			_ = server.Close()
		}
	}
	if transport != nil {
		transport.CloseIdleConnections()
	}
}

func (h *HTTPClient) newReverseProxy(target *url.URL, transport http.RoundTripper) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(req *httputil.ProxyRequest) {
			req.SetURL(target)
			if h.proxy.Host != "" {
				req.Out.Host = h.proxy.Host
			} else {
				req.Out.Host = req.In.Host
			}
			req.SetXForwarded()
		},
		Transport:     transport,
		FlushInterval: -1,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			logger.Error("[\"", h.proxy.Name, "\"] Upstream request failed: ", err)
			http.Error(w, http.StatusText(http.StatusBadGateway), http.StatusBadGateway)
		},
		ErrorLog: log.New(&ruleLogWriter{name: h.proxy.Name}, "", 0),
	}
}

func newUpstreamTransport(caFile string) (*http.Transport, error) {
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		roots, err := x509.SystemCertPool()
		if err != nil || roots == nil {
			roots = x509.NewCertPool()
		}
		pemData, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read ca_file %s: %w", caFile, err)
		}
		if !roots.AppendCertsFromPEM(pemData) {
			return nil, fmt.Errorf("ca_file %s contains no valid PEM certificates", caFile)
		}
		tlsConfig.RootCAs = roots
	}

	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	return &http.Transport{
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		TLSClientConfig:       tlsConfig,
	}, nil
}

type ruleLogWriter struct {
	name string
}

func (w *ruleLogWriter) Write(p []byte) (int, error) {
	message := strings.TrimSpace(string(p))
	if message != "" {
		logger.Error("[\"", w.name, "\"] ", message)
	}
	return len(p), nil
}
