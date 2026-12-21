// 本文件覆盖 HTTP 反向代理的请求转发、流式响应与双向自定义证书校验
// This file covers request forwarding, streaming responses and custom certificates on both sides for the HTTP reverse proxy

package client

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MarchSnow-1/PortRelay/config"
)

func TestHTTPClientForwarding(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("X-Upstream", "example")
		fmt.Fprintf(w, "%s %s %s host=%s body=%s xff=%s xfp=%s",
			r.Method, r.URL.EscapedPath(), r.URL.RawQuery, r.Host, body,
			r.Header.Get("X-Forwarded-For"), r.Header.Get("X-Forwarded-Proto"))
	}))
	defer upstream.Close()

	tests := []struct {
		name     string
		host     string
		wantHost string
	}{
		{
			name:     "preserves the original Host header",
			wantHost: "www.example.com",
		},
		{
			name:     "overrides the Host header",
			host:     "origin.example.com",
			wantHost: "origin.example.com",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			proxy := &config.Proxy{
				Name:   "example-site",
				Type:   "http",
				Target: upstream.URL + "/base",
				Host:   tt.host,
			}
			_, addr := startTestHTTPClient(t, proxy)

			req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/hello?x=1", strings.NewReader("payload"))
			if err != nil {
				t.Fatalf("NewRequest() failed: %v", err)
			}
			req.Host = "www.example.com"
			req.Header.Set("X-Forwarded-For", "203.0.113.10")

			client := &http.Client{Timeout: 3 * time.Second}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("request through proxy failed: %v", err)
			}
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil {
				t.Fatalf("reading response failed: %v", err)
			}

			if resp.StatusCode != http.StatusOK {
				t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
			}
			if got := resp.Header.Get("X-Upstream"); got != "example" {
				t.Fatalf("X-Upstream = %q, want %q", got, "example")
			}
			want := fmt.Sprintf("POST /base/hello x=1 host=%s body=payload xff=127.0.0.1 xfp=http", tt.wantHost)
			if string(body) != want {
				t.Fatalf("response body = %q, want %q", body, want)
			}
		})
	}
}

func TestHTTPClientStreamsResponse(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "first\n")
		w.(http.Flusher).Flush()
		<-release
		_, _ = io.WriteString(w, "second\n")
		w.(http.Flusher).Flush()
	}))
	defer upstream.Close()

	proxy := &config.Proxy{Name: "stream-site", Type: "http", Target: upstream.URL}
	_, addr := startTestHTTPClient(t, proxy)

	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + addr + "/events")
	if err != nil {
		t.Fatalf("streaming request failed before the first flush: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("reading the first streamed line failed: %v", err)
	}
	if line != "first\n" {
		t.Fatalf("first streamed line = %q, want %q", line, "first\n")
	}

	unblock()
	line, err = reader.ReadString('\n')
	if err != nil {
		t.Fatalf("reading the second streamed line failed: %v", err)
	}
	if line != "second\n" {
		t.Fatalf("second streamed line = %q, want %q", line, "second\n")
	}
}

func TestHTTPClientTLSAndCustomCA(t *testing.T) {
	dir := t.TempDir()

	inboundCA := newTestCA(t)
	_, inboundCertPEM, inboundKeyPEM := inboundCA.issueServerCert(t, []string{"example.com"}, []net.IP{net.ParseIP("127.0.0.1")})
	certFile := writeTestFile(t, dir, "inbound.crt", inboundCertPEM)
	keyFile := writeTestFile(t, dir, "inbound.key", inboundKeyPEM)

	upstreamCA := newTestCA(t)
	upstreamCert, _, _ := upstreamCA.issueServerCert(t, []string{"origin.example.com"}, []net.IP{net.ParseIP("127.0.0.1")})
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok from upstream")
	}))
	upstream.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{upstreamCert},
	}
	upstream.StartTLS()
	defer upstream.Close()

	caFile := writeTestFile(t, dir, "upstream-ca.crt", upstreamCA.pem())

	proxy := &config.Proxy{
		Name:     "tls-site",
		Type:     "http",
		Target:   upstream.URL,
		CertFile: certFile,
		KeyFile:  keyFile,
		CAFile:   caFile,
	}
	httpProxy, addr := startTestHTTPClient(t, proxy)
	httpProxy.mu.Lock()
	tlsConfig := httpProxy.server.TLSConfig
	httpProxy.mu.Unlock()
	if tlsConfig == nil || tlsConfig.GetCertificate == nil {
		t.Fatal("HTTPS listener does not use the certificate reloader")
	}

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(inboundCA.pem()) {
		t.Fatal("failed to build the trusted pool for the inbound certificate")
	}
	client := &http.Client{
		Timeout: 3 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
				RootCAs:    roots,
			},
		},
	}
	resp, err := client.Get("https://" + addr + "/")
	if err != nil {
		t.Fatalf("HTTPS request through proxy failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("reading response failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	if string(body) != "ok from upstream" {
		t.Fatalf("response body = %q, want %q", body, "ok from upstream")
	}
}

func TestCertificateReloaderReloadsAndKeepsCachedCertificate(t *testing.T) {
	ca := newTestCA(t)
	dir := t.TempDir()
	_, certPEM, keyPEM := ca.issueServerCert(t, []string{"example.com"}, []net.IP{net.ParseIP("127.0.0.1")})
	certFile := writeTestFile(t, dir, "example.com.crt", certPEM)
	keyFile := writeTestFile(t, dir, "example.com.key", keyPEM)

	reloader, err := newCertificateReloader("example-site", certFile, keyFile, time.Hour)
	if err != nil {
		t.Fatalf("newCertificateReloader() failed: %v", err)
	}
	initial, err := reloader.GetCertificate(nil)
	if err != nil {
		t.Fatalf("GetCertificate() failed: %v", err)
	}
	initialSerial := certificateSerial(t, initial)

	_, nextCertPEM, nextKeyPEM := ca.issueServerCert(t, []string{"example.com"}, []net.IP{net.ParseIP("127.0.0.1")})
	writeTestFile(t, dir, "example.com.crt", nextCertPEM)
	writeTestFile(t, dir, "example.com.key", nextKeyPEM)
	if err := reloader.reload(); err != nil {
		t.Fatalf("reload() failed for a new valid certificate: %v", err)
	}
	reloaded, err := reloader.GetCertificate(nil)
	if err != nil {
		t.Fatalf("GetCertificate() after reload failed: %v", err)
	}
	reloadedSerial := certificateSerial(t, reloaded)
	if reloadedSerial.Cmp(initialSerial) == 0 {
		t.Fatal("reload() did not replace the cached certificate")
	}

	writeTestFile(t, dir, "example.com.crt", []byte("not a certificate"))
	if err := reloader.reload(); err == nil {
		t.Fatal("reload() returned nil for an invalid certificate")
	}
	cached, err := reloader.GetCertificate(nil)
	if err != nil {
		t.Fatalf("GetCertificate() after a failed reload failed: %v", err)
	}
	if certificateSerial(t, cached).Cmp(reloadedSerial) != 0 {
		t.Fatal("a failed reload did not keep the cached certificate")
	}

	_, finalCertPEM, finalKeyPEM := ca.issueServerCert(t, []string{"example.com"}, []net.IP{net.ParseIP("127.0.0.1")})
	writeTestFile(t, dir, "example.com.crt", finalCertPEM)
	writeTestFile(t, dir, "example.com.key", finalKeyPEM)
	if err := reloader.reload(); err != nil {
		t.Fatalf("reload() after recovery failed: %v", err)
	}
	recovered, err := reloader.GetCertificate(nil)
	if err != nil {
		t.Fatalf("GetCertificate() after recovery failed: %v", err)
	}
	if certificateSerial(t, recovered).Cmp(reloadedSerial) == 0 {
		t.Fatal("reload() did not replace the certificate after recovery")
	}
}

func TestCertificateReloaderRun(t *testing.T) {
	ca := newTestCA(t)
	dir := t.TempDir()
	_, certPEM, keyPEM := ca.issueServerCert(t, []string{"example.com"}, []net.IP{net.ParseIP("127.0.0.1")})
	certFile := writeTestFile(t, dir, "example.com.crt", certPEM)
	keyFile := writeTestFile(t, dir, "example.com.key", keyPEM)

	reloader, err := newCertificateReloader("example-site", certFile, keyFile, 10*time.Millisecond)
	if err != nil {
		t.Fatalf("newCertificateReloader() failed: %v", err)
	}
	initial, err := reloader.GetCertificate(nil)
	if err != nil {
		t.Fatalf("GetCertificate() failed: %v", err)
	}
	initialSerial := certificateSerial(t, initial)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		reloader.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	_, nextCertPEM, nextKeyPEM := ca.issueServerCert(t, []string{"example.com"}, []net.IP{net.ParseIP("127.0.0.1")})
	writeTestFile(t, dir, "example.com.crt", nextCertPEM)
	writeTestFile(t, dir, "example.com.key", nextKeyPEM)

	deadline := time.Now().Add(2 * time.Second)
	for {
		current, err := reloader.GetCertificate(nil)
		if err != nil {
			t.Fatalf("GetCertificate() failed: %v", err)
		}
		if certificateSerial(t, current).Cmp(initialSerial) != 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("periodic certificate reload did not happen in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func startTestHTTPClient(t *testing.T, proxy *config.Proxy) (*HTTPClient, string) {
	t.Helper()
	proxy.Listen = "127.0.0.1:0"

	client := NewHTTPClient(proxy)
	errCh := make(chan error, 1)
	go func() {
		errCh <- client.Start()
	}()
	t.Cleanup(func() {
		client.Stop()
		select {
		case err := <-errCh:
			if err != nil {
				t.Errorf("HTTPClient.Start() returned an unexpected error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Errorf("HTTPClient did not stop")
		}
	})

	deadline := time.Now().Add(2 * time.Second)
	for {
		client.mu.Lock()
		listener := client.listener
		client.mu.Unlock()
		if listener != nil {
			return client, listener.Addr().String()
		}
		select {
		case err := <-errCh:
			t.Fatalf("HTTPClient.Start() failed: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for the HTTP listener")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating CA key failed: %v", err)
	}
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		t.Fatalf("generating CA serial failed: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "Example Test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("creating CA certificate failed: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing CA certificate failed: %v", err)
	}
	return &testCA{cert: cert, key: key}
}

func (ca *testCA) pem() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw})
}

func (ca *testCA) issueServerCert(t *testing.T, dnsNames []string, ips []net.IP) (tls.Certificate, []byte, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating server key failed: %v", err)
	}
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	if err != nil {
		t.Fatalf("generating server serial failed: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "example.com"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              dnsNames,
		IPAddresses:           ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("issuing server certificate failed: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("encoding server key failed: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("loading issued key pair failed: %v", err)
	}
	return tlsCert, certPEM, keyPEM
}

func certificateSerial(t *testing.T, cert *tls.Certificate) *big.Int {
	t.Helper()
	if cert == nil || len(cert.Certificate) == 0 {
		t.Fatal("certificate has no DER data")
	}
	parsed, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatalf("parsing certificate failed: %v", err)
	}
	return parsed.SerialNumber
}

func writeTestFile(t *testing.T, dir, name string, data []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("writing %s failed: %v", path, err)
	}
	return path
}
