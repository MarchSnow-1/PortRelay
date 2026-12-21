// 本文件覆盖 HTTP 反向代理规则的配置校验
// This file covers configuration validation for the HTTP reverse proxy rule

package config

import (
	"strings"
	"testing"
	"time"
)

func TestValidateHTTPProxy(t *testing.T) {
	validHTTPSProxy := func() Proxy {
		return Proxy{
			Name:     "example-site",
			Type:     "http",
			Listen:   ":443",
			Target:   "https://origin.example.com:8443",
			CertFile: "certs/example.com.crt",
			KeyFile:  "certs/example.com.key",
			CAFile:   "certs/origin-ca.crt",
			Host:     "origin.example.com",
		}
	}

	tests := []struct {
		name    string
		mode    string
		proxy   Proxy
		wantErr string
	}{
		{
			name:  "valid plain HTTP proxy",
			mode:  "client",
			proxy: Proxy{Name: "example-site", Type: "http", Listen: ":80", Target: "http://origin.example.com"},
		},
		{
			name:  "valid HTTPS proxy with custom certificate and CA",
			mode:  "client",
			proxy: validHTTPSProxy(),
		},
		{
			name: "valid custom certificate reload interval",
			mode: "client",
			proxy: func() Proxy {
				p := validHTTPSProxy()
				p.CertReloadInterval = "30m"
				return p
			}(),
		},
		{
			name: "valid HTTPS proxy without custom certificate",
			mode: "client",
			proxy: Proxy{
				Name:   "example-site",
				Type:   "http",
				Listen: ":8080",
				Target: "https://origin.example.com",
			},
		},
		{
			name:    "http rule is rejected in server mode",
			mode:    "server",
			proxy:   validHTTPSProxy(),
			wantErr: "http proxy is only valid in client mode",
		},
		{
			name:    "missing name",
			mode:    "client",
			proxy:   Proxy{Type: "http", Listen: ":80", Target: "http://origin.example.com"},
			wantErr: "http proxy requires a name",
		},
		{
			name:    "missing listen",
			mode:    "client",
			proxy:   Proxy{Name: "example-site", Type: "http", Target: "http://origin.example.com"},
			wantErr: "http proxy requires listen address",
		},
		{
			name:    "missing target",
			mode:    "client",
			proxy:   Proxy{Name: "example-site", Type: "http", Listen: ":80"},
			wantErr: "http proxy requires target URL",
		},
		{
			name: "certificate without private key",
			mode: "client",
			proxy: Proxy{
				Name:     "example-site",
				Type:     "http",
				Listen:   ":443",
				Target:   "https://origin.example.com",
				CertFile: "certs/example.com.crt",
			},
			wantErr: "cert_file and key_file together",
		},
		{
			name: "private key without certificate",
			mode: "client",
			proxy: Proxy{
				Name:    "example-site",
				Type:    "http",
				Listen:  ":443",
				Target:  "https://origin.example.com",
				KeyFile: "certs/example.com.key",
			},
			wantErr: "cert_file and key_file together",
		},
		{
			name: "invalid certificate reload interval",
			mode: "client",
			proxy: func() Proxy {
				p := validHTTPSProxy()
				p.CertReloadInterval = "soon"
				return p
			}(),
			wantErr: "invalid cert_reload_interval",
		},
		{
			name: "certificate reload interval below minimum",
			mode: "client",
			proxy: func() Proxy {
				p := validHTTPSProxy()
				p.CertReloadInterval = "100ms"
				return p
			}(),
			wantErr: "at least 1s",
		},
		{
			name: "certificate reload interval without certificate",
			mode: "client",
			proxy: Proxy{
				Name:               "example-site",
				Type:               "http",
				Listen:             ":80",
				Target:             "http://origin.example.com",
				CertReloadInterval: "1h",
			},
			wantErr: "requires cert_file and key_file",
		},
		{
			name:    "relative target URL",
			mode:    "client",
			proxy:   Proxy{Name: "example-site", Type: "http", Listen: ":80", Target: "/relative"},
			wantErr: "target must be an absolute http:// or https:// URL",
		},
		{
			name:    "unsupported target scheme",
			mode:    "client",
			proxy:   Proxy{Name: "example-site", Type: "http", Listen: ":80", Target: "ftp://origin.example.com"},
			wantErr: "target must be an absolute http:// or https:// URL",
		},
		{
			name: "custom CA with http target",
			mode: "client",
			proxy: Proxy{
				Name:   "example-site",
				Type:   "http",
				Listen: ":80",
				Target: "http://origin.example.com",
				CAFile: "certs/origin-ca.crt",
			},
			wantErr: "ca_file requires an https target",
		},
		{
			name:    "unknown proxy type",
			mode:    "client",
			proxy:   Proxy{Name: "example-site", Type: "https", Listen: ":443", Target: "https://origin.example.com"},
			wantErr: "proxy type must be 'tunnel', 'direct', or 'http'",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &Config{
				Name:           "test",
				Mode:           tt.mode,
				ListenPort:     "9000",
				ListenProtocol: "tcp",
				Proxies:        []Proxy{tt.proxy},
			}
			err := cfg.Validate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("Validate() returned an unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Validate() returned nil, want an error containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("Validate() error = %q, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

func TestParseCertReloadInterval(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    time.Duration
		wantErr string
	}{
		{
			name:  "empty value uses the default",
			value: "",
			want:  time.Hour,
		},
		{
			name:  "custom duration",
			value: "30m",
			want:  30 * time.Minute,
		},
		{
			name:  "minimum duration",
			value: "1s",
			want:  time.Second,
		},
		{
			name:    "invalid duration",
			value:   "soon",
			wantErr: "invalid cert_reload_interval",
		},
		{
			name:    "below minimum",
			value:   "100ms",
			wantErr: "at least 1s",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseCertReloadInterval(tt.value)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("ParseCertReloadInterval() returned an unexpected error: %v", err)
				}
				if got != tt.want {
					t.Fatalf("ParseCertReloadInterval() = %s, want %s", got, tt.want)
				}
				return
			}
			if err == nil {
				t.Fatalf("ParseCertReloadInterval() returned nil, want an error containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("ParseCertReloadInterval() error = %q, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}
