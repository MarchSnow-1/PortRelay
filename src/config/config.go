package config

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type Config struct {
	Name           string  `json:"name"`
	Mode           string  `json:"mode"`
	Proxies        []Proxy `json:"proxies"`
	AdminPasswd    string  `json:"admin_passwd,omitempty"`
	ListenPort     string  `json:"listen_port,omitempty"`
	ListenProtocol string  `json:"listen_protocol,omitempty"`
	CheckUpdate    bool    `json:"check_update,omitempty"`
	LogLevel       string  `json:"log_level,omitempty"`       // "debug", "info", "warn", "error", "fatal"
	MaxFrameSize   int     `json:"max_frame_size,omitempty"`  // default 32768 (32KB)
	MaxConnections int     `json:"max_connections,omitempty"` // server-only, default 1000
}

const (
	DefaultMaxFrameSize       = 32768
	MinMaxFrameSize           = 1024
	MaxMaxFrameSize           = 65535
	DefaultMaxConnections     = 1000
	MinMaxConnections         = 1
	MaxMaxConnections         = 100000
	DefaultCertReloadInterval = time.Hour
	MinCertReloadInterval     = time.Second
)

type Proxy struct {
	Name string `json:"name"`
	Type string `json:"type"`
	// Server tunnel fields
	ServiceTarget string `json:"service_target,omitempty"`
	AllowProtocol string `json:"allow_protocol,omitempty"`
	Passwd        string `json:"passwd,omitempty"`
	// Client tunnel fields
	ListenProtocol string `json:"listen_protocol,omitempty"`
	ListenLocal    string `json:"listen_local,omitempty"`
	ServerIP       string `json:"server_ip,omitempty"`
	ServerPasswd   string `json:"server_passwd,omitempty"`
	Transport      string `json:"transport,omitempty"`
	// Client direct fields
	Protocol string `json:"protocol,omitempty"`
	Listen   string `json:"listen,omitempty"`
	Target   string `json:"target,omitempty"`
	// 客户端 HTTP 反向代理字段
	// Client HTTP reverse proxy fields
	CertFile           string `json:"cert_file,omitempty"`
	KeyFile            string `json:"key_file,omitempty"`
	CertReloadInterval string `json:"cert_reload_interval,omitempty"`
	CAFile             string `json:"ca_file,omitempty"`
	Host               string `json:"host,omitempty"`
}

type LoadMode int

const (
	LoadDefault LoadMode = iota
	LoadPath
	LoadBase64
)

var (
	ErrInvalidMode        = errors.New("mode must be 'client' or 'server'")
	ErrEmptyProxies       = errors.New("proxies must not be empty")
	ErrInvalidProxyType   = errors.New("proxy type must be 'tunnel', 'direct', or 'http'")
	ErrMissingListenPort  = errors.New("server mode requires listen_port")
	ErrInvalidListenProto = errors.New("listen_protocol must be 'tcp', 'udp', or 'all'")
	ErrMissingTunnelName  = errors.New("tunnel proxy requires a name")
	ErrEmptyTunnelPasswd  = errors.New("tunnel proxy passwd must not be empty")
	ErrEmptyServerPasswd  = errors.New("client tunnel proxy server_passwd must not be empty")
)

// ParseCertReloadInterval 解析入口证书刷新间隔：空值使用默认值，非空值按 Go duration 解析且不得小于最小值
// ParseCertReloadInterval parses the inbound certificate reload interval: an empty value uses the default, while a non-empty value is parsed as a Go duration and must not be smaller than the minimum
func ParseCertReloadInterval(value string) (time.Duration, error) {
	if value == "" {
		return DefaultCertReloadInterval, nil
	}
	interval, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("invalid cert_reload_interval %q: %w", value, err)
	}
	if interval < MinCertReloadInterval {
		return 0, fmt.Errorf("cert_reload_interval must be at least %s", MinCertReloadInterval)
	}
	return interval, nil
}

func LoadConfig(loadMode LoadMode, value string) (*Config, error) {
	var data []byte
	var err error

	switch loadMode {
	case LoadDefault:
		execPath, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("failed to get executable path: %w", err)
		}
		configPath := filepath.Join(filepath.Dir(execPath), "config.json")
		data, err = os.ReadFile(configPath)
		if err != nil {
			return nil, fmt.Errorf("failed to read default config %s: %w", configPath, err)
		}
	case LoadPath:
		data, err = os.ReadFile(value)
		if err != nil {
			return nil, fmt.Errorf("failed to read config file %s: %w", value, err)
		}
	case LoadBase64:
		data, err = base64.StdEncoding.DecodeString(value)
		if err != nil {
			return nil, fmt.Errorf("failed to decode base64 config: %w", err)
		}
	default:
		return nil, fmt.Errorf("unknown config load mode: %d", loadMode)
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &cfg, nil
}

func (c *Config) Validate() error {
	if c.Mode != "client" && c.Mode != "server" {
		return ErrInvalidMode
	}
	if len(c.Proxies) == 0 {
		return ErrEmptyProxies
	}

	if c.MaxFrameSize != 0 && (c.MaxFrameSize < MinMaxFrameSize || c.MaxFrameSize > MaxMaxFrameSize) {
		return fmt.Errorf("max_frame_size must be between %d and %d", MinMaxFrameSize, MaxMaxFrameSize)
	}
	if c.Mode == "server" && c.MaxConnections != 0 && (c.MaxConnections < MinMaxConnections || c.MaxConnections > MaxMaxConnections) {
		return fmt.Errorf("max_connections must be between %d and %d", MinMaxConnections, MaxMaxConnections)
	}

	for i := range c.Proxies {
		if err := c.Proxies[i].Validate(c.Mode); err != nil {
			return fmt.Errorf("proxy[%d] (%s): %w", i, c.Proxies[i].Name, err)
		}
	}

	if c.Mode == "server" {
		if c.ListenPort == "" {
			return ErrMissingListenPort
		}
		if c.ListenProtocol != "tcp" && c.ListenProtocol != "udp" && c.ListenProtocol != "all" {
			return ErrInvalidListenProto
		}
	}

	return nil
}

func (p *Proxy) Validate(mode string) error {
	if p.Type != "tunnel" && p.Type != "direct" && p.Type != "http" {
		return ErrInvalidProxyType
	}

	if p.Type == "tunnel" {
		if p.Name == "" {
			return ErrMissingTunnelName
		}
		if mode == "server" {
			if p.ServiceTarget == "" {
				return errors.New("server tunnel requires service_target")
			}
			if p.AllowProtocol != "tcp" && p.AllowProtocol != "udp" && p.AllowProtocol != "all" {
				return errors.New("server tunnel allow_protocol must be 'tcp', 'udp', or 'all'")
			}
			if p.Passwd == "" {
				return ErrEmptyTunnelPasswd
			}
		}
		if mode == "client" {
			if p.ListenProtocol != "tcp" && p.ListenProtocol != "udp" && p.ListenProtocol != "all" {
				return errors.New("client tunnel listen_protocol must be 'tcp', 'udp', or 'all'")
			}
			if p.ListenLocal == "" {
				return errors.New("client tunnel requires listen_local")
			}
			if p.ServerIP == "" {
				return errors.New("client tunnel requires server_ip")
			}
			if p.ServerPasswd == "" {
				return ErrEmptyServerPasswd
			}
			if p.Transport != "tcp" && p.Transport != "udp" && p.Transport != "auto" {
				return errors.New("client tunnel transport must be 'tcp', 'udp', or 'auto'")
			}
		}
	}

	if p.Type == "direct" {
		if mode == "server" {
			return errors.New("direct proxy is only valid in client mode")
		}
		if p.Name == "" {
			return errors.New("direct proxy requires a name")
		}
		if p.Protocol != "tcp" && p.Protocol != "udp" && p.Protocol != "all" {
			return errors.New("direct proxy protocol must be 'tcp', 'udp', or 'all'")
		}
		if p.Listen == "" {
			return errors.New("direct proxy requires listen address")
		}
		if p.Target == "" {
			return errors.New("direct proxy requires target address")
		}
	}

	if p.Type == "http" {
		if mode == "server" {
			return errors.New("http proxy is only valid in client mode")
		}
		if p.Name == "" {
			return errors.New("http proxy requires a name")
		}
		if p.Listen == "" {
			return errors.New("http proxy requires listen address")
		}
		if p.Target == "" {
			return errors.New("http proxy requires target URL")
		}
		if (p.CertFile == "") != (p.KeyFile == "") {
			return errors.New("http proxy requires cert_file and key_file together")
		}
		if p.CertReloadInterval != "" {
			if p.CertFile == "" {
				return errors.New("http proxy cert_reload_interval requires cert_file and key_file")
			}
			if _, err := ParseCertReloadInterval(p.CertReloadInterval); err != nil {
				return err
			}
		}
		target, err := url.Parse(p.Target)
		if err != nil || target.Host == "" {
			return errors.New("http proxy target must be an absolute http:// or https:// URL")
		}
		scheme := strings.ToLower(target.Scheme)
		if scheme != "http" && scheme != "https" {
			return errors.New("http proxy target must be an absolute http:// or https:// URL")
		}
		if p.CAFile != "" && scheme != "https" {
			return errors.New("http proxy ca_file requires an https target")
		}
	}

	return nil
}
