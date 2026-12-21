package config

import (
	"errors"
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Server      ServerConfig      `yaml:"server"`
	Routing     RoutingConfig     `yaml:"routing"`
	Pool        PoolConfig        `yaml:"pool"`
	HealthCheck HealthCheckConfig `yaml:"health_check"`
	Shards      []ShardConfig     `yaml:"shards"`
}

type ServerConfig struct {
	ListenAddr string `yaml:"listen_addr"`
	AdminAddr  string `yaml:"admin_addr"`
	LogLevel   string `yaml:"log_level"`
}

type RoutingConfig struct {
	ShardKeyColumn string        `yaml:"shard_key_column"`
	VirtualNodes   int           `yaml:"virtual_nodes"`
	RYOWWindow     time.Duration `yaml:"ryow_window"`
	SessionParam   string        `yaml:"session_param"`
}

type PoolConfig struct {
	MaxOpenConns   int           `yaml:"max_open_conns"`
	MaxIdleConns   int           `yaml:"max_idle_conns"`
	AcquireTimeout time.Duration `yaml:"acquire_timeout"`
	IdleTimeout    time.Duration `yaml:"idle_timeout"`
	ConnectTimeout time.Duration `yaml:"connect_timeout"`
}

type HealthCheckConfig struct {
	Interval         time.Duration `yaml:"interval"`
	Timeout          time.Duration `yaml:"timeout"`
	FailureThreshold int           `yaml:"failure_threshold"`
}

type ShardConfig struct {
	ID       string       `yaml:"id"`
	Primary  NodeConfig   `yaml:"primary"`
	Replicas []NodeConfig `yaml:"replicas"`
}

type NodeConfig struct {
	ID       string `yaml:"id"`
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
	Database string `yaml:"database"`
}

func (n NodeConfig) Addr() string {
	return fmt.Sprintf("%s:%d", n.Host, n.Port)
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	return Parse(data)
}

func Parse(data []byte) (*Config, error) {
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config yaml: %w", err)
	}
	cfg.applyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyDefaults() {
	if c.Server.ListenAddr == "" {
		c.Server.ListenAddr = ":6432"
	}
	if c.Server.AdminAddr == "" {
		c.Server.AdminAddr = ":8080"
	}
	if c.Server.LogLevel == "" {
		c.Server.LogLevel = "info"
	}

	if c.Routing.ShardKeyColumn == "" {
		c.Routing.ShardKeyColumn = "tenant_id"
	}
	if c.Routing.VirtualNodes <= 0 {
		c.Routing.VirtualNodes = 128
	}
	if c.Routing.RYOWWindow == 0 {
		c.Routing.RYOWWindow = 2 * time.Second
	}
	if c.Routing.SessionParam == "" {
		c.Routing.SessionParam = "app.tenant_id"
	}

	if c.Pool.MaxOpenConns <= 0 {
		c.Pool.MaxOpenConns = 16
	}
	if c.Pool.MaxIdleConns <= 0 {
		c.Pool.MaxIdleConns = 4
	}
	if c.Pool.MaxIdleConns > c.Pool.MaxOpenConns {
		c.Pool.MaxIdleConns = c.Pool.MaxOpenConns
	}
	if c.Pool.AcquireTimeout <= 0 {
		c.Pool.AcquireTimeout = 5 * time.Second
	}
	if c.Pool.IdleTimeout <= 0 {
		c.Pool.IdleTimeout = 5 * time.Minute
	}
	if c.Pool.ConnectTimeout <= 0 {
		c.Pool.ConnectTimeout = 3 * time.Second
	}

	if c.HealthCheck.Interval <= 0 {
		c.HealthCheck.Interval = 3 * time.Second
	}
	if c.HealthCheck.Timeout <= 0 {
		c.HealthCheck.Timeout = 1 * time.Second
	}
	if c.HealthCheck.FailureThreshold <= 0 {
		c.HealthCheck.FailureThreshold = 2
	}

	for i := range c.Shards {
		if c.Shards[i].Primary.ID == "" {
			c.Shards[i].Primary.ID = c.Shards[i].ID + "-primary"
		}
		if c.Shards[i].Primary.Port == 0 {
			c.Shards[i].Primary.Port = 5432
		}
		for j := range c.Shards[i].Replicas {
			if c.Shards[i].Replicas[j].ID == "" {
				c.Shards[i].Replicas[j].ID = fmt.Sprintf("%s-replica-%d", c.Shards[i].ID, j)
			}
			if c.Shards[i].Replicas[j].Port == 0 {
				c.Shards[i].Replicas[j].Port = 5432
			}
		}
	}
}

func (c *Config) Validate() error {
	if len(c.Shards) == 0 {
		return errors.New("config: at least one shard must be configured")
	}

	seenShards := make(map[string]struct{}, len(c.Shards))
	seenNodes := make(map[string]struct{})

	for _, s := range c.Shards {
		if s.ID == "" {
			return errors.New("config: shard id is required")
		}
		if _, dup := seenShards[s.ID]; dup {
			return fmt.Errorf("config: duplicate shard id %q", s.ID)
		}
		seenShards[s.ID] = struct{}{}

		if err := validateNode(s.Primary, seenNodes); err != nil {
			return fmt.Errorf("shard %q primary: %w", s.ID, err)
		}
		for _, r := range s.Replicas {
			if err := validateNode(r, seenNodes); err != nil {
				return fmt.Errorf("shard %q replica: %w", s.ID, err)
			}
		}
	}
	return nil
}

func validateNode(n NodeConfig, seen map[string]struct{}) error {
	if n.Host == "" {
		return errors.New("host is required")
	}
	if n.Port <= 0 || n.Port > 65535 {
		return fmt.Errorf("invalid port %d", n.Port)
	}
	if n.User == "" {
		return errors.New("user is required")
	}
	if n.Database == "" {
		return errors.New("database is required")
	}
	if _, dup := seen[n.ID]; dup {
		return fmt.Errorf("duplicate node id %q", n.ID)
	}
	seen[n.ID] = struct{}{}
	return nil
}
