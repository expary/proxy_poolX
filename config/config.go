package config

import (
	"errors"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Database DatabaseConfig `yaml:"database" json:"database"`
	Log      LogConfig      `yaml:"log" json:"log"`
	Auth     AuthConfig     `yaml:"auth" json:"auth"`
	Proxy    ProxyConfig    `yaml:"proxy" json:"proxy"`
	Fetcher  FetcherConfig  `yaml:"fetcher" json:"fetcher"`
	Health   HealthConfig   `yaml:"health" json:"health"`
	Rules    RulesConfig    `yaml:"rules" json:"rules"`
}

type DatabaseConfig struct {
	Path string `yaml:"path" json:"path"`
}

type LogConfig struct {
	Path string `yaml:"path" json:"path"`
}

type AuthConfig struct {
	Username string `yaml:"username" json:"username"`
	Password string `yaml:"password" json:"password"`
}

type ProxyConfig struct {
	Listen                   string `yaml:"listen" json:"listen"`
	MaxAttempts              int    `yaml:"max_attempts" json:"max_attempts"`
	RetryOnFailure           bool   `yaml:"retry_on_failure" json:"retry_on_failure"`
	MinReuseIntervalSeconds  int    `yaml:"min_reuse_interval_seconds" json:"min_reuse_interval_seconds"`
	MaxTunnelDurationSeconds int    `yaml:"max_tunnel_duration_seconds" json:"max_tunnel_duration_seconds"`
}

type FetcherConfig struct {
	URL             string   `yaml:"url" json:"url"`
	URLs            []string `yaml:"urls" json:"urls"`
	IntervalMinutes int      `yaml:"interval_minutes" json:"interval_minutes"`
	TimeoutSeconds  int      `yaml:"timeout_seconds" json:"timeout_seconds"`
	MaxRetries      int      `yaml:"max_retries" json:"max_retries"`
}

type HealthConfig struct {
	CheckURL        string `yaml:"check_url" json:"check_url"`
	CheckMode       string `yaml:"check_mode" json:"check_mode"`
	IntervalMinutes int    `yaml:"interval_minutes" json:"interval_minutes"`
	TimeoutSeconds  int    `yaml:"timeout_seconds" json:"timeout_seconds"`
	Concurrency     int    `yaml:"concurrency" json:"concurrency"`

	// MaxAllowedLatencySeconds controls latency-based deletion (> threshold).
	// Set to 0 to disable latency-based deletion. If omitted, defaults to 6.
	MaxAllowedLatencySeconds *int `yaml:"max_allowed_latency_seconds" json:"max_allowed_latency_seconds"`

	// InsecureSkipVerify disables TLS certificate verification for health checks.
	// Only affects the internal checker; it does NOT change client-side TLS when
	// you use the local proxy.
	InsecureSkipVerify bool `yaml:"insecure_skip_verify" json:"insecure_skip_verify"`
}

type RulesConfig struct {
	Path string `yaml:"path" json:"path"`
}

func Load(path string) (Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	if err := yaml.Unmarshal(b, &cfg); err != nil {
		return Config{}, err
	}
	if cfg.Database.Path == "" {
		return Config{}, errors.New("database.path is required")
	}
	if cfg.Log.Path == "" {
		cfg.Log.Path = "logs/proxy_pool.log"
	}
	if cfg.Proxy.Listen == "" {
		cfg.Proxy.Listen = "127.0.0.1:7890"
	}
	if cfg.Proxy.MaxAttempts <= 0 {
		cfg.Proxy.MaxAttempts = 3
	}
	if cfg.Proxy.MinReuseIntervalSeconds < 0 {
		cfg.Proxy.MinReuseIntervalSeconds = 0
	}
	if cfg.Proxy.MaxTunnelDurationSeconds < 0 {
		cfg.Proxy.MaxTunnelDurationSeconds = 0
	}
	if cfg.Fetcher.IntervalMinutes <= 0 {
		cfg.Fetcher.IntervalMinutes = 60
	}
	if cfg.Fetcher.TimeoutSeconds <= 0 {
		cfg.Fetcher.TimeoutSeconds = 20
	}
	if cfg.Fetcher.MaxRetries < 0 {
		cfg.Fetcher.MaxRetries = 0
	}
	for i := range cfg.Fetcher.URLs {
		cfg.Fetcher.URLs[i] = strings.TrimSpace(cfg.Fetcher.URLs[i])
	}
	if cfg.Health.IntervalMinutes <= 0 {
		cfg.Health.IntervalMinutes = 10
	}
	cfg.Health.CheckMode = strings.ToLower(strings.TrimSpace(cfg.Health.CheckMode))
	if cfg.Health.CheckMode == "" {
		cfg.Health.CheckMode = "http"
	}
	switch cfg.Health.CheckMode {
	case "http", "tcp":
	default:
		cfg.Health.CheckMode = "http"
	}
	if cfg.Health.TimeoutSeconds <= 0 {
		cfg.Health.TimeoutSeconds = 10
	}
	if cfg.Health.Concurrency <= 0 {
		cfg.Health.Concurrency = 100
	}
	if cfg.Health.CheckURL == "" {
		cfg.Health.CheckURL = "https://www.google.com/generate_204"
	}
	if cfg.Rules.Path == "" {
		cfg.Rules.Path = "rules/rules.yaml"
	}
	return cfg, nil
}

func (c FetcherConfig) Sources() []string {
	var sources []string
	sources = append(sources, c.URLs...)
	sources = append(sources, splitSources(c.URL)...)

	out := make([]string, 0, len(sources))
	seen := make(map[string]struct{}, len(sources))
	for _, src := range sources {
		src = strings.TrimSpace(src)
		if src == "" {
			continue
		}
		if _, ok := seen[src]; ok {
			continue
		}
		seen[src] = struct{}{}
		out = append(out, src)
	}
	return out
}

func splitSources(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool {
		switch r {
		case ',', ' ', '\t', '\n', '\r':
			return true
		default:
			return false
		}
	})
}
