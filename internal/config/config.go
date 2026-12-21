package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

const (
	AlgoFixed          = "fixed"
	AlgoSlidingLog     = "sliding_log"
	AlgoSlidingCounter = "sliding_counter"
	AlgoTokenBucket    = "token_bucket"

	FailOpen   = "open"
	FailClosed = "closed"

	DefaultAlgorithm    = AlgoSlidingCounter
	DefaultFailMode     = FailOpen
	DefaultRedisTimeout = 20 * time.Millisecond
	MaxWindow           = 365 * 24 * time.Hour
)

// ErrUnknownRule is returned when a request asks for a rule name not in the config.
var ErrUnknownRule = errors.New("unknown rule")

// Rule defines the policy for a named rule or per-key override.
type Rule struct {
	Name      string
	Limit     int64
	Window    time.Duration
	Algorithm string
	FailMode  string
}

// Config holds the parsed YAML rate-limiting configuration.
type Config struct {
	DefaultRule  string
	RedisTimeout time.Duration
	Rules        map[string]Rule
	Overrides    map[string]Rule
}

type rawConfig struct {
	DefaultRule  string             `yaml:"default_rule"`
	RedisTimeout string             `yaml:"redis_timeout"`
	Rules        map[string]rawRule `yaml:"rules"`
	Overrides    map[string]rawRule `yaml:"overrides"`
}

type rawRule struct {
	Limit     int64  `yaml:"limit"`
	Window    string `yaml:"window"`
	Algorithm string `yaml:"algorithm"`
	FailMode  string `yaml:"fail_mode"`
}

// Load reads and validates a YAML rules file from disk.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}
	return Parse(data)
}

// Parse decodes and validates YAML rules bytes. Unknown YAML keys fail loudly.
func Parse(data []byte) (*Config, error) {
	var raw rawConfig
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&raw); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("config must not be empty")
		}
		return nil, fmt.Errorf("parse yaml config: %w", err)
	}

	cfg := &Config{
		DefaultRule:  strings.TrimSpace(raw.DefaultRule),
		RedisTimeout: DefaultRedisTimeout,
		Rules:        make(map[string]Rule, len(raw.Rules)),
		Overrides:    make(map[string]Rule, len(raw.Overrides)),
	}

	if rawTimeout := strings.TrimSpace(raw.RedisTimeout); rawTimeout != "" {
		d, err := time.ParseDuration(rawTimeout)
		if err != nil {
			return nil, fmt.Errorf("invalid redis_timeout %q: %w", raw.RedisTimeout, err)
		}
		if d <= 0 {
			return nil, fmt.Errorf("redis_timeout must be positive, got %s", d)
		}
		cfg.RedisTimeout = d
	}

	if len(raw.Rules) == 0 {
		return nil, fmt.Errorf("config must define at least one rule")
	}

	for name, rr := range raw.Rules {
		trimmed := strings.TrimSpace(name)
		if trimmed == "" {
			return nil, fmt.Errorf("rule name must not be empty")
		}
		if _, exists := cfg.Rules[trimmed]; exists {
			return nil, fmt.Errorf("duplicate rule name %q", trimmed)
		}
		rule, err := parseRule(trimmed, rr)
		if err != nil {
			return nil, fmt.Errorf("rule %q: %w", trimmed, err)
		}
		cfg.Rules[trimmed] = rule
	}

	if cfg.DefaultRule == "" {
		return nil, fmt.Errorf("default_rule is required")
	}
	if _, ok := cfg.Rules[cfg.DefaultRule]; !ok {
		return nil, fmt.Errorf("default_rule %q does not exist in rules", cfg.DefaultRule)
	}

	for key, rr := range raw.Overrides {
		trimmed := strings.TrimSpace(key)
		if trimmed == "" {
			return nil, fmt.Errorf("override key must not be empty")
		}
		if _, exists := cfg.Overrides[trimmed]; exists {
			return nil, fmt.Errorf("duplicate override key %q", trimmed)
		}
		rule, err := parseRule("override:"+trimmed, rr)
		if err != nil {
			return nil, fmt.Errorf("override %q: %w", trimmed, err)
		}
		cfg.Overrides[trimmed] = rule
	}

	return cfg, nil
}

func parseRule(name string, rr rawRule) (Rule, error) {
	if rr.Limit <= 0 {
		return Rule{}, fmt.Errorf("limit must be positive, got %d", rr.Limit)
	}

	rawWindow := strings.TrimSpace(rr.Window)
	if rawWindow == "" {
		return Rule{}, fmt.Errorf("window is required")
	}
	window, err := time.ParseDuration(rawWindow)
	if err != nil {
		return Rule{}, fmt.Errorf("invalid window %q: %w", rr.Window, err)
	}
	if window.Milliseconds() <= 0 {
		return Rule{}, fmt.Errorf("window must be at least 1ms, got %s", window)
	}
	if window > MaxWindow {
		return Rule{}, fmt.Errorf("window must not exceed %s, got %s", MaxWindow, window)
	}

	algo := strings.TrimSpace(rr.Algorithm)
	if algo == "" {
		algo = DefaultAlgorithm
	}
	switch algo {
	case AlgoFixed, AlgoSlidingLog, AlgoSlidingCounter, AlgoTokenBucket:
	default:
		return Rule{}, fmt.Errorf("unsupported algorithm %q (expected fixed, sliding_log, sliding_counter, or token_bucket)", algo)
	}

	failMode := strings.TrimSpace(rr.FailMode)
	if failMode == "" {
		failMode = DefaultFailMode
	}
	switch failMode {
	case FailOpen, FailClosed:
	default:
		return Rule{}, fmt.Errorf("unsupported fail_mode %q (expected open or closed)", failMode)
	}

	return Rule{
		Name:      name,
		Limit:     rr.Limit,
		Window:    window,
		Algorithm: algo,
		FailMode:  failMode,
	}, nil
}

// Resolve selects the rule for a check request.
// When ruleName is empty or matches DefaultRule, an exact per-key override takes precedence.
// Explicit non-default rules (such as auth-login) are never bypassed by general overrides.
func (c *Config) Resolve(key, ruleName string) (Rule, error) {
	name := strings.TrimSpace(ruleName)
	trimmedKey := strings.TrimSpace(key)
	if name == "" || name == c.DefaultRule {
		if override, ok := c.Overrides[trimmedKey]; ok {
			return override, nil
		}
		if name == "" {
			name = c.DefaultRule
		}
	}

	rule, ok := c.Rules[name]
	if !ok {
		return Rule{}, fmt.Errorf("%w: %q", ErrUnknownRule, name)
	}
	return rule, nil
}