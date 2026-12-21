package config

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestParseValidConfigAndDefaults(t *testing.T) {
	yamlData := []byte(`
default_rule: api-default
rules:
  api-default:
    limit: 100
    window: 1m
  auth-login:
    limit: 5
    window: 15m
    algorithm: sliding_log
    fail_mode: closed
  ai-gateway:
    limit: 20
    window: 1m
    algorithm: token_bucket
    fail_mode: open
overrides:
  "user:vip-1":
    limit: 1000
    window: 1m
`)

	cfg, err := Parse(yamlData)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	if cfg.RedisTimeout != DefaultRedisTimeout {
		t.Fatalf("expected default redis_timeout=%s, got %s", DefaultRedisTimeout, cfg.RedisTimeout)
	}

	// Empty rule resolves to default_rule with default algorithm and fail_mode.
	def, err := cfg.Resolve("user:42", "")
	if err != nil {
		t.Fatalf("Resolve default failed: %v", err)
	}
	if def.Name != "api-default" || def.Limit != 100 || def.Window != time.Minute ||
		def.Algorithm != AlgoSlidingCounter || def.FailMode != FailOpen {
		t.Fatalf("unexpected default rule: %+v", def)
	}

	// Override applies when rule is omitted or matches default_rule.
	for _, ruleName := range []string{"", "api-default"} {
		ov, err := cfg.Resolve("user:vip-1", ruleName)
		if err != nil {
			t.Fatalf("Resolve override (%q) failed: %v", ruleName, err)
		}
		if ov.Limit != 1000 || ov.Algorithm != AlgoSlidingCounter || ov.FailMode != FailOpen {
			t.Fatalf("unexpected override rule for %q: %+v", ruleName, ov)
		}
	}

	// Explicit security rule is never bypassed by a general per-user override.
	login, err := cfg.Resolve("user:vip-1", "auth-login")
	if err != nil {
		t.Fatalf("Resolve auth-login failed: %v", err)
	}
	if login.Limit != 5 || login.Window != 15*time.Minute ||
		login.Algorithm != AlgoSlidingLog || login.FailMode != FailClosed {
		t.Fatalf("unexpected auth-login rule: %+v", login)
	}

	// Unknown rule returns ErrUnknownRule.
	if _, err := cfg.Resolve("user:42", "does-not-exist"); !errors.Is(err, ErrUnknownRule) {
		t.Fatalf("expected ErrUnknownRule, got %v", err)
	}
}

func TestParseErrors(t *testing.T) {
	cases := []struct {
		name string
		yaml string
	}{
		{name: "empty file", yaml: ""},
		{
			name: "unknown field typo",
			yaml: "default_rule: api\nrules:\n  api:\n    limit: 10\n    window: 1m\n    algorthm: fixed\n",
		},
		{
			name: "missing default_rule",
			yaml: "rules:\n  api:\n    limit: 10\n    window: 1m\n",
		},
		{
			name: "default_rule not in rules",
			yaml: "default_rule: missing\nrules:\n  api:\n    limit: 10\n    window: 1m\n",
		},
		{
			name: "negative limit",
			yaml: "default_rule: api\nrules:\n  api:\n    limit: -5\n    window: 1m\n",
		},
		{
			name: "sub-millisecond window",
			yaml: "default_rule: api\nrules:\n  api:\n    limit: 10\n    window: 500us\n",
		},
		{
			name: "huge window",
			yaml: "default_rule: api\nrules:\n  api:\n    limit: 10\n    window: 8761h\n",
		},
		{
			name: "invalid algorithm",
			yaml: "default_rule: api\nrules:\n  api:\n    limit: 10\n    window: 1m\n    algorithm: leaky\n",
		},
		{
			name: "invalid fail_mode",
			yaml: "default_rule: api\nrules:\n  api:\n    limit: 10\n    window: 1m\n    fail_mode: retry\n",
		},
		{
			name: "negative redis_timeout",
			yaml: "default_rule: api\nredis_timeout: -10ms\nrules:\n  api:\n    limit: 10\n    window: 1m\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse([]byte(tc.yaml)); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestLoadExampleRulesFile(t *testing.T) {
	path := filepath.Join("..", "..", "rules.example.yaml")
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load(%s) failed: %v", path, err)
	}
	if len(cfg.Rules) < 4 {
		t.Fatalf("expected at least 4 example rules, got %d", len(cfg.Rules))
	}
}