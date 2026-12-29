package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/umeshinduranga/slidra/internal/api"
	"github.com/umeshinduranga/slidra/internal/config"
	"github.com/umeshinduranga/slidra/internal/engine"
	"github.com/umeshinduranga/slidra/internal/metrics"
	"github.com/umeshinduranga/slidra/internal/store"
)

const shutdownTimeout = 10 * time.Second

func main() {
	instanceID := strings.TrimSpace(os.Getenv("INSTANCE_ID"))
	if instanceID == "" {
		if host, err := os.Hostname(); err == nil {
			instanceID = host
		} else {
			instanceID = "unknown"
		}
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: parseLogLevel(envOrDefault("LOG_LEVEL", "info")),
	})).With("instance", instanceID)
	slog.SetDefault(logger)

	if err := run(logger); err != nil {
		logger.Error("slidra exited with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	listenAddr := envOrDefault("LISTEN_ADDR", ":8080")
	rulesPath := envOrDefault("RULES_PATH", "rules.example.yaml")

	cfg, err := config.Load(rulesPath)
	if err != nil {
		return fmt.Errorf("load rules config %s: %w", rulesPath, err)
	}

	addrs, err := parseRedisAddrs(os.Getenv("REDIS_ADDRS"), os.Getenv("REDIS_ADDR"))
	if err != nil {
		return err
	}

	replicas, err := envPositiveInt("REDIS_HASH_REPLICAS", store.DefaultReplicas)
	if err != nil {
		return err
	}
	poolSize, err := envNonNegativeInt("REDIS_POOL_SIZE", 0)
	if err != nil {
		return err
	}
	minIdle, err := envNonNegativeInt("REDIS_MIN_IDLE_CONNS", 0)
	if err != nil {
		return err
	}
	dialTimeout, err := envPositiveDuration("REDIS_DIAL_TIMEOUT", 2*time.Second)
	if err != nil {
		return err
	}
	readTimeout, err := envPositiveDuration("REDIS_READ_TIMEOUT", 1*time.Second)
	if err != nil {
		return err
	}
	writeTimeout, err := envPositiveDuration("REDIS_WRITE_TIMEOUT", 1*time.Second)
	if err != nil {
		return err
	}

	poolCfg := store.RedisPoolConfig{
		PoolSize:     poolSize,
		MinIdleConns: minIdle,
		DialTimeout:  dialTimeout,
		ReadTimeout:  readTimeout,
		WriteTimeout: writeTimeout,
	}

	backingStore, err := openStore(addrs, replicas, poolCfg)
	if err != nil {
		return fmt.Errorf("initialize redis store: %w", err)
	}
	defer func() {
		_ = backingStore.Close()
	}()

	pingCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := backingStore.Ping(pingCtx); err != nil {
		return fmt.Errorf("connect to redis %v: %w", addrs, err)
	}

	eng, err := engine.NewWithStore(cfg, backingStore)
	if err != nil {
		return fmt.Errorf("initialize limiter engine: %w", err)
	}

	reg := metrics.New()
	server := api.NewServer(eng, backingStore, reg, logger)

	httpServer := &http.Server{
		Addr:              listenAddr,
		Handler:           server.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", listenAddr, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("slidra started",
			"listen", ln.Addr().String(),
			"redis_shards", addrs,
			"shard_count", len(addrs),
			"hash_replicas", replicas,
			"pool_size", poolSize,
			"rules", rulesPath,
			"default_rule", cfg.DefaultRule,
			"redis_timeout", cfg.RedisTimeout.String(),
		)
		if err := httpServer.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("http server stopped unexpectedly: %w", err)
		}
		return nil
	case <-ctx.Done():
		stop()
		logger.Info("shutdown signal received, draining requests")
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer shutdownCancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("graceful shutdown failed: %w", err)
		}
		logger.Info("slidra stopped cleanly")
		return nil
	}
}

func openStore(addrs []string, replicas int, poolCfg store.RedisPoolConfig) (store.Store, error) {
	if len(addrs) == 1 {
		opts := &redis.Options{Addr: addrs[0]}
		if poolCfg.PoolSize > 0 {
			opts.PoolSize = poolCfg.PoolSize
		}
		if poolCfg.MinIdleConns > 0 {
			opts.MinIdleConns = poolCfg.MinIdleConns
		}
		if poolCfg.DialTimeout > 0 {
			opts.DialTimeout = poolCfg.DialTimeout
		}
		if poolCfg.ReadTimeout > 0 {
			opts.ReadTimeout = poolCfg.ReadTimeout
		}
		if poolCfg.WriteTimeout > 0 {
			opts.WriteTimeout = poolCfg.WriteTimeout
		}
		return store.NewRedisStore(redis.NewClient(opts)), nil
	}

	return store.NewShardedRedisStore(addrs, replicas, poolCfg)
}

func parseRedisAddrs(multiRaw, singleRaw string) ([]string, error) {
	if strings.TrimSpace(multiRaw) != "" {
		seen := make(map[string]struct{})
		addrs := make([]string, 0)
		for _, part := range strings.Split(multiRaw, ",") {
			addr := strings.TrimSpace(part)
			if addr == "" {
				continue
			}
			if _, dup := seen[addr]; dup {
				continue
			}
			seen[addr] = struct{}{}
			addrs = append(addrs, addr)
		}
		if len(addrs) == 0 {
			return nil, fmt.Errorf("REDIS_ADDRS is set but contains no valid addresses")
		}
		return addrs, nil
	}

	if single := strings.TrimSpace(singleRaw); single != "" {
		return []string{single}, nil
	}
	return []string{"localhost:6379"}, nil
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envPositiveInt(key string, fallback int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer, got %q", key, raw)
	}
	return v, nil
}

func envNonNegativeInt(key string, fallback int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer, got %q", key, raw)
	}
	return v, nil
}

func envPositiveDuration(key string, fallback time.Duration) (time.Duration, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration, got %q", key, raw)
	}
	return d, nil
}

func parseLogLevel(raw string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}