package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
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
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: parseLogLevel(envOrDefault("LOG_LEVEL", "info")),
	}))
	slog.SetDefault(logger)

	redisAddr := envOrDefault("REDIS_ADDR", "localhost:6379")
	listenAddr := envOrDefault("LISTEN_ADDR", ":8080")
	rulesPath := envOrDefault("RULES_PATH", "rules.example.yaml")

	cfg, err := config.Load(rulesPath)
	if err != nil {
		logger.Error("failed to load rules config", "path", rulesPath, "error", err)
		os.Exit(1)
	}

	rdb := redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})
	redisStore := store.NewRedisStore(rdb)
	defer redisStore.Close()

	pingCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := redisStore.Ping(pingCtx); err != nil {
		logger.Error("failed to connect to Redis", "addr", redisAddr, "error", err)
		os.Exit(1)
	}

	eng, err := engine.NewWithStore(cfg, redisStore)
	if err != nil {
		logger.Error("failed to initialize limiter engine", "error", err)
		os.Exit(1)
	}

	reg := metrics.New()
	server := api.NewServer(eng, redisStore, reg, logger)

	httpServer := &http.Server{
		Addr:              listenAddr,
		Handler:           server.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("slidra started",
			"listen", listenAddr,
			"redis", redisAddr,
			"rules", rulesPath,
			"default_rule", cfg.DefaultRule,
			"redis_timeout", cfg.RedisTimeout.String(),
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("http server stopped unexpectedly", "error", err)
			os.Exit(1)
		}
	case <-ctx.Done():
		stop()
		logger.Info("shutdown signal received, draining requests")
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer shutdownCancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			logger.Error("graceful shutdown failed", "error", err)
			_ = redisStore.Close()
			os.Exit(1)
		}
		logger.Info("slidra stopped cleanly")
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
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