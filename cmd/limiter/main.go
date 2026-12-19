package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/umeshinduranga/slidra/internal/algo"
	"github.com/umeshinduranga/slidra/internal/api"
	"github.com/umeshinduranga/slidra/internal/store"
)

func main() {
	redisAddr := envOrDefault("REDIS_ADDR", "localhost:6379")
	listenAddr := envOrDefault("LISTEN_ADDR", ":8080")

	rdb := redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})
	redisStore := store.NewRedisStore(rdb)
	defer redisStore.Close()

	pingCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := redisStore.Ping(pingCtx); err != nil {
		slog.Error("failed to connect to Redis", "addr", redisAddr, "error", err)
		os.Exit(1)
	}

	fixedLimiter := algo.NewFixedWindow(redisStore)
	server := api.NewServer(fixedLimiter)

	httpServer := &http.Server{
		Addr:              listenAddr,
		Handler:           server.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	slog.Info("slidra started", "listen", listenAddr, "redis", redisAddr)
	if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("http server stopped", "error", err)
		os.Exit(1)
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}