# Slidra

A distributed sliding-window rate limiter built in Go and Redis to prevent boundary bursts and cross-server race conditions using atomic Lua scripts.

## The Problem: Boundary Bursts

A fixed-window counter resets on fixed calendar intervals (such as every minute). With a limit of 100 requests per minute, a user can send 100 requests right before the minute ends and 100 more right after it resets-allowing **200 requests in 2 seconds**.

Slidra currently implements the fixed-window counter first to reproduce this bug against Redis 7 with an injected fake clock:

```text
go test -v ./internal/algo
=== RUN   TestFixedWindowBoundaryBurst
    fixed_test.go:70: limit=100/min | 10:00:59: 100 allowed | 10:01:01: 100 allowed | total=200 in 2s
--- PASS: TestFixedWindowBoundaryBurst (0.07s)
```

## Quick Start

Start Redis 7 and Slidra with Docker Compose:

```bash
docker compose -f deploy/docker-compose.yml up -d --build
```

Test the endpoint:

```bash
curl -i -X POST http://localhost:8080/check \
  -H "Content-Type: application/json" \
  -d '{"key":"user:42","rule":"api-default","limit":3,"window_ms":60000}'
```

On Windows Command Prompt (`cmd`):

```cmd
curl -i -X POST http://localhost:8080/check -H "Content-Type: application/json" -d "{\"key\":\"user:42\",\"rule\":\"api-default\",\"limit\":3,\"window_ms\":60000}"
```

Denied checks return HTTP `429 Too Many Requests` with a `Retry-After` header and `"allowed": false`.