# Distributed Token-Bucket Rate Limiter

A **production-grade, highly concurrent, distributed rate limiter** built in Go from first principles. Enforces per-client quotas across multiple service replicas using atomic Redis Lua scripts, exposed as a gRPC middleware layer, with full Prometheus observability.

---

## Architecture Overview

```
                    ┌─────────────────────────────┐
  Client A ────────▶│                             │
  Client B ────────▶│   gRPC Server (:50051)      │
  Client C ────────▶│   + Rate Limit Interceptor  │
                    │                             │
                    └──────────┬──────────────────┘
                               │  rl.Allow(ctx, key)
                               ▼
                    ┌─────────────────────────────┐
                    │   RateLimiter Interface      │
                    │                             │
                    │  ┌─────────────────────┐   │
                    │  │  MemoryRateLimiter  │   │  ← Phase 1 (standalone)
                    │  └─────────────────────┘   │
                    │  ┌─────────────────────┐   │
                    │  │  RedisRateLimiter   │   │  ← Phase 2 (distributed)
                    │  └─────────┬───────────┘   │
                    └────────────┼────────────────┘
                                 │  Atomic Lua Script
                                 ▼
                    ┌─────────────────────────────┐
                    │         Redis               │
                    │   (Single Source of Truth)  │
                    └─────────────────────────────┘

                    ┌─────────────────────────────┐
  Prometheus ──────▶│   /metrics  (:2112)         │  ← Observability
                    └─────────────────────────────┘
```

---

## Tech Stack

| Component      | Technology                          |
|---------------|-------------------------------------|
| Language       | Go 1.21+                            |
| Distributed State | Redis + Lua Scripts              |
| API Layer      | gRPC (Protocol Buffers)             |
| Observability  | Prometheus (`client_golang`)        |
| Concurrency    | `sync.Mutex`, `sync.RWMutex`        |

---

## Project Layout

```
distributed-token-rate-limiter/
├── api/
│   └── ratelimiter/v1/
│       └── ratelimiter.proto     # gRPC service contract
├── cmd/
│   └── server/
│       └── main.go               # Application entrypoint
├── internal/
│   ├── limiter/
│   │   ├── limiter.go            # RateLimiter interface
│   │   ├── memory.go             # In-memory token bucket (Phase 1)
│   │   ├── memory_test.go        # Concurrency unit tests
│   │   ├── bench_test.go         # Throughput benchmarks
│   │   └── redis.go              # Distributed Redis backend (Phase 2)
│   └── middleware/
│       └── grpc.go               # gRPC Unary Server Interceptor (Phase 3)
├── go.mod
└── go.sum
```

---

## Key Design Decisions

### 1. Why Lua Scripts for Redis?

A naive distributed approach would be a 3-step process in Go:
1. Read token count from Redis
2. Calculate new tokens
3. Write updated count back to Redis

This creates a **distributed race condition**: two Go instances can both read the same count simultaneously before either writes back, causing us to grant more requests than the limit allows.

Redis Lua scripts solve this by executing the entire Read-Calculate-Write cycle **atomically**. Because Redis is single-threaded, no other command can interrupt our script once it starts.

```lua
-- This entire block runs atomically. No other server can interfere!
local tokensInfo = redis.call('HMGET', key, 'tokens', 'lastRefillTime')
-- ... math ...
redis.call('HMSET', key, 'tokens', tokens, 'lastRefillTime', now)
return allowed
```

### 2. Why Lazy Refilling?

Instead of running a background goroutine per IP address to add tokens every second (which would require one goroutine for every unique client — potentially millions), we use **lazy refilling**:

```go
// Calculate how many tokens to add ONLY when a request arrives
elapsed := now.Sub(b.lastRefillTime)
tokensToAdd := elapsed.Seconds() * rl.refillRate
```

This is zero-overhead: we only do math when a request actually arrives.

### 3. Double-Checked Locking Pattern

For the in-memory limiter, we need two separate locks:
- `sync.RWMutex` for the global bucket map (to allow concurrent reads)
- `sync.Mutex` per bucket (to protect individual token calculations)

```go
// Step 1: Cheap read lock — avoids write locking for existing keys
rl.mapMu.RLock()
b, exists := rl.buckets[key]
rl.mapMu.RUnlock()

if !exists {
    // Step 2: Full write lock + double-check (another goroutine may have
    // created this bucket between our RUnlock and Lock)
    rl.mapMu.Lock()
    b, exists = rl.buckets[key]
    if !exists {
        b = &bucket{tokens: rl.capacity, lastRefillTime: time.Now()}
        rl.buckets[key] = b
    }
    rl.mapMu.Unlock()
}
```

---

## Test Results

### Concurrency Unit Test (100 Goroutines)

```
=== RUN   TestMemoryRateLimiter_Concurrency
--- PASS: TestMemoryRateLimiter_Concurrency (0.00s)
PASS
ok  	github.com/distributed-rate-limiter/internal/limiter	0.339s
```

**What it tests:** 100 goroutines simultaneously hit `Allow()` for the same key on a bucket with capacity 10. Exactly 10 are allowed and 90 are blocked — with zero race conditions.

### Throughput Benchmarks

Run on: `11th Gen Intel(R) Core(TM) i5-11400H @ 2.70GHz` (12 logical CPUs)

```
goos: windows
goarch: amd64
cpu: 11th Gen Intel(R) Core(TM) i5-11400H @ 2.70GHz

BenchmarkMemoryRateLimiter_Allow-12      15,543,778    77.01 ns/op    0 B/op    0 allocs/op
BenchmarkMemoryRateLimiter_MultiKey-12   18,806,860    63.35 ns/op    0 B/op    0 allocs/op
```

**Key Results:**

| Metric            | Result                                       |
|-------------------|----------------------------------------------|
| Single-key throughput | **~13 million req/s** (1s / 77ns)       |
| Multi-key throughput  | **~15.8 million req/s** (1s / 63ns)     |
| Heap allocations      | **0 B/op, 0 allocs/op** (zero heap pressure) |
| Parallelism           | Tested across all 12 CPU cores           |

> The in-memory limiter achieves **zero heap allocations** per request — all state lives in pre-allocated structs. This directly contributes to sub-microsecond p99 latency.

### Running Tests Yourself

```bash
# Run unit tests
go test ./...

# Run benchmarks
go test ./internal/limiter/... -run=^$ -bench=. -benchmem

# Run with race detector (requires GCC on Linux/macOS)
go test ./... -race
```

---

## Prometheus Metrics

The server exposes a `/metrics` HTTP endpoint on port `2112` for Prometheus to scrape.

| Metric Name                      | Type      | Description                                          |
|----------------------------------|-----------|------------------------------------------------------|
| `rate_limiter_requests_total`    | Counter   | Total requests, labeled `status="allowed"/"blocked"` |
| `rate_limiter_latency_seconds`   | Histogram | Latency of the `Allow()` call (p50, p90, p99)        |

Example PromQL queries:
```promql
# Request rejection rate per second
rate(rate_limiter_requests_total{status="blocked"}[1m])

# p99 latency of the rate limiter
histogram_quantile(0.99, rate(rate_limiter_latency_seconds_bucket[5m]))
```

---

## Running the Server

**Prerequisites:** Go 1.21+, Redis running on `localhost:6379`

```bash
# Clone the repository
git clone https://github.com/Ash3002/distributed-token-rate-limiter.git
cd distributed-token-rate-limiter

# Run the server
go run ./cmd/server/main.go

# gRPC API will be available on :50051
# Prometheus metrics will be available on http://localhost:2112/metrics
```

---

## Phase-by-Phase Learning Roadmap

This project was built incrementally to demonstrate how production distributed systems evolve:

| Phase | What We Built | Key Concept |
|-------|--------------|-------------|
| **1** | In-memory Token Bucket | Go concurrency, `sync.Mutex`, race detector |
| **2** | Redis-backed distributed limiter | Lua atomicity, distributed race conditions |
| **3** | gRPC Unary Interceptor | Middleware patterns, Protocol Buffers |
| **4** | Prometheus instrumentation | Counters, Histograms, observability |
