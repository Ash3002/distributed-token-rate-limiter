package middleware

import (
	"context"

	"time"

	"github.com/distributed-rate-limiter/internal/limiter"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// --- PROMETHEUS METRICS ---
// We define these as global variables so Prometheus can track them across the lifetime of the application.
var (
	// A Counter only goes up. Perfect for tracking total requests.
	requestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "rate_limiter_requests_total",
		Help: "Total number of requests processed by the rate limiter",
	}, []string{"status"}) // The "status" label will be "allowed" or "blocked"

	// A Histogram tracks distributions. Perfect for measuring how fast our Redis Lua script is (p99 latency).
	limiterLatency = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "rate_limiter_latency_seconds",
		Help:    "Latency of the rate limiter Allow() call in seconds",
		Buckets: prometheus.DefBuckets,
	})
)

// RateLimitInterceptor returns a new gRPC Unary Server Interceptor that applies rate limiting.
// It sits perfectly transparent in front of all our actual API endpoints.
func RateLimitInterceptor(rl limiter.RateLimiter) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		
		// 1. Extract the client identifier (e.g., an IP address or API Key) from the gRPC metadata.
		// If none is provided, we can fallback to a default or block them.
		var clientKey string
		md, ok := metadata.FromIncomingContext(ctx)
		if ok && len(md.Get("x-api-key")) > 0 {
			clientKey = md.Get("x-api-key")[0]
		} else {
			clientKey = "unknown-client"
		}

		// --- START TIMER ---
		startTime := time.Now()

		// 2. Call our unified RateLimiter interface (could be Redis or Memory!)
		allowed, err := rl.Allow(ctx, clientKey)
		
		// --- RECORD LATENCY ---
		// We record how long the Redis Lua script (or memory math) actually took.
		limiterLatency.Observe(time.Since(startTime).Seconds())

		if err != nil {
			// If our Redis cluster is down, we might want to fail open or fail closed. 
			// Failing closed (blocking) is safer for protecting downstream services.
			return nil, status.Errorf(codes.Internal, "rate limiter error: %v", err)
		}

		// 3. If they are over their token limit, block them immediately.
		if !allowed {
			// Increment the Prometheus counter with the "blocked" label
			requestsTotal.WithLabelValues("blocked").Inc()
			return nil, status.Errorf(codes.ResourceExhausted, "rate limit exceeded for key: %s", clientKey)
		}

		// 4. They have tokens! Allow the request to pass.
		// Increment the Prometheus counter with the "allowed" label
		requestsTotal.WithLabelValues("allowed").Inc()
		return handler(ctx, req)
	}
}
