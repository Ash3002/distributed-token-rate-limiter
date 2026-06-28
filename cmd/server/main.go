package main

import (
	"log"
	"net"
	"net/http"

	ratelimiterv1 "github.com/distributed-rate-limiter/api/ratelimiter/v1"
	"github.com/distributed-rate-limiter/internal/limiter"
	"github.com/distributed-rate-limiter/internal/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
)

func main() {
	// 1. Initialize Redis Client
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	// 2. Create the Rate Limiter (10 capacity, 10 tokens/sec refill)
	// We use the Redis backend for our distributed architecture!
	redisLimiter := limiter.NewRedisRateLimiter(rdb, 10.0, 10.0)

	// 3. Setup gRPC Server with our Rate Limit Interceptor
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(middleware.RateLimitInterceptor(redisLimiter)),
	)
	
	// Normally we would register our actual API endpoints here...
	// ratelimiterv1.RegisterRateLimiterServiceServer(grpcServer, &myServer{})

	// 4. Start an HTTP server on port 2112 exclusively for Prometheus to pull metrics!
	go func() {
		http.Handle("/metrics", promhttp.Handler())
		log.Println("Prometheus metrics server listening on :2112")
		if err := http.ListenAndServe(":2112", nil); err != nil {
			log.Fatalf("Failed to start metrics server: %v", err)
		}
	}()

	// 5. Start the gRPC server on port 50051
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Failed to listen on gRPC port: %v", err)
	}

	log.Println("gRPC API Server listening on :50051")
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve gRPC: %v", err)
	}
}
