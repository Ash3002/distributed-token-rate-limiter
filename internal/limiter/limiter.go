package limiter

import "context"

// RateLimiter defines the behavior of any rate limiting strategy.
type RateLimiter interface {
	// Allow checks if a request for the given key is permitted.
	// We pass a context.Context because in a distributed system, this call 
	// might go over the network (e.g., to Redis), and we need a way to enforce timeouts.
	// It returns a boolean indicating if the request is allowed, and an error if the underlying storage fails.
	Allow(ctx context.Context, key string) (bool, error)
}
