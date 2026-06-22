package limiter

import (
	"context"
	"sync"
	"time"
)

// bucket represents the state for a single client (e.g., a single IP address).
type bucket struct {
	tokens         float64
	lastRefillTime time.Time
	mu             sync.Mutex // The lock! This ensures only one goroutine can modify this specific bucket.
}

// MemoryRateLimiter is an in-memory implementation of the Token Bucket algorithm.
type MemoryRateLimiter struct {
	capacity   float64
	refillRate float64 // tokens per second

	// We need a map to store a bucket for every unique client key (IP address).
	// Because Go maps are not thread-safe, we also need a lock for the map itself
	// when adding new clients.
	mapMu   sync.RWMutex
	buckets map[string]*bucket
}

// NewMemoryRateLimiter creates a new in-memory rate limiter.
func NewMemoryRateLimiter(capacity float64, refillRate float64) *MemoryRateLimiter {
	return &MemoryRateLimiter{
		capacity:   capacity,
		refillRate: refillRate,
		buckets:    make(map[string]*bucket),
	}
}

func (rl *MemoryRateLimiter) Allow(ctx context.Context, key string) (bool, error) {
	// TODO: 1. Safely retrieve or create the bucket for the given `key` using rl.mapMu.
	rl.mapMu.RLock() //read lock
	b, exists := rl.buckets[key]
	rl.mapMu.RUnlock()
	if !exists { // if the lock doesnt exist then create it
		rl.mapMu.Lock()             // write lock
		b, exists = rl.buckets[key] // Double Check pattern
		if !exists {
			b = &bucket{
				tokens:         rl.capacity, // start with a full bucket
				lastRefillTime: time.Now(),  // record when it was created
			}
			rl.buckets[key] = b // add the new bucket to the map
		}
		rl.mapMu.Unlock() // unlock the map
	}
	// TODO: 2. Lock the specific bucket using bucket.mu.
	b.mu.Lock()
	defer b.mu.Unlock() //defer is used so that the surrounding code is executed before the function returns

	// TODO: 3. Calculate how much time has passed since bucket.lastRefillTime.
	now := time.Now()
	elapsed := now.Sub(b.lastRefillTime)
	tokensToAdd := elapsed.Seconds() * rl.refillRate
	b.tokens += tokensToAdd
	if b.tokens > rl.capacity {
		b.tokens = rl.capacity
	}
	b.lastRefillTime = now // update last refill time

	// TODO: 4. Add new tokens to the bucket based on the time passed and rl.refillRate.
	//          Make sure the tokens don't exceed rl.capacity!

	// TODO: 5. If tokens >= 1, subtract 1, update lastRefillTime, and return true.
	//          Otherwise, return false.
	if b.tokens >= 1.0 {
		b.tokens -= 1.0
		b.lastRefillTime = now
		return true, nil
	}

	b.lastRefillTime = now
	return false, nil
}
