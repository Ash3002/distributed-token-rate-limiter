package limiter

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// We define our Lua script as a constant.
// Redis will execute this entire script atomically.
const tokenBucketLua = `
	local key = KEYS[1]
	local capacity = tonumber(ARGV[1])
	local refillRate = tonumber(ARGV[2])
	local now = tonumber(ARGV[3])
	
	-- 1. Read current tokens and last refill time from Redis
	local tokensInfo = redis.call('HMGET', key, 'tokens', 'lastRefillTime')
	local tokens = tonumber(tokensInfo[1])
	local lastRefillTime = tonumber(tokensInfo[2])
	
	-- 2. If the bucket doesn't exist, initialize it
	if tokens == nil then
		tokens = capacity
		lastRefillTime = now
	end
	
	-- 3. Calculate new tokens to add (Lazy Refill)
	local elapsed = now - lastRefillTime
	local tokensToAdd = elapsed * refillRate
	tokens = tokens + tokensToAdd
	
	-- 4. Cap at max capacity
	if tokens > capacity then
		tokens = capacity
	end
	
	-- 5. Determine if we can allow the request
	local allowed = 0
	if tokens >= 1.0 then
		tokens = tokens - 1.0
		allowed = 1
	end
	
	-- 6. Save the state back to Redis
	redis.call('HMSET', key, 'tokens', tokens, 'lastRefillTime', now)
	
	-- 7. Return 1 (allowed) or 0 (blocked) to the Go backend
	return allowed
`

// RedisRateLimiter connects to Redis to enforce distributed rate limits.
type RedisRateLimiter struct {
	client     *redis.Client
	capacity   float64
	refillRate float64
}

// NewRedisRateLimiter creates a new Redis-backed rate limiter.
func NewRedisRateLimiter(client *redis.Client, capacity, refillRate float64) *RedisRateLimiter {
	return &RedisRateLimiter{
		client:     client,
		capacity:   capacity,
		refillRate: refillRate,
	}
}

// Allow executes the Lua script atomically in Redis.
func (rl *RedisRateLimiter) Allow(ctx context.Context, key string) (bool, error) {
	// We need high precision time for elapsed calculation
	now := float64(time.Now().UnixNano()) / 1e9

	// Execute the Lua script
	result, err := rl.client.Eval(ctx, tokenBucketLua, []string{key}, rl.capacity, rl.refillRate, now).Result()
	if err != nil {
		return false, fmt.Errorf("redis eval error: %w", err)
	}

	// Lua script returns an int64 (1 or 0)
	allowedInt, ok := result.(int64)
	if !ok {
		return false, fmt.Errorf("unexpected return type from lua script: %T", result)
	}

	return allowedInt == 1, nil
}
