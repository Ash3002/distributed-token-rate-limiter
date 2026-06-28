package limiter

import (
	"context"
	"testing"
)

func BenchmarkMemoryRateLimiter_Allow(b *testing.B) {
	rl := NewMemoryRateLimiter(1_000_000, 1_000_000)
	ctx := context.Background()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			rl.Allow(ctx, "bench-key")
		}
	})
}

func BenchmarkMemoryRateLimiter_MultiKey(b *testing.B) {
	rl := NewMemoryRateLimiter(1_000_000, 1_000_000)
	ctx := context.Background()
	keys := []string{"key-a", "key-b", "key-c", "key-d", "key-e",
		"key-f", "key-g", "key-h", "key-i", "key-j"}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			rl.Allow(ctx, keys[i%len(keys)])
			i++
		}
	})
}
