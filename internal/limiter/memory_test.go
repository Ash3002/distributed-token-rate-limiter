package limiter

import (
	"context"
	"sync"
	"testing"
)

func TestMemoryRateLimiter_Concurrency(t *testing.T) {
	// 1. Setup: A token bucket with capacity 10 and refill rate 10 tokens/sec.
	rl := NewMemoryRateLimiter(10, 10)
	ctx := context.Background()
	key := "test_ip_127.0.0.1"

	var wg sync.WaitGroup
	concurrentRequests := 100
	successCount := 0
	var successMu sync.Mutex // To safely count our successful requests in the test

	// 2. Fire 100 requests at the EXACT same time
	for i := 0; i < concurrentRequests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			
			allowed, _ := rl.Allow(ctx, key)
			if allowed {
				successMu.Lock()
				successCount++
				successMu.Unlock()
			} else {
				// failed
			}
		}()
	}

	// 3. Wait for all 100 goroutines to finish
	wg.Wait()

	// 4. Assert: Even though 100 requests hit instantly, exactly 10 should be allowed.
	// (Because the capacity is 10, and no time has passed for a refill to occur).
	if successCount != 10 {
		t.Errorf("Expected exactly 10 requests to be allowed, but got %d", successCount)
	}
}
