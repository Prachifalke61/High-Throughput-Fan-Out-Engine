package com.fanout.engine.throttle;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for Rate Limiter.
 */
public class RateLimiterTest {

    @Test
    public void testRateLimiterBasic() throws InterruptedException {
        RateLimiter limiter = new RateLimiter(10); // 10 records per second

        long startTime = System.currentTimeMillis();
        for (int i = 0; i < 10; i++) {
            limiter.acquire();
        }
        long elapsed = System.currentTimeMillis() - startTime;

        // Should complete in ~0 seconds (all within 1 second)
        assertTrue(elapsed < 2000, "Should be fast for initial tokens");
    }

    @Test
    public void testRateLimiterThrottling() throws InterruptedException {
        RateLimiter limiter = new RateLimiter(5); // 5 records per second

        long startTime = System.currentTimeMillis();
        for (int i = 0; i < 10; i++) {
            limiter.acquire();
        }
        long elapsed = System.currentTimeMillis() - startTime;

        // Should take approximately 1000-2000ms to complete 10 requests at 5/sec
        assertTrue(elapsed >= 800, "Should throttle requests: " + elapsed + "ms");
        assertTrue(elapsed < 3000, "Should not take too long: " + elapsed + "ms");
    }

    @Test
    public void testRateLimiterNoLimit() throws InterruptedException {
        RateLimiter limiter = new RateLimiter(0); // No rate limit

        long startTime = System.currentTimeMillis();
        for (int i = 0; i < 1000; i++) {
            limiter.acquire();
        }
        long elapsed = System.currentTimeMillis() - startTime;

        // Should complete almost instantly
        assertTrue(elapsed < 100, "No rate limit should be instant");
    }

    @Test
    public void testRateLimiterMultipleTokens() throws InterruptedException {
        RateLimiter limiter = new RateLimiter(10);

        long startTime = System.currentTimeMillis();
        limiter.acquire(5);
        limiter.acquire(5);
        long elapsed = System.currentTimeMillis() - startTime;

        // Should complete quickly
        assertTrue(elapsed < 1000, "Should handle multiple tokens");
    }
}
