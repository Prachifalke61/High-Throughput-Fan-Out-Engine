package com.fanout.engine.throttle;

/**
 * Rate limiter using token bucket algorithm.
 * Ensures that records are sent at or below the configured rate limit.
 */
public class RateLimiter {
    private final int rateLimit; // records per second
    private final Object lock = new Object();
    private long lastRefillTime;
    private double tokens;

    /**
     * Create a rate limiter.
     *
     * @param rateLimit records per second
     */
    public RateLimiter(int rateLimit) {
        this.rateLimit = rateLimit;
        this.lastRefillTime = System.currentTimeMillis();
        this.tokens = rateLimit;
    }

    /**
     * Acquire permission to process a record.
     * Blocks if rate limit is exceeded.
     */
    public void acquire() {
        acquire(1);
    }

    /**
     * Acquire permission for multiple records.
     * Blocks if rate limit is exceeded.
     *
     * @param tokens number of tokens to acquire
     */
    public void acquire(int tokens) {
        if (rateLimit <= 0) {
            return; // No rate limiting
        }

        synchronized (lock) {
            refillTokens();

            while (this.tokens < tokens) {
                long waitTime = calculateWaitTime(tokens);
                try {
                    Thread.sleep(Math.max(1, waitTime));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                refillTokens();
            }

            this.tokens -= tokens;
        }
    }

    private void refillTokens() {
        long now = System.currentTimeMillis();
        long timePassed = now - lastRefillTime;
        double tokensToAdd = (timePassed / 1000.0) * rateLimit;
        this.tokens = Math.min(tokens + tokensToAdd, rateLimit);
        this.lastRefillTime = now;
    }

    private long calculateWaitTime(int tokensNeeded) {
        long timePassed = System.currentTimeMillis() - lastRefillTime;
        double currentRate = tokens + (timePassed / 1000.0) * rateLimit;
        if (currentRate >= tokensNeeded) {
            return 0;
        }
        double tokensNeeded_d = tokensNeeded - currentRate;
        return (long) ((tokensNeeded_d / rateLimit) * 1000);
    }
}
