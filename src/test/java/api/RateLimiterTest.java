package api;

import org.junit.jupiter.api.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for the token-bucket {@link RateLimiter}.
 *
 * Covers per-client limits, global limits, burst behaviour,
 * the disabled bypass, metrics, and stale-client cleanup.
 */
class RateLimiterTest {

    // ───────────────────────── Disabled ─────────────────────────

    @Test
    @DisplayName("Disabled limiter allows all requests")
    void disabledLimiterAllowsAll() {
        RateLimiter rl = new RateLimiter(false, 1, 1, 1, 1);
        for (int i = 0; i < 100; i++) {
            assertTrue(rl.tryAcquire("1.2.3.4").isAllowed());
        }
        assertEquals(100, rl.getTotalRequests());
        assertEquals(0, rl.getTotalRejected());
        assertFalse(rl.isEnabled());
    }

    // ───────────────────── Per-Client Limit ─────────────────────

    @Test
    @DisplayName("Per-client burst is respected")
    void perClientBurstLimit() {
        // global=1000 (high), per-client=5 burst, 5/sec rate
        RateLimiter rl = new RateLimiter(true, 1000, 1000, 5, 5);

        // First 5 should pass (bucket starts full)
        for (int i = 0; i < 5; i++) {
            RateLimiter.Decision d = rl.tryAcquire("client-A");
            assertTrue(d.isAllowed(), "Request " + i + " should be allowed");
        }

        // 6th should be rejected
        RateLimiter.Decision d6 = rl.tryAcquire("client-A");
        assertFalse(d6.isAllowed(), "Request 6 should be rejected");
        assertTrue(d6.getRetryAfterMs() > 0);
    }

    @Test
    @DisplayName("Different clients have independent buckets")
    void independentClientBuckets() {
        RateLimiter rl = new RateLimiter(true, 1000, 1000, 2, 2);

        // Exhaust client A
        assertTrue(rl.tryAcquire("A").isAllowed());
        assertTrue(rl.tryAcquire("A").isAllowed());
        assertFalse(rl.tryAcquire("A").isAllowed());

        // Client B should still work
        assertTrue(rl.tryAcquire("B").isAllowed());
        assertTrue(rl.tryAcquire("B").isAllowed());
        assertFalse(rl.tryAcquire("B").isAllowed());
    }

    // ───────────────────── Global Limit ─────────────────────

    @Test
    @DisplayName("Global burst is respected across clients")
    void globalBurstLimit() {
        // global burst=3, per-client burst=10 (high)
        RateLimiter rl = new RateLimiter(true, 3, 3, 100, 100);

        assertTrue(rl.tryAcquire("A").isAllowed());
        assertTrue(rl.tryAcquire("B").isAllowed());
        assertTrue(rl.tryAcquire("C").isAllowed());

        // Global bucket exhausted — even a new client is rejected
        RateLimiter.Decision d = rl.tryAcquire("D");
        assertFalse(d.isAllowed());
        assertTrue(d.getRetryAfterMs() > 0);
    }

    // ───────────────────── Token Refill ─────────────────────

    @Test
    @DisplayName("Tokens refill over time")
    void tokensRefillAfterWait() throws InterruptedException {
        // rate = 100/sec (so ~1 token every 10ms), burst = 1
        RateLimiter rl = new RateLimiter(true, 1000, 1000, 100, 1);

        // Consume the single token
        assertTrue(rl.tryAcquire("X").isAllowed());
        assertFalse(rl.tryAcquire("X").isAllowed());

        // Wait ~50ms for tokens to refill
        Thread.sleep(50);

        // Should have at least 1 token now
        assertTrue(rl.tryAcquire("X").isAllowed());
    }

    // ───────────────────── Decision Fields ─────────────────────

    @Test
    @DisplayName("Allowed decision has remaining tokens")
    void allowedDecisionHasRemaining() {
        RateLimiter rl = new RateLimiter(true, 1000, 1000, 10, 10);

        RateLimiter.Decision d = rl.tryAcquire("Z");
        assertTrue(d.isAllowed());
        assertTrue(d.getRemaining() >= 0);
        assertEquals(0, d.getRetryAfterMs());
    }

    @Test
    @DisplayName("Denied decision has retryAfterMs > 0")
    void deniedDecisionHasRetryAfter() {
        RateLimiter rl = new RateLimiter(true, 1000, 1000, 1, 1);

        rl.tryAcquire("Z"); // consume single token
        RateLimiter.Decision d = rl.tryAcquire("Z");
        assertFalse(d.isAllowed());
        assertTrue(d.getRetryAfterMs() >= 1);
        assertEquals(0, d.getRemaining());
    }

    // ───────────────────── Metrics ─────────────────────────

    @Test
    @DisplayName("Metrics track total and rejected")
    void metricsTracking() {
        RateLimiter rl = new RateLimiter(true, 1000, 1000, 2, 2);

        rl.tryAcquire("M");  // allowed
        rl.tryAcquire("M");  // allowed
        rl.tryAcquire("M");  // rejected

        assertEquals(3, rl.getTotalRequests());
        assertEquals(1, rl.getTotalRejected());
        assertTrue(rl.getActiveClients() >= 1);
    }

    // ──────────────── Active Clients Count ────────────────

    @Test
    @DisplayName("Active clients count reflects unique IPs")
    void activeClientsCount() {
        RateLimiter rl = new RateLimiter(true, 1000, 1000, 10, 10);

        rl.tryAcquire("10.0.0.1");
        rl.tryAcquire("10.0.0.2");
        rl.tryAcquire("10.0.0.3");
        rl.tryAcquire("10.0.0.1"); // duplicate

        assertEquals(3, rl.getActiveClients());
    }

    // ──────────────── Token Bucket Unit Tests ────────────────

    @Test
    @DisplayName("TokenBucket: fresh bucket starts full")
    void freshBucketFull() {
        RateLimiter.TokenBucket tb = new RateLimiter.TokenBucket(10, 5);
        assertEquals(5, tb.availableTokens());
    }

    @Test
    @DisplayName("TokenBucket: consume decrements tokens")
    void consumeDecrements() {
        RateLimiter.TokenBucket tb = new RateLimiter.TokenBucket(10, 3);
        assertTrue(tb.tryConsume());
        assertTrue(tb.tryConsume());
        assertTrue(tb.tryConsume());
        assertFalse(tb.tryConsume());
    }

    @Test
    @DisplayName("TokenBucket: msUntilNextToken is 0 when tokens available")
    void msUntilNextTokenZeroWhenAvailable() {
        RateLimiter.TokenBucket tb = new RateLimiter.TokenBucket(10, 5);
        assertEquals(0, tb.msUntilNextToken());
    }

    @Test
    @DisplayName("TokenBucket: msUntilNextToken positive when empty")
    void msUntilNextTokenPositiveWhenEmpty() {
        RateLimiter.TokenBucket tb = new RateLimiter.TokenBucket(10, 1);
        tb.tryConsume(); // exhaust
        assertTrue(tb.msUntilNextToken() > 0);
    }

    @Test
    @DisplayName("TokenBucket: tokens refill after elapsed time")
    void tokenBucketRefills() throws InterruptedException {
        RateLimiter.TokenBucket tb = new RateLimiter.TokenBucket(100, 1);
        tb.tryConsume(); // exhaust
        assertEquals(0, tb.availableTokens());

        Thread.sleep(50); // at 100/sec, ~5 tokens in 50ms
        assertTrue(tb.availableTokens() >= 1);
    }

    @Test
    @DisplayName("TokenBucket: tokens capped at burst")
    void tokensCappedAtBurst() throws InterruptedException {
        RateLimiter.TokenBucket tb = new RateLimiter.TokenBucket(1000, 3);
        Thread.sleep(50); // way more than enough to fill
        assertEquals(3, tb.availableTokens()); // capped
    }

    // ───────────── High-rate Burst Scenario ─────────────

    @Test
    @DisplayName("Burst of requests: first N allowed, rest rejected")
    void burstScenario() {
        int burst = 10;
        RateLimiter rl = new RateLimiter(true, 1000, 1000, 5, burst);

        int allowed = 0;
        int rejected = 0;
        for (int i = 0; i < 20; i++) {
            if (rl.tryAcquire("burst-client").isAllowed()) allowed++;
            else rejected++;
        }
        assertEquals(burst, allowed);
        assertEquals(10, rejected);
    }
}
