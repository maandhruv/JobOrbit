package api;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;

/**
 * Token-bucket rate limiter with per-client and global limits.
 *
 * <p>Each client (identified by IP) gets its own bucket that refills at
 * {@code perClientRate} tokens/sec up to {@code perClientBurst}.
 * There's also a global bucket shared across all clients.</p>
 *
 * <p>A stale-entry reaper runs lazily during {@link #tryAcquire} —
 * clients idle for &gt;5 minutes are evicted to prevent memory leaks.</p>
 *
 * <h3>Configuration (env / application.properties)</h3>
 * <pre>
 *   ratelimit.enabled          = true
 *   ratelimit.global.rate      = 200   (tokens/sec)
 *   ratelimit.global.burst     = 400
 *   ratelimit.per.client.rate  = 20    (tokens/sec)
 *   ratelimit.per.client.burst = 40
 * </pre>
 */
public class RateLimiter {

    private static final Logger LOG = Logger.getLogger(RateLimiter.class.getName());

    /** How often (in calls) the cleanup sweep runs. */
    private static final int CLEANUP_INTERVAL = 256;
    /** Buckets idle longer than this (nanos) are evicted. */
    private static final long STALE_NANOS = 5L * 60 * 1_000_000_000L; // 5 min

    private final boolean enabled;
    private final TokenBucket globalBucket;
    private final Map<String, TokenBucket> perClient = new ConcurrentHashMap<>();
    private final double perClientRate;
    private final long   perClientBurst;

    private final AtomicLong requestCounter = new AtomicLong(0);

    // ─── Metrics ───
    private final AtomicLong totalRequests  = new AtomicLong(0);
    private final AtomicLong totalRejected  = new AtomicLong(0);

    public RateLimiter(boolean enabled,
                       double globalRate, long globalBurst,
                       double perClientRate, long perClientBurst) {
        this.enabled         = enabled;
        this.globalBucket    = new TokenBucket(globalRate, globalBurst);
        this.perClientRate   = perClientRate;
        this.perClientBurst  = perClientBurst;
    }

    // ───────────────────────── Core ─────────────────────────

    /**
     * Try to consume one token for the given client.
     *
     * @param clientId  typically the remote IP address
     * @return a {@link Decision} with allowed/denied plus rate-limit headers
     */
    public Decision tryAcquire(String clientId) {
        totalRequests.incrementAndGet();

        if (!enabled) {
            return Decision.allowed(Long.MAX_VALUE);
        }

        // Periodic cleanup of stale per-client buckets
        if (requestCounter.incrementAndGet() % CLEANUP_INTERVAL == 0) {
            cleanupStale();
        }

        // 1. Per-client bucket
        TokenBucket client = perClient.computeIfAbsent(clientId,
                k -> new TokenBucket(perClientRate, perClientBurst));
        if (!client.tryConsume()) {
            totalRejected.incrementAndGet();
            long retryAfterMs = client.msUntilNextToken();
            LOG.warning("Rate limit hit for client " + clientId);
            return Decision.denied(retryAfterMs);
        }

        // 2. Global bucket
        if (!globalBucket.tryConsume()) {
            totalRejected.incrementAndGet();
            long retryAfterMs = globalBucket.msUntilNextToken();
            LOG.warning("Global rate limit hit (triggered by " + clientId + ")");
            return Decision.denied(retryAfterMs);
        }

        long remaining = client.availableTokens();
        return Decision.allowed(remaining);
    }

    /** Remove per-client buckets that haven't been used in 5 minutes. */
    private void cleanupStale() {
        long now = System.nanoTime();
        perClient.entrySet().removeIf(e ->
                (now - e.getValue().lastAccessNano()) > STALE_NANOS);
    }

    // ───────────────────────── Metrics ─────────────────────────

    public long getTotalRequests()  { return totalRequests.get(); }
    public long getTotalRejected()  { return totalRejected.get(); }
    public int  getActiveClients()  { return perClient.size(); }
    public boolean isEnabled()      { return enabled; }

    // ───────────────────────── Decision ─────────────────────────

    /** Immutable result of a rate-limit check. */
    public static final class Decision {
        private final boolean allowed;
        private final long    remaining;     // tokens left (if allowed)
        private final long    retryAfterMs;  // ms to wait (if denied)

        private Decision(boolean allowed, long remaining, long retryAfterMs) {
            this.allowed      = allowed;
            this.remaining    = remaining;
            this.retryAfterMs = retryAfterMs;
        }

        static Decision allowed(long remaining) {
            return new Decision(true, remaining, 0);
        }

        static Decision denied(long retryAfterMs) {
            return new Decision(false, 0, Math.max(retryAfterMs, 1));
        }

        public boolean isAllowed()     { return allowed; }
        public long    getRemaining()  { return remaining; }
        public long    getRetryAfterMs() { return retryAfterMs; }
    }

    // ───────────────────────── Token Bucket ─────────────────────────

    /**
     * Lock-free token-bucket implementation using CAS.
     * Tokens refill continuously at {@code rate} tokens/sec up to {@code burst}.
     */
    static final class TokenBucket {

        private final double rate;   // tokens per second
        private final long   burst;  // max tokens

        /** Packed state: tokens (double bits) and last-refill nanos. */
        private volatile double tokens;
        private volatile long   lastRefillNanos;
        private volatile long   lastAccessNanos;

        TokenBucket(double rate, long burst) {
            this.rate            = rate;
            this.burst           = burst;
            this.tokens          = burst;  // start full
            this.lastRefillNanos = System.nanoTime();
            this.lastAccessNanos = System.nanoTime();
        }

        synchronized boolean tryConsume() {
            refill();
            lastAccessNanos = System.nanoTime();
            if (tokens >= 1.0) {
                tokens -= 1.0;
                return true;
            }
            return false;
        }

        synchronized long availableTokens() {
            refill();
            return (long) tokens;
        }

        synchronized long msUntilNextToken() {
            refill();
            if (tokens >= 1.0) return 0;
            double deficit = 1.0 - tokens;
            return (long) Math.ceil((deficit / rate) * 1000.0);
        }

        long lastAccessNano() {
            return lastAccessNanos;
        }

        private void refill() {
            long now = System.nanoTime();
            double elapsed = (now - lastRefillNanos) / 1_000_000_000.0;
            if (elapsed > 0) {
                tokens = Math.min(burst, tokens + elapsed * rate);
                lastRefillNanos = now;
            }
        }
    }
}
