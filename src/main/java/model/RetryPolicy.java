package model;

/**
 * Retry configuration attached to a task.
 *
 * Example JSON representation:
 * {
 *   "maxRetries": 3,
 *   "backoff": "EXPONENTIAL",
 *   "initialDelayMs": 10000
 * }
 */
public class RetryPolicy {

    public static final RetryPolicy DEFAULT =
            new RetryPolicy(3, BackoffStrategy.EXPONENTIAL, 10_000L);

    private final int maxRetries;
    private final BackoffStrategy backoff;
    private final long initialDelayMs;

    public RetryPolicy(int maxRetries, BackoffStrategy backoff, long initialDelayMs) {
        if (maxRetries < 0) throw new IllegalArgumentException("maxRetries must be >= 0");
        if (initialDelayMs <= 0) throw new IllegalArgumentException("initialDelayMs must be > 0");
        this.maxRetries = maxRetries;
        this.backoff = backoff;
        this.initialDelayMs = initialDelayMs;
    }

    public int getMaxRetries()        { return maxRetries; }
    public BackoffStrategy getBackoff() { return backoff; }
    public long getInitialDelayMs()   { return initialDelayMs; }

    /** Compute delay before the *next* retry (attempt is 1-based). */
    public long delayForAttempt(int attempt) {
        return backoff.computeDelay(attempt, initialDelayMs);
    }

    @Override
    public String toString() {
        return "RetryPolicy{max=" + maxRetries + ", backoff=" + backoff +
               ", initialDelay=" + initialDelayMs + "ms}";
    }
}
