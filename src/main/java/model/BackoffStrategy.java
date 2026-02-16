package model;

/**
 * Backoff strategies for task retries.
 */
public enum BackoffStrategy {
    FIXED,        // always wait the same duration
    LINEAR,       // delay = initialDelay * attempt
    EXPONENTIAL;  // delay = initialDelay * 2^(attempt-1)

    /**
     * Compute the delay in milliseconds for a given attempt number.
     *
     * @param attempt       current attempt (1-based)
     * @param initialDelayMs base delay in milliseconds
     * @return delay in ms before next retry
     */
    public long computeDelay(int attempt, long initialDelayMs) {
        return switch (this) {
            case FIXED       -> initialDelayMs;
            case LINEAR      -> initialDelayMs * attempt;
            case EXPONENTIAL -> initialDelayMs * (1L << (attempt - 1));
        };
    }
}
