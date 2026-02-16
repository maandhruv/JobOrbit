package model;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import static org.junit.jupiter.api.Assertions.*;

class RetryPolicyTest {

    @Test
    @DisplayName("Default policy has expected values")
    void defaultPolicy() {
        RetryPolicy def = RetryPolicy.DEFAULT;
        assertEquals(3, def.getMaxRetries());
        assertEquals(BackoffStrategy.EXPONENTIAL, def.getBackoff());
        assertEquals(10_000L, def.getInitialDelayMs());
    }

    @Test
    @DisplayName("delayForAttempt delegates to backoff strategy")
    void delayForAttempt() {
        RetryPolicy linear = new RetryPolicy(3, BackoffStrategy.LINEAR, 2000);
        assertEquals(2000, linear.delayForAttempt(1));
        assertEquals(4000, linear.delayForAttempt(2));
        assertEquals(6000, linear.delayForAttempt(3));
    }

    @Test
    @DisplayName("Negative maxRetries throws")
    void negativeMaxRetries() {
        assertThrows(IllegalArgumentException.class,
            () -> new RetryPolicy(-1, BackoffStrategy.FIXED, 1000));
    }

    @Test
    @DisplayName("Zero or negative initialDelayMs throws")
    void invalidInitialDelay() {
        assertThrows(IllegalArgumentException.class,
            () -> new RetryPolicy(3, BackoffStrategy.FIXED, 0));
        assertThrows(IllegalArgumentException.class,
            () -> new RetryPolicy(3, BackoffStrategy.FIXED, -500));
    }

    @Test
    @DisplayName("Zero retries is valid (fail immediately)")
    void zeroRetriesAllowed() {
        RetryPolicy policy = new RetryPolicy(0, BackoffStrategy.FIXED, 1000);
        assertEquals(0, policy.getMaxRetries());
    }
}
