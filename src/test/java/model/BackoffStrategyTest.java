package model;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.*;

class BackoffStrategyTest {

    @Test
    @DisplayName("FIXED backoff returns same delay regardless of attempt")
    void fixedBackoff() {
        assertEquals(5000, BackoffStrategy.FIXED.computeDelay(1, 5000));
        assertEquals(5000, BackoffStrategy.FIXED.computeDelay(2, 5000));
        assertEquals(5000, BackoffStrategy.FIXED.computeDelay(5, 5000));
        assertEquals(5000, BackoffStrategy.FIXED.computeDelay(100, 5000));
    }

    @Test
    @DisplayName("LINEAR backoff scales linearly with attempt")
    void linearBackoff() {
        assertEquals(3000,  BackoffStrategy.LINEAR.computeDelay(1, 3000));
        assertEquals(6000,  BackoffStrategy.LINEAR.computeDelay(2, 3000));
        assertEquals(9000,  BackoffStrategy.LINEAR.computeDelay(3, 3000));
        assertEquals(15000, BackoffStrategy.LINEAR.computeDelay(5, 3000));
    }

    @Test
    @DisplayName("EXPONENTIAL backoff doubles each attempt")
    void exponentialBackoff() {
        assertEquals(10000, BackoffStrategy.EXPONENTIAL.computeDelay(1, 10000)); // 10s * 2^0
        assertEquals(20000, BackoffStrategy.EXPONENTIAL.computeDelay(2, 10000)); // 10s * 2^1
        assertEquals(40000, BackoffStrategy.EXPONENTIAL.computeDelay(3, 10000)); // 10s * 2^2
        assertEquals(80000, BackoffStrategy.EXPONENTIAL.computeDelay(4, 10000)); // 10s * 2^3
    }

    @ParameterizedTest
    @CsvSource({
        "FIXED, 1, 1000, 1000",
        "FIXED, 10, 1000, 1000",
        "LINEAR, 1, 2000, 2000",
        "LINEAR, 3, 2000, 6000",
        "EXPONENTIAL, 1, 500, 500",
        "EXPONENTIAL, 4, 500, 4000"
    })
    @DisplayName("Parameterized backoff computations")
    void parameterizedBackoff(BackoffStrategy strategy, int attempt, long initialDelay, long expected) {
        assertEquals(expected, strategy.computeDelay(attempt, initialDelay));
    }
}
