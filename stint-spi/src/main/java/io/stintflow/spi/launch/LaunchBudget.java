package io.stintflow.spi.launch;

import java.time.Duration;

/** What a single launch may use: how many may run at once and how long one may take. */
public record LaunchBudget(int maxConcurrent, Duration timeout) {

    public LaunchBudget {
        if (maxConcurrent < 1) {
            throw new IllegalArgumentException("maxConcurrent must be at least 1");
        }
        if (timeout == null || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
    }
}
