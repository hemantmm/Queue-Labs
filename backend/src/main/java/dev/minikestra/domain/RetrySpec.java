package dev.minikestra.domain;

import java.time.Duration;

/**
 * @param maxAttempts total tries, including the first one. {@code 1} means no retry.
 * @param delay       base delay applied after the first failure
 * @param multiplier  exponential factor. Attempt {@code n} waits {@code delay * multiplier^(n-1)}.
 * @param maxDelay    cap on the computed delay
 */
public record RetrySpec(int maxAttempts, Duration delay, double multiplier, Duration maxDelay) {

    public RetrySpec {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        if (multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be >= 1");
        }
        if (delay.isNegative() || maxDelay.isNegative()) {
            throw new IllegalArgumentException("retry delays cannot be negative");
        }
    }

    public static RetrySpec none() {
        return new RetrySpec(1, Duration.ofSeconds(1), 2.0, Duration.ofMinutes(1));
    }
}
