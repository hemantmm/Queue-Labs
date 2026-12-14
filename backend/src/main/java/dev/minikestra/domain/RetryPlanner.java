package dev.minikestra.domain;

import java.time.Duration;
import org.springframework.stereotype.Component;

@Component
public class RetryPlanner {

    /**
     * Delay to wait after {@code failedAttempt} (1-based) before trying again.
     * Returns null when the attempt budget is spent.
     */
    public Duration delayAfter(RetrySpec spec, int failedAttempt) {
        if (spec == null || failedAttempt >= spec.maxAttempts()) {
            return null;
        }
        double factor = Math.pow(spec.multiplier(), Math.max(0, failedAttempt - 1));
        long raw = Math.round(spec.delay().toMillis() * factor);
        long nonNegative = Math.max(0, raw);
        long capped = Math.min(spec.maxDelay().toMillis(), nonNegative);
        return Duration.ofMillis(capped);
    }
}
