package dev.minikestra.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class RetryPlannerTest {

    private final RetryPlanner planner = new RetryPlanner();

    @Test
    void exponentialBackoffDoublesUntilTheCap() {
        RetrySpec spec = new RetrySpec(5, Duration.ofSeconds(1), 2.0, Duration.ofSeconds(5));

        assertThat(planner.delayAfter(spec, 1)).isEqualTo(Duration.ofSeconds(1));
        assertThat(planner.delayAfter(spec, 2)).isEqualTo(Duration.ofSeconds(2));
        assertThat(planner.delayAfter(spec, 3)).isEqualTo(Duration.ofSeconds(4));
        assertThat(planner.delayAfter(spec, 4)).isEqualTo(Duration.ofSeconds(5));
    }

    @Test
    void exhaustedBudgetDoesNotScheduleAnotherTry() {
        RetrySpec spec = new RetrySpec(3, Duration.ofMillis(500), 2.0, Duration.ofSeconds(30));

        assertThat(planner.delayAfter(spec, 3)).isNull();
        assertThat(planner.delayAfter(spec, 4)).isNull();
    }

    @Test
    void singleAttemptPolicyNeverRetries() {
        assertThat(planner.delayAfter(RetrySpec.none(), 1)).isNull();
    }

    @Test
    void multiplierOfOneKeepsAConstantDelay() {
        RetrySpec spec = new RetrySpec(4, Duration.ofSeconds(2), 1.0, Duration.ofMinutes(1));

        assertThat(planner.delayAfter(spec, 1)).isEqualTo(Duration.ofSeconds(2));
        assertThat(planner.delayAfter(spec, 3)).isEqualTo(Duration.ofSeconds(2));
    }
}
