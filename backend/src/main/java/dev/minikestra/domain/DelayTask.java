package dev.minikestra.domain;

import java.time.Duration;
import java.util.List;

public record DelayTask(
        String id,
        List<String> dependsOn,
        Duration timeout,
        RetrySpec retry,
        Duration duration
) implements TaskDefinition {

    @Override
    public TaskType type() {
        return TaskType.DELAY;
    }
}
