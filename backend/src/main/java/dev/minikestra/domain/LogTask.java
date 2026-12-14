package dev.minikestra.domain;

import java.time.Duration;
import java.util.List;

public record LogTask(
        String id,
        List<String> dependsOn,
        Duration timeout,
        RetrySpec retry,
        String message
) implements TaskDefinition {

    @Override
    public TaskType type() {
        return TaskType.LOG;
    }
}
