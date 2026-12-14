package dev.minikestra.domain;

import java.time.Duration;
import java.util.List;
import java.util.Map;

public record HttpTask(
        String id,
        List<String> dependsOn,
        Duration timeout,
        RetrySpec retry,
        String method,
        String url,
        Map<String, String> headers,
        String body
) implements TaskDefinition {

    @Override
    public TaskType type() {
        return TaskType.HTTP;
    }
}
