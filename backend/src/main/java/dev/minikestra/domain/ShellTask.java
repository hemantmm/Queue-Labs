package dev.minikestra.domain;

import java.time.Duration;
import java.util.List;

public record ShellTask(
        String id,
        List<String> dependsOn,
        Duration timeout,
        RetrySpec retry,
        String command
) implements TaskDefinition {

    @Override
    public TaskType type() {
        return TaskType.SHELL;
    }
}
