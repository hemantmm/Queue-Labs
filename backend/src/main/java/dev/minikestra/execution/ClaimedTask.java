package dev.minikestra.execution;

import java.util.UUID;

public record ClaimedTask(
        UUID id,
        UUID executionId,
        String taskId,
        String type,
        int attempt,
        int maxAttempts,
        long timeoutMs,
        String workerId,
        String specJson
) {}
