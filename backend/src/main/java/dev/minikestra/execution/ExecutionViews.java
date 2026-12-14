package dev.minikestra.execution;

import dev.minikestra.domain.ExecutionStatus;
import dev.minikestra.domain.TaskStatus;
import dev.minikestra.domain.TriggerType;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public final class ExecutionViews {

    private ExecutionViews() {}

    public record ExecutionSummary(
            UUID id,
            String workflowId,
            ExecutionStatus status,
            TriggerType triggerType,
            Map<String, Object> inputs,
            Instant createdAt,
            Instant startedAt,
            Instant finishedAt
    ) {}

    public record LogLine(long id, String stream, String message, Instant createdAt) {}

    public record TaskView(
            UUID id,
            String taskId,
            String type,
            TaskStatus status,
            int attempt,
            int maxAttempts,
            String workerId,
            String error,
            Map<String, Object> outputs,
            List<String> dependsOn,
            List<LogLine> logs,
            Instant startedAt,
            Instant finishedAt,
            Instant nextAttemptAt
    ) {}

    public record ExecutionDetail(
            UUID id,
            String workflowId,
            ExecutionStatus status,
            TriggerType triggerType,
            Map<String, Object> inputs,
            Instant createdAt,
            Instant startedAt,
            Instant finishedAt,
            List<TaskView> tasks
    ) {}
}
