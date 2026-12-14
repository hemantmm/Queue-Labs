package dev.minikestra.workflow;

import dev.minikestra.domain.ExecutionStatus;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class WorkflowViews {

    private WorkflowViews() {}

    public record LatestExecution(UUID id, ExecutionStatus status, Instant createdAt) {}

    public record WorkflowSummary(
            String id,
            String description,
            String schedule,
            int taskCount,
            Instant createdAt,
            Instant updatedAt,
            LatestExecution latestExecution
    ) {}

    public record InputField(String name, String type, boolean required, Object defaultValue) {}

    public record TaskField(String id, String type, List<String> dependsOn) {}

    public record WorkflowDetail(
            String id,
            String description,
            String yaml,
            String schedule,
            int taskCount,
            List<InputField> inputs,
            List<TaskField> tasks,
            Instant createdAt,
            Instant updatedAt
    ) {}

    public record WorkflowPreview(
            String id,
            String description,
            String schedule,
            List<InputField> inputs,
            List<TaskField> tasks
    ) {}

    public record ValidationResult(boolean valid, List<String> errors, WorkflowPreview workflow) {}
}
