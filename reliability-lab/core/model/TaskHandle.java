package core.model;

import java.util.Objects;

/** Identifies a task across observations and ownership changes. */
public record TaskHandle(String taskId) {
    public TaskHandle {
        Objects.requireNonNull(taskId, "taskId");
        if (taskId.isBlank()) {
            throw new IllegalArgumentException("taskId must not be blank");
        }
    }
}
