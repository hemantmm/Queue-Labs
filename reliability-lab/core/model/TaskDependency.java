package core.model;

import java.util.Objects;

/**
 * One required success dependency. The count includes every distinct prerequisite
 * configured for the downstream task, including this one.
 */
public record TaskDependency(TaskHandle downstream, TaskHandle prerequisite, int prerequisiteCount) {
    public TaskDependency {
        Objects.requireNonNull(downstream, "downstream");
        Objects.requireNonNull(prerequisite, "prerequisite");
        if (downstream.equals(prerequisite)) {
            throw new IllegalArgumentException("A task cannot depend on itself");
        }
        if (prerequisiteCount < 1) {
            throw new IllegalArgumentException("prerequisiteCount must be positive");
        }
    }
}
