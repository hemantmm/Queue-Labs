package core.model;

import java.util.Objects;

/**
 * A single ownership grant for a task. The caller supplies an opaque ownership ID
 * that is unique for each grant of that task and stays stable across observations
 * of the same grant. A new grant needs a distinct ID even when the worker and
 * attempt are reused. The attempt may be zero-based.
 */
public record Claim(TaskHandle task, String ownershipId, String workerId, int attempt) {
    public Claim {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(ownershipId, "ownershipId");
        Objects.requireNonNull(workerId, "workerId");
        if (ownershipId.isBlank()) {
            throw new IllegalArgumentException("ownershipId must not be blank");
        }
        if (workerId.isBlank()) {
            throw new IllegalArgumentException("workerId must not be blank");
        }
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must be nonnegative");
        }
    }
}
