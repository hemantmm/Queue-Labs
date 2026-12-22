package core.failures;

import core.model.Claim;
import core.model.ScenarioRun;
import core.model.TaskHandle;

import java.util.Objects;

/**
 * Resolve the target by run, task and ownership ID. A later grant to the same
 * worker on the same attempt is a different target.
 */
public record FailureTarget(ScenarioRun run, TaskHandle task, String ownershipId) {
    public FailureTarget {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(ownershipId, "ownershipId");
        if (ownershipId.isBlank()) {
            throw new IllegalArgumentException("ownershipId must not be blank");
        }
    }

    public FailureTarget(ScenarioRun run, Claim claim) {
        this(run, Objects.requireNonNull(claim, "claim").task(), claim.ownershipId());
    }
}
