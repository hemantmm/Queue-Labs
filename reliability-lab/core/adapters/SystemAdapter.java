package core.adapters;

import core.adapters.AdapterCapabilities.Capability;
import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.OperationResult;
import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import static core.adapters.AdapterCapabilities.Capability.CLAIM_OBSERVATION;
import static core.adapters.AdapterCapabilities.Capability.EVIDENCE_COLLECTION;
import static core.adapters.AdapterCapabilities.Capability.TASK_OBSERVATION;
import static core.adapters.AdapterCapabilities.Capability.TASK_SUBMISSION;

/**
 * Boundary between a scenario and an execution system. Adapters keep native identifiers
 * private and translate states, ownership grants and attempt numbers into core models.
 * Each task handle identifies one execution for the lifetime of this adapter.
 *
 * Adapters must override every operation they advertise. A valid call to an inherited
 * default throws IllegalStateException for an advertised operation and
 * UnsupportedOperationException for an unadvertised operation.
 *
 * Overrides must apply the same argument checks before checking support or contacting
 * the target. Null arguments cause NullPointerException. Blank scenario IDs and
 * nonpositive timeouts cause IllegalArgumentException.
 */
public interface SystemAdapter {
    AdapterCapabilities capabilities();

    /**
     * Submit the scenario's configured work and associate its execution with the supplied
     * framework handle. Report an indeterminate outcome if acceptance cannot be confirmed.
     */
    default OperationResult submitTask(String scenarioId, TaskHandle task) {
        validateScenarioId(scenarioId);
        Objects.requireNonNull(task, "task");
        throw missingOperation(TASK_SUBMISSION);
    }

    /** Return the observed state and stored data for this task. */
    default TaskSnapshot observeTask(TaskHandle task) {
        Objects.requireNonNull(task, "task");
        throw missingOperation(TASK_OBSERVATION);
    }

    /**
     * Wait up to a positive timeout for an active claim. Empty means the wait expired.
     * A new grant needs a distinct ownership ID even when worker and attempt are reused.
     */
    default Optional<Claim> awaitClaim(TaskHandle task, Duration timeout) throws InterruptedException {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(timeout, "timeout");
        if (!timeout.isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        throw missingOperation(CLAIM_OBSERVATION);
    }

    /** Return an immutable snapshot of scenario evidence in recording order with stable event IDs. */
    default List<ReliabilityEvent> eventsForScenario(String scenarioId) {
        validateScenarioId(scenarioId);
        throw missingOperation(EVIDENCE_COLLECTION);
    }

    private static void validateScenarioId(String scenarioId) {
        Objects.requireNonNull(scenarioId, "scenarioId");
        if (scenarioId.isBlank()) {
            throw new IllegalArgumentException("scenarioId must not be blank");
        }
    }

    private RuntimeException missingOperation(Capability capability) {
        if (capabilities().supports(capability)) {
            return new IllegalStateException("Adapter advertises " + capability + " but inherits its default operation");
        }
        return new UnsupportedOperationException(capability.name());
    }
}
