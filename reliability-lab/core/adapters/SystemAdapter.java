package core.adapters;

import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.OperationResult;
import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Duration;
import java.util.List;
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
 * Implement the operations advertised by capabilities(). The default methods signal
 * unsupported operations explicitly. Scenario IDs must be nonblank and arguments non-null.
 */
public interface SystemAdapter {
    AdapterCapabilities capabilities();

    /**
     * Submit the scenario's configured work and associate its execution with the supplied
     * framework handle. Report an indeterminate outcome if acceptance cannot be confirmed.
     */
    default OperationResult submitTask(String scenarioId, TaskHandle task) {
        throw new UnsupportedOperationException(TASK_SUBMISSION.name());
    }

    /** Return the observed state and stored data for this task. */
    default TaskSnapshot observeTask(TaskHandle task) {
        throw new UnsupportedOperationException(TASK_OBSERVATION.name());
    }

    /**
     * Wait up to a positive timeout for an active claim. Empty means the wait expired.
     * A new grant needs a distinct ownership ID even when worker and attempt are reused.
     */
    default Optional<Claim> awaitClaim(TaskHandle task, Duration timeout) throws InterruptedException {
        throw new UnsupportedOperationException(CLAIM_OBSERVATION.name());
    }

    /** Return an immutable snapshot of scenario evidence in recording order with stable event IDs. */
    default List<ReliabilityEvent> eventsForScenario(String scenarioId) {
        throw new UnsupportedOperationException(EVIDENCE_COLLECTION.name());
    }
}
