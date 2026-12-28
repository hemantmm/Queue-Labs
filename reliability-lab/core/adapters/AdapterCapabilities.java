package core.adapters;

import java.util.Objects;
import java.util.Set;

/**
 * Independent declarations of available operations and reliability tests.
 * Each advertised operation requires the corresponding SystemAdapter implementation.
 * Test capabilities describe what can be exercised and observed through any mechanism.
 */
public record AdapterCapabilities(Set<Capability> supported) {
    public enum Capability {
        /** Requires {@link SystemAdapter#submitTask}. */
        TASK_SUBMISSION,
        /** Allow overlapping submission calls for the same run and logical task. */
        CONCURRENT_SUBMISSION,
        /** Requires {@link SystemAdapter#observeTask}. */
        TASK_OBSERVATION,
        /** Requires {@link SystemAdapter#awaitClaim}. */
        CLAIM_OBSERVATION,
        /** Requires {@link SystemAdapter#eventsForRun}. */
        EVIDENCE_COLLECTION,
        /** Confirm expiry of a specific grant through {@link SystemAdapter#awaitLeaseExpiry}. */
        LEASE_EXPIRY,
        /** Deliver a caller-specified completion through {@link SystemAdapter#submitCompletion}. */
        COMPLETION_SUBMISSION,
        /** Deliver a grant-scoped cancellation through {@link SystemAdapter#submitCancellation}. */
        CANCELLATION_SUBMISSION,
        /** Deliver one explicit probe through {@link SystemAdapter#submitHeartbeat}. */
        HEARTBEAT_SUBMISSION,
        /**
         * Support overlapping heartbeat calls on one grant, including identical request IDs.
         * Report each confirmed delivery's receipt and decision separately, retaining the
         * same event IDs when those observations are read again.
         */
        CONCURRENT_HEARTBEAT,
        /**
         * Coordinate submitHeartbeat and awaitLeaseExpiry against one target expiry
         * check. Report its start and finish in target order alongside heartbeat
         * evidence. Neither a local timer nor starting two calls establishes overlap.
         */
        HEARTBEAT_EXPIRY_RACE,
        /** Overlap submitHeartbeat with attemptReassignment and report both operations in target order. */
        HEARTBEAT_REASSIGNMENT_RACE,
        /** Overlap submitCompletion with attemptReassignment and report both operations in target order. */
        COMPLETION_REASSIGNMENT_RACE,
        /** Overlap submitCancellation with attemptReassignment and report both operations in target order. */
        CANCELLATION_REASSIGNMENT_RACE,
        /** Overlap two independently identified reassignment attempts against one active lease. */
        CONCURRENT_REASSIGNMENT,
        /** Deliver one reassignment request twice with independently identified target observations. */
        REASSIGNMENT_REPLAY,
        /** Submit a previously active lease after expiry and observe the target's decision. */
        STALE_REASSIGNMENT,
        /** Overlap attemptReassignment and checkLeaseExpiry against the same lease revision. */
        REASSIGNMENT_EXPIRY_RACE,

        /** Exercise stale completions and observe receipt and disposition. */
        OWNERSHIP_FENCING,
        /** Exercise stale heartbeats and observe receipt and lease refresh decisions. */
        HEARTBEAT,
        /** Compare stored task data before and after a stale completion. */
        STALE_RESULT_OVERWRITE,
        ABANDONED_TASK_RECOVERY,
        /** Exercise overlapping terminal requests against one execution. */
        CONCURRENT_COMPLETION,
        RETRY_BUDGETS,
        TASK_DEPENDENCIES
    }

    public AdapterCapabilities {
        supported = Set.copyOf(supported);
    }

    /** Each capability is independent. Omitted capabilities are unsupported. */
    public boolean supports(Capability capability) {
        return supported.contains(Objects.requireNonNull(capability, "capability"));
    }
}
