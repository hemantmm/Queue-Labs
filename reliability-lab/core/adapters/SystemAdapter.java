package core.adapters;

import core.adapters.AdapterCapabilities.Capability;
import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.OperationResult;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.StringJoiner;
import java.util.UUID;

import static core.adapters.AdapterCapabilities.Capability.CANCELLATION_REASSIGNMENT_RACE;
import static core.adapters.AdapterCapabilities.Capability.CANCELLATION_SUBMISSION;
import static core.adapters.AdapterCapabilities.Capability.CLAIM_OBSERVATION;
import static core.adapters.AdapterCapabilities.Capability.COMPLETION_REASSIGNMENT_RACE;
import static core.adapters.AdapterCapabilities.Capability.COMPLETION_SUBMISSION;
import static core.adapters.AdapterCapabilities.Capability.CONCURRENT_REASSIGNMENT;
import static core.adapters.AdapterCapabilities.Capability.EVIDENCE_COLLECTION;
import static core.adapters.AdapterCapabilities.Capability.HEARTBEAT_REASSIGNMENT_RACE;
import static core.adapters.AdapterCapabilities.Capability.HEARTBEAT_SUBMISSION;
import static core.adapters.AdapterCapabilities.Capability.LEASE_EXPIRY;
import static core.adapters.AdapterCapabilities.Capability.REASSIGNMENT_EXPIRY_RACE;
import static core.adapters.AdapterCapabilities.Capability.REASSIGNMENT_REPLAY;
import static core.adapters.AdapterCapabilities.Capability.STALE_REASSIGNMENT;
import static core.adapters.AdapterCapabilities.Capability.TASK_OBSERVATION;
import static core.adapters.AdapterCapabilities.Capability.TASK_SUBMISSION;

/**
 * Boundary between a scenario and an execution system. Adapters keep native identifiers
 * private and translate states, ownership grants and attempt numbers into core models.
 * A task is identified by the pair (run, task). Concurrent runs may reuse the
 * same handle. All observations must be resolved within the supplied run.
 *
 * Adapters must override every operation they advertise. A valid call to an inherited
 * default throws IllegalStateException for an advertised operation and
 * UnsupportedOperationException for an unadvertised operation.
 *
 * Overrides must apply the same argument checks before checking support or contacting
 * the target. Null arguments cause NullPointerException. Nonpositive timeouts
 * cause IllegalArgumentException.
 */
public interface SystemAdapter {
    AdapterCapabilities capabilities();

    /**
     * Associate the supplied run and task handle with the target work at submission.
     * Preserve this association for later observations, even for concurrent executions.
     * Report an indeterminate outcome if acceptance cannot be confirmed.
     */
    default OperationResult submitTask(ScenarioRun run, TaskHandle task) {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(task, "task");
        throw missingOperation(TASK_SUBMISSION);
    }

    /**
     * The submission ID identifies the lab's TASK_SUBMITTED observation for one call.
     * Use it only for tracing. Keep the target's logical key and payload unchanged.
     * When independently confirmed, publish a ReliabilityEvent.TaskExecution for each
     * logical execution resolved by this call, including cached resolutions. Never
     * derive an execution ID from the task handle, ownership grant or response status.
     * Adapters without that visibility can still report the disposition.
     */
    default OperationResult submitTask(ScenarioRun run, TaskHandle task, UUID submissionId)
            throws InterruptedException {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(submissionId, "submissionId");
        return submitTask(run, task);
    }

    /**
     * Return the observed state and stored data for this task in the supplied run.
     * Include a lease only when independently read from the target. A running task
     * or a heartbeat response alone cannot establish the current lease revision.
     */
    default TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(task, "task");
        throw missingOperation(TASK_OBSERVATION);
    }

    /**
     * Wait up to a positive timeout for an active claim on this run's task.
     * A claim in another run cannot satisfy the wait. Empty means the wait expired.
     * A new grant needs a distinct ownership ID even when worker and attempt are reused.
     */
    default Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) throws InterruptedException {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(task, "task");
        validateTimeout(timeout);
        throw missingOperation(CLAIM_OBSERVATION);
    }

    /**
     * Wait for target confirmation that this exact grant expired. Return false if
     * unconfirmed by the timeout. Elapsed time alone cannot establish expiry.
     */
    default boolean awaitLeaseExpiry(ScenarioRun run, Claim claim, Duration timeout) throws InterruptedException {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(claim, "claim");
        validateTimeout(timeout);
        throw missingOperation(LEASE_EXPIRY);
    }

    /**
     * Initiate one target expiry check of this exact revision, allowing a concurrent
     * reassignment. Honor interruption and the positive timeout. Publish the check's
     * actual start and finish in target order via ReliabilityEvent.expiryCheck,
     * with the supplied check ID and original grant. At start observe the active
     * revision. At expiry observe its invalidation before any recovery. Report
     * NO_EFFECT if this check merely observed a release by another operation.
     * A timeout or method return alone establishes no outcome.
     */
    default void checkLeaseExpiry(ScenarioRun run, TaskSnapshot.Lease lease, UUID checkId,
                                  Duration timeout) throws InterruptedException {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(lease, "lease");
        Objects.requireNonNull(checkId, "checkId");
        validateTimeout(timeout);
        if (lease.status() != TaskSnapshot.Lease.Status.ACTIVE) {
            throw new IllegalArgumentException("Expiry check requires an initially active lease");
        }
        throw missingOperation(REASSIGNMENT_EXPIRY_RACE);
    }

    /**
     * Deliver one explicit heartbeat under this grant, even after expiry, without
     * restarting automatic heartbeats. Wait up to timeout for processing. Publish
     * HEARTBEAT_RECEIVED and HEARTBEAT_ACCEPTED or HEARTBEAT_REJECTED only when
     * confirmed, using ReliabilityEvent.heartbeat with the exact run, grant and
     * request ID. Acceptance means a lease renewal. Return alone establishes no outcome.
     */
    default void submitHeartbeat(ScenarioRun run, Claim claim, UUID requestId, Duration timeout)
            throws InterruptedException {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(claim, "claim");
        Objects.requireNonNull(requestId, "requestId");
        validateTimeout(timeout);
        throw missingOperation(HEARTBEAT_SUBMISSION);
    }

    /**
     * Exercise one target reassignment attempt against an initially active lease revision.
     * For STALE_REASSIGNMENT submit that original revision even after expiry. Report
     * the request UUID and original grant on both target boundaries, with the current
     * stored state. Report NO_EFFECT for rejection or confirmed absence of change,
     * TRANSFERRED for an actual transfer and UNKNOWN for an unresolved outcome.
     * A correlated OWNERSHIP_REVOKED identifies the revoked grant and the request
     * that revoked it. Use no delivery ID for this single probe.
     *
     * For CONCURRENT_REASSIGNMENT and REASSIGNMENT_EXPIRY_RACE the UUID identifies
     * this attempt. Allow overlap with the other attempt or expiry check.
     * Use ReliabilityEvent.reassignment with the
     * supplied ID and original grant on each target start and finish. Report only
     * the grant actually established by that call as its effect. A rejected call
     * may observe the winner's grant in its snapshot. Report UNKNOWN if attribution
     * is unavailable. Correlate a separate revocation with the releasing attempt.
     *
     * For races with submitHeartbeat, submitCompletion or submitCancellation the UUID identifies the competing
     * request. Report REASSIGNMENT_STARTED and REASSIGNMENT_FINISHED in target order
     * with the original grant on both. Use ReliabilityEvent.heartbeat for a heartbeat
     * or ReliabilityEvent.completion with the exact competing CompletionRequest for
     * completion or cancellation. For cancellation retain its CANCELLED proposal on
     * both boundaries, even if ownership transfers and cancellation is rejected.
     * Observe the original active lease at start and the resulting task state at finish.
     * Confirm transfer by observing the original lease invalidated at finish or reporting
     * OWNERSHIP_REVOKED inside the attempt when release is attributable to it.
     * Honor interruption and the timeout. Returning alone proves no transfer.
     */
    default void attemptReassignment(ScenarioRun run, TaskSnapshot.Lease lease, UUID requestId,
                                     Duration timeout) throws InterruptedException {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(lease, "lease");
        Objects.requireNonNull(requestId, "requestId");
        validateTimeout(timeout);
        if (lease.status() != TaskSnapshot.Lease.Status.ACTIVE) {
            throw new IllegalArgumentException("Reassignment requires an initially active lease");
        }
        throw missingOperation(HEARTBEAT_REASSIGNMENT_RACE, COMPLETION_REASSIGNMENT_RACE,
                CANCELLATION_REASSIGNMENT_RACE, CONCURRENT_REASSIGNMENT, STALE_REASSIGNMENT, REASSIGNMENT_EXPIRY_RACE);
    }

    /**
     * Deliver the same original lease and logical request again, even after transfer.
     * The delivery ID is for tracing only. Keep the request ID as the target's
     * idempotency key. Report both IDs and the original claim on each target start,
     * optional revocation and finish. Snapshots show the actual owner at each boundary.
     * Confirm release of the previous grant by revocation or its invalidated lease.
     * A confirmed cached reply with no new transfer has NO_EFFECT. Report UNKNOWN
     * if the effect cannot be attributed. Honor the timeout and interruption.
     */
    default void attemptReassignment(ScenarioRun run, TaskSnapshot.Lease original, UUID requestId,
                                     UUID deliveryId, Duration timeout) throws InterruptedException {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(original, "original");
        Objects.requireNonNull(requestId, "requestId");
        Objects.requireNonNull(deliveryId, "deliveryId");
        if (requestId.equals(deliveryId)) {
            throw new IllegalArgumentException("Delivery and logical request IDs must differ");
        }
        validateTimeout(timeout);
        if (original.status() != TaskSnapshot.Lease.Status.ACTIVE) {
            throw new IllegalArgumentException("Reassignment requires an initially active lease");
        }
        throw missingOperation(REASSIGNMENT_REPLAY);
    }

    /**
     * Send the request using the supplied grant, even if superseded. Wait up to the
     * timeout for processing. Publish confirmed receipts and outcomes with the same
     * claim and request through eventsForRun. Returning implies no receipt or verdict.
     */
    default void submitCompletion(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout)
            throws InterruptedException {
        validateRequest(run, claim, request, timeout);
        throw missingOperation(COMPLETION_SUBMISSION);
    }

    /**
     * Request cancellation of the execution identified by this grant, even if superseded.
     * Use the target's cancellation mechanism. The request describes the expected CANCELLED
     * result. Publish COMPLETION_RECEIVED and COMPLETION_ACCEPTED or COMPLETION_REJECTED
     * through eventsForRun with this exact request and grant when confirmed. Acceptance
     * means the target chose cancellation as the terminal result. Acknowledging delivery
     * alone establishes only receipt. Wait up to the timeout for processing.
     */
    default void submitCancellation(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout)
            throws InterruptedException {
        validateRequest(run, claim, request, timeout);
        TaskSnapshot proposal = request.proposedResult();
        if (proposal.state() != TaskState.CANCELLED || proposal.activeClaim().isPresent()) {
            throw new IllegalArgumentException("Cancellation requires a CANCELLED result without an active owner");
        }
        throw missingOperation(CANCELLATION_SUBMISSION);
    }

    private static void validateRequest(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout) {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(claim, "claim");
        Objects.requireNonNull(request, "request");
        if (!claim.task().equals(request.proposedResult().task())) {
            throw new IllegalArgumentException("Completion must target the claimed task");
        }
        validateTimeout(timeout);
    }

    private static void validateTimeout(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (!timeout.isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
    }

    /**
     * Return an immutable snapshot of this run's observations in recording order with stable
     * event IDs. Include only events independently attributable to the supplied run.
     * Never stamp a historical observation with the run ID from the query.
     */
    default List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
        Objects.requireNonNull(run, "run");
        throw missingOperation(EVIDENCE_COLLECTION);
    }

    private RuntimeException missingOperation(Capability... operations) {
        var declared = capabilities();
        var alternatives = new StringJoiner(" or ");
        for (var capability : operations) {
            if (declared.supports(capability)) {
                return new IllegalStateException("Adapter advertises " + capability + " but inherits its default operation");
            }
            alternatives.add(capability.name());
        }
        return new UnsupportedOperationException(alternatives.toString());
    }
}
