package core.events;

import core.model.Claim;
import core.model.CompletionRequest;
import core.model.OperationResult;
import core.model.ScenarioRun;
import core.model.TaskDependency;
import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * An observation made during a reliability scenario. A claim or snapshot supplies
 * an omitted task handle. All supplied task references must agree.
 * A snapshot on a completion receipt records the stored task data before handling
 * the request. A snapshot on a completion outcome records the stored data after
 * handling that request, as evidence separate from the reported outcome.
 * The optional completion request links these observations to the submitted proposal.
 * On reassignment boundaries it identifies the competing completion, without implying receipt.
 * For a dependency declaration, the event task is the downstream task.
 * Use the ScenarioRun factories at observation time. Scenario-only observations remain
 * usable in standalone histories and cannot be attributed to any execution.
 */
public record ReliabilityEvent(
        UUID eventId,
        String scenarioId,
        EventType type,
        Instant timestamp,
        Optional<TaskHandle> task,
        Optional<Claim> claim,
        String detail,
        Optional<TaskSnapshot> taskSnapshot,
        Optional<CompletionRequest> completionRequest,
        Optional<TaskDependency> dependency,
        Optional<UUID> executionId,
        Optional<SubmissionEvidence> submission,
        Optional<UUID> heartbeatRequestId,
        Optional<Reassignment> reassignment,
        Optional<ExpiryCheck> expiryCheck) {
    /** Effect of this check, separate from the lease state visible at finish. */
    public record ExpiryCheck(UUID checkId, Effect effect) {
        public enum Effect {
            UNKNOWN, NO_EFFECT, EXPIRED,
            /** This check expired the lease and the target confirmed eligibility for recovery. */
            EXPIRED_RECOVERABLE
        }

        public ExpiryCheck {
            Objects.requireNonNull(checkId, "checkId");
            Objects.requireNonNull(effect, "effect");
        }
    }

    /** A finish reports this attempt's effect independently of the owner visible in its snapshot. */
    public record Reassignment(UUID requestId, Effect effect, Optional<Claim> replacement, Optional<UUID> deliveryId) {
        public enum Effect { UNKNOWN, NO_EFFECT, TRANSFERRED }

        public Reassignment(UUID requestId, Effect effect, Optional<Claim> replacement) {
            this(requestId, effect, replacement, Optional.empty());
        }

        public Reassignment {
            Objects.requireNonNull(requestId, "requestId");
            if (Objects.requireNonNull(deliveryId, "deliveryId").filter(requestId::equals).isPresent()) {
                throw new IllegalArgumentException("Delivery and logical request IDs must differ");
            }
            Objects.requireNonNull(effect, "effect");
            Objects.requireNonNull(replacement, "replacement");
            if ((effect == Effect.TRANSFERRED) != replacement.isPresent()) {
                throw new IllegalArgumentException("Only a confirmed transfer identifies a replacement grant");
            }
        }

        public static Reassignment pending(UUID requestId) {
            return new Reassignment(requestId, Effect.UNKNOWN, Optional.empty());
        }

        public static Reassignment pending(UUID requestId, UUID deliveryId) {
            return new Reassignment(requestId, Effect.UNKNOWN, Optional.empty(), Optional.of(deliveryId));
        }
    }

    /** References the TASK_SUBMITTED event for this call within the same run and task. */
    public sealed interface SubmissionEvidence permits SubmissionResult, TaskExecution {
        UUID submissionId();
    }

    public record SubmissionResult(UUID submissionId, OperationResult result) implements SubmissionEvidence {
        public SubmissionResult {
            Objects.requireNonNull(submissionId, "submissionId");
            Objects.requireNonNull(result, "result");
        }
    }

    /** Opaque target identity, stable across retries, grant changes and repeated observations. */
    public record TaskExecution(UUID submissionId, String taskExecutionId) implements SubmissionEvidence {
        public TaskExecution {
            Objects.requireNonNull(submissionId, "submissionId");
            if (Objects.requireNonNull(taskExecutionId, "taskExecutionId").isBlank()) {
                throw new IllegalArgumentException("taskExecutionId must not be blank");
            }
        }
    }

    public ReliabilityEvent {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(scenarioId, "scenarioId");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(timestamp, "timestamp");
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(claim, "claim");
        Objects.requireNonNull(detail, "detail");
        Objects.requireNonNull(taskSnapshot, "taskSnapshot");
        Objects.requireNonNull(completionRequest, "completionRequest");
        Objects.requireNonNull(dependency, "dependency");
        Objects.requireNonNull(executionId, "executionId");
        Objects.requireNonNull(submission, "submission");
        Objects.requireNonNull(heartbeatRequestId, "heartbeatRequestId");
        Objects.requireNonNull(reassignment, "reassignment");
        Objects.requireNonNull(expiryCheck, "expiryCheck");
        if (type == EventType.LEASE_EXPIRY_CHECK_SUBMITTED && expiryCheck.isEmpty()) {
            throw new IllegalArgumentException("Expiry submission requires a check ID");
        }
        if (expiryCheck.isPresent()) {
            if (executionId.isEmpty() || claim.isEmpty()) {
                throw new IllegalArgumentException("Expiry check requires a run and original grant");
            }
            switch (type) {
                case LEASE_EXPIRY_CHECK_SUBMITTED, LEASE_EXPIRY_CHECK_STARTED -> {
                    if (expiryCheck.get().effect() != ExpiryCheck.Effect.UNKNOWN) {
                        throw new IllegalArgumentException("Only a finish can report the expiry effect");
                    }
                }
                case LEASE_EXPIRY_CHECK_FINISHED -> { }
                default -> throw new IllegalArgumentException("Unexpected expiry evidence for " + type);
            }
        }
        if (type == EventType.REASSIGNMENT_SUBMITTED && reassignment.isEmpty()) {
            throw new IllegalArgumentException("Reassignment submission requires a request ID");
        }
        if (reassignment.isPresent()) {
            var attempt = reassignment.get();
            if (executionId.isEmpty() || claim.isEmpty() || heartbeatRequestId.isPresent() || completionRequest.isPresent()) {
                throw new IllegalArgumentException("Reassignment requires a run, original grant and one request");
            }
            switch (type) {
                case REASSIGNMENT_SUBMITTED, REASSIGNMENT_STARTED, OWNERSHIP_REVOKED -> {
                    if (attempt.effect() != Reassignment.Effect.UNKNOWN) {
                        throw new IllegalArgumentException("Only a reassignment finish can report the effect");
                    }
                }
                case REASSIGNMENT_FINISHED -> {
                    if (attempt.replacement().isPresent() && !attempt.replacement().get().task().equals(claim.get().task())) {
                        throw new IllegalArgumentException("Replacement grant must belong to the original task");
                    }
                }
                default -> throw new IllegalArgumentException("Unexpected reassignment evidence for " + type);
            }
        }
        if (heartbeatRequestId.isPresent()) {
            if (claim.isEmpty() || executionId.isEmpty()) {
                throw new IllegalArgumentException("Correlated heartbeats require a run and grant");
            }
            switch (type) {
                case HEARTBEAT_SUBMITTED, HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED, HEARTBEAT_REJECTED,
                     REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED -> { }
                default -> throw new IllegalArgumentException("Event cannot carry a heartbeat request ID");
            }
        }
        if ((type == EventType.TASK_SUBMISSION_RESULT) != (submission.orElse(null) instanceof SubmissionResult)
                || (type == EventType.TASK_EXECUTION_OBSERVED) != (submission.orElse(null) instanceof TaskExecution)) {
            throw new IllegalArgumentException("Submission evidence must match its event type");
        }
        if (submission.isPresent() && (task.isEmpty() || executionId.isEmpty())) {
            throw new IllegalArgumentException("Submission evidence requires a task and run");
        }
        if (scenarioId.isBlank()) {
            throw new IllegalArgumentException("scenarioId must not be blank");
        }
        if (detail.isBlank()) {
            throw new IllegalArgumentException("detail must not be blank");
        }
        if ((type == EventType.DEPENDENCY_DECLARED) != dependency.isPresent()) {
            throw new IllegalArgumentException("Dependency declarations require a dependency and only they can carry one");
        }
        if (dependency.isPresent()) {
            TaskHandle downstream = dependency.get().downstream();
            if (task.isPresent() && !task.get().equals(downstream)) {
                throw new IllegalArgumentException("The event task must be the downstream task");
            }
            task = Optional.of(downstream);
        }
        if (claim.isPresent()) {
            TaskHandle claimedTask = claim.get().task();
            if (task.isPresent() && !task.get().equals(claimedTask)) {
                throw new IllegalArgumentException("claim must belong to the event task");
            }
            task = Optional.of(claimedTask);
        }
        if (taskSnapshot.isPresent()) {
            TaskHandle observedTask = taskSnapshot.get().task();
            if (task.isPresent() && !task.get().equals(observedTask)) {
                throw new IllegalArgumentException("taskSnapshot must belong to the event task");
            }
            task = Optional.of(observedTask);
        }
        if (type == EventType.TASK_SNAPSHOT_OBSERVED && taskSnapshot.isEmpty()) {
            throw new IllegalArgumentException("A task observation requires a snapshot");
        }
        if (completionRequest.isPresent()) {
            switch (type) {
                case COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED -> { }
                case REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED -> {
                    if (executionId.isEmpty() || claim.isEmpty() || heartbeatRequestId.isPresent()) {
                        throw new IllegalArgumentException("A completion race requires a run, grant and one request");
                    }
                }
                default -> throw new IllegalArgumentException("Unexpected completion request for " + type);
            }
            TaskHandle requestedTask = completionRequest.get().proposedResult().task();
            if (task.isPresent() && !task.get().equals(requestedTask)) {
                throw new IllegalArgumentException("completionRequest must belong to the event task");
            }
            task = Optional.of(requestedTask);
        }
    }

    public boolean belongsTo(ScenarioRun run) {
        Objects.requireNonNull(run, "run");
        return scenarioId.equals(run.scenarioId()) && run.executionId().equals(executionId.orElse(null));
    }

    public ReliabilityEvent(UUID eventId, String scenarioId, EventType type, Instant timestamp,
                            Optional<TaskHandle> task, Optional<Claim> claim, String detail,
                            Optional<TaskSnapshot> taskSnapshot, Optional<CompletionRequest> completionRequest,
                            Optional<TaskDependency> dependency, Optional<UUID> executionId,
                            Optional<SubmissionEvidence> submission, Optional<UUID> heartbeatRequestId,
                            Optional<Reassignment> reassignment) {
        this(eventId, scenarioId, type, timestamp, task, claim, detail, taskSnapshot, completionRequest,
                dependency, executionId, submission, heartbeatRequestId, reassignment, Optional.empty());
    }

    public static ReliabilityEvent expiryCheck(ScenarioRun run, EventType type, Instant timestamp, Claim original,
                                               ExpiryCheck check, Optional<TaskSnapshot> snapshot, String detail) {
        return new ReliabilityEvent(UUID.randomUUID(), run.scenarioId(), type, timestamp, Optional.empty(),
                Optional.of(original), detail, snapshot, Optional.empty(), Optional.empty(), Optional.of(run.executionId()),
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.of(check));
    }

    /** Retain the original constructor for heartbeat and terminal-operation races. */
    public ReliabilityEvent(UUID eventId, String scenarioId, EventType type, Instant timestamp,
                            Optional<TaskHandle> task, Optional<Claim> claim, String detail,
                            Optional<TaskSnapshot> taskSnapshot, Optional<CompletionRequest> completionRequest,
                            Optional<TaskDependency> dependency, Optional<UUID> executionId,
                            Optional<SubmissionEvidence> submission, Optional<UUID> heartbeatRequestId) {
        this(eventId, scenarioId, type, timestamp, task, claim, detail, taskSnapshot, completionRequest,
                dependency, executionId, submission, heartbeatRequestId, Optional.empty());
    }

    public static ReliabilityEvent reassignment(ScenarioRun run, EventType type, Instant timestamp, Claim original,
                                                Reassignment attempt, Optional<TaskSnapshot> snapshot, String detail) {
        return new ReliabilityEvent(UUID.randomUUID(), run.scenarioId(), type, timestamp, Optional.empty(),
                Optional.of(original), detail, snapshot, Optional.empty(), Optional.empty(),
                Optional.of(run.executionId()), Optional.empty(), Optional.empty(), Optional.of(attempt));
    }

    public ReliabilityEvent(UUID eventId, String scenarioId, EventType type, Instant timestamp,
                            Optional<TaskHandle> task, Optional<Claim> claim, String detail,
                            Optional<TaskSnapshot> taskSnapshot, Optional<CompletionRequest> completionRequest,
                            Optional<TaskDependency> dependency, Optional<UUID> executionId,
                            Optional<SubmissionEvidence> submission) {
        this(eventId, scenarioId, type, timestamp, task, claim, detail, taskSnapshot, completionRequest,
                dependency, executionId, submission, Optional.empty());
    }

    /**
     * Receipt snapshots precede processing. Decision snapshots show the resulting stored state.
     * Racing reassignment boundaries use the same heartbeat request ID and original grant.
     */
    public static ReliabilityEvent heartbeat(ScenarioRun run, EventType type, Instant timestamp, Claim claim,
                                             UUID requestId, Optional<TaskSnapshot> snapshot, String detail) {
        return new ReliabilityEvent(UUID.randomUUID(), run.scenarioId(), type, timestamp, Optional.empty(),
                Optional.of(claim), detail, snapshot, Optional.empty(), Optional.empty(),
                Optional.of(run.executionId()), Optional.empty(), Optional.of(requestId));
    }

    public ReliabilityEvent(UUID eventId, String scenarioId, EventType type, Instant timestamp,
                            Optional<TaskHandle> task, Optional<Claim> claim, String detail,
                            Optional<TaskSnapshot> taskSnapshot, Optional<CompletionRequest> completionRequest,
                            Optional<TaskDependency> dependency, Optional<UUID> executionId) {
        this(eventId, scenarioId, type, timestamp, task, claim, detail, taskSnapshot, completionRequest,
                dependency, executionId, Optional.empty());
    }

    public static ReliabilityEvent submission(ScenarioRun run, TaskHandle task, Instant timestamp,
                                               SubmissionEvidence evidence) {
        EventType type = switch (evidence) {
            case SubmissionResult result -> EventType.TASK_SUBMISSION_RESULT;
            case TaskExecution execution -> EventType.TASK_EXECUTION_OBSERVED;
        };
        return new ReliabilityEvent(UUID.randomUUID(), run.scenarioId(), type, timestamp, Optional.of(task),
                Optional.empty(), type.name(), Optional.empty(), Optional.empty(), Optional.empty(),
                Optional.of(run.executionId()), Optional.of(evidence));
    }

    public static ReliabilityEvent create(ScenarioRun run, EventType type, Instant timestamp,
                                          Optional<TaskHandle> task, Optional<Claim> claim, String detail) {
        return new ReliabilityEvent(UUID.randomUUID(), run.scenarioId(), type, timestamp, task, claim, detail,
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.of(run.executionId()));
    }

    public static ReliabilityEvent create(ScenarioRun run, EventType type, Instant timestamp,
                                          Optional<TaskHandle> task, Optional<Claim> claim, String detail,
                                          TaskSnapshot snapshot) {
        return new ReliabilityEvent(UUID.randomUUID(), run.scenarioId(), type, timestamp, task, claim, detail,
                Optional.of(snapshot), Optional.empty(), Optional.empty(), Optional.of(run.executionId()));
    }

    public static ReliabilityEvent completion(ScenarioRun run, EventType type, Instant timestamp, Claim claim,
                                              CompletionRequest request, Optional<TaskSnapshot> snapshot, String detail) {
        return new ReliabilityEvent(UUID.randomUUID(), run.scenarioId(), type, timestamp, Optional.empty(),
                Optional.of(claim), detail, snapshot, Optional.of(request), Optional.empty(), Optional.of(run.executionId()));
    }

    public static ReliabilityEvent dependencyDeclared(ScenarioRun run, Instant timestamp,
                                                       TaskDependency dependency, String detail) {
        return new ReliabilityEvent(UUID.randomUUID(), run.scenarioId(), EventType.DEPENDENCY_DECLARED, timestamp,
                Optional.of(dependency.downstream()), Optional.empty(), detail, Optional.empty(), Optional.empty(),
                Optional.of(dependency), Optional.of(run.executionId()));
    }

    public ReliabilityEvent(UUID eventId, String scenarioId, EventType type, Instant timestamp,
                            Optional<TaskHandle> task, Optional<Claim> claim, String detail,
                            Optional<TaskSnapshot> taskSnapshot, Optional<CompletionRequest> completionRequest,
                            Optional<TaskDependency> dependency) {
        this(eventId, scenarioId, type, timestamp, task, claim, detail, taskSnapshot, completionRequest,
                dependency, Optional.empty());
    }

    public ReliabilityEvent(UUID eventId, String scenarioId, EventType type, Instant timestamp,
                            Optional<TaskHandle> task, Optional<Claim> claim, String detail,
                            Optional<TaskSnapshot> taskSnapshot, Optional<CompletionRequest> completionRequest) {
        this(eventId, scenarioId, type, timestamp, task, claim, detail, taskSnapshot, completionRequest, Optional.empty());
    }

    public ReliabilityEvent(UUID eventId, String scenarioId, EventType type, Instant timestamp,
                            Optional<TaskHandle> task, Optional<Claim> claim, String detail,
                            Optional<TaskSnapshot> taskSnapshot) {
        this(eventId, scenarioId, type, timestamp, task, claim, detail, taskSnapshot, Optional.empty());
    }

    public ReliabilityEvent(UUID eventId, String scenarioId, EventType type, Instant timestamp,
                            Optional<TaskHandle> task, Optional<Claim> claim, String detail) {
        this(eventId, scenarioId, type, timestamp, task, claim, detail, Optional.empty());
    }

    /** Creates a new observation with a fresh event ID. */
    public static ReliabilityEvent create(
            String scenarioId,
            EventType type,
            Instant timestamp,
            Optional<TaskHandle> task,
            Optional<Claim> claim,
            String detail) {
        return new ReliabilityEvent(UUID.randomUUID(), scenarioId, type, timestamp, task, claim, detail);
    }

    /** Creates an observation with a fresh event ID and the task data observed at that point. */
    public static ReliabilityEvent create(
            String scenarioId,
            EventType type,
            Instant timestamp,
            Optional<TaskHandle> task,
            Optional<Claim> claim,
            String detail,
            TaskSnapshot taskSnapshot) {
        return new ReliabilityEvent(UUID.randomUUID(), scenarioId, type, timestamp, task, claim, detail,
                Optional.of(taskSnapshot));
    }

    /** Records a completion request stage, optionally accompanied by observed stored data. */
    public static ReliabilityEvent completion(String scenarioId, EventType type, Instant timestamp, Claim claim,
                                              CompletionRequest request, Optional<TaskSnapshot> snapshot, String detail) {
        return new ReliabilityEvent(UUID.randomUUID(), scenarioId, type, timestamp, Optional.empty(),
                Optional.of(claim), detail, snapshot, Optional.of(request));
    }

    /** Records one prerequisite configured for a downstream task in this scenario. */
    public static ReliabilityEvent dependencyDeclared(String scenarioId, Instant timestamp,
                                                       TaskDependency dependency, String detail) {
        return new ReliabilityEvent(UUID.randomUUID(), scenarioId, EventType.DEPENDENCY_DECLARED, timestamp,
                Optional.of(dependency.downstream()), Optional.empty(), detail, Optional.empty(), Optional.empty(),
                Optional.of(dependency));
    }
}
