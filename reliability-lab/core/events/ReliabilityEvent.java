package core.events;

import core.model.Claim;
import core.model.CompletionRequest;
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
 * For a dependency declaration, the event task is the downstream task.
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
        Optional<TaskDependency> dependency) {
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
                case COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED -> {
                    TaskHandle requestedTask = completionRequest.get().proposedResult().task();
                    if (task.isPresent() && !task.get().equals(requestedTask)) {
                        throw new IllegalArgumentException("completionRequest must belong to the event task");
                    }
                    task = Optional.of(requestedTask);
                }
                default -> throw new IllegalArgumentException("A completion request requires a completion event");
            }
        }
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
