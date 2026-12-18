package core.events;

import core.model.Claim;
import core.model.TaskHandle;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * An observation made during a reliability scenario. A claim supplies the task
 * handle when omitted, and an explicitly supplied handle must match the claim's task.
 */
public record ReliabilityEvent(
        UUID eventId,
        String scenarioId,
        EventType type,
        Instant timestamp,
        Optional<TaskHandle> task,
        Optional<Claim> claim,
        String detail) {
    public ReliabilityEvent {
        Objects.requireNonNull(eventId, "eventId");
        Objects.requireNonNull(scenarioId, "scenarioId");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(timestamp, "timestamp");
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(claim, "claim");
        Objects.requireNonNull(detail, "detail");
        if (scenarioId.isBlank()) {
            throw new IllegalArgumentException("scenarioId must not be blank");
        }
        if (detail.isBlank()) {
            throw new IllegalArgumentException("detail must not be blank");
        }
        if (claim.isPresent()) {
            TaskHandle claimedTask = claim.get().task();
            if (task.isPresent() && !task.get().equals(claimedTask)) {
                throw new IllegalArgumentException("claim must belong to the event task");
            }
            task = Optional.of(claimedTask);
        }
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
}
