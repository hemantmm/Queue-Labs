package core.invariants;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static core.events.EventType.CLAIM_ACQUIRED;
import static core.events.EventType.HEARTBEAT_RECEIVED;
import static core.events.EventType.OWNERSHIP_REVOKED;
import static core.events.EventType.TASK_COMPLETED;
import static core.events.EventType.TASK_REASSIGNED;
import static core.events.EventType.TASK_SUBMITTED;
import static core.events.EventType.TASK_UNAVAILABLE;
import static core.events.EventType.WORKER_FAILED;
import static core.invariants.InvariantStatus.FAIL;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.invariants.InvariantStatus.UNSUPPORTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AbandonedTaskRecoveryEvaluatorTest {
    private static final String SCENARIO = "abandoned-task-recovery";
    private static final Instant FAILURE_TIME = Instant.parse("2026-01-15T11:30:00Z");
    private static final Instant DEADLINE = FAILURE_TIME.plusSeconds(30);
    private static final TaskHandle TASK = new TaskHandle("task-1");
    private static final Claim ORIGINAL = new Claim(TASK, "grant-1", "worker-a", 0);
    private static final Claim REPLACEMENT = new Claim(TASK, "grant-2", "worker-b", 0);

    private final AbandonedTaskRecoveryEvaluator evaluator = new AbandonedTaskRecoveryEvaluator();

    @Test
    void passesWhenAnotherWorkerAcquiresTheAbandonedTaskUnderANewGrant() {
        ReliabilityEvent submitted = taskEvent(SCENARIO, TASK_SUBMITTED, TASK, FAILURE_TIME.minusSeconds(2));
        List<ReliabilityEvent> history = List.of(submitted, acquired(), failed(),
                event(OWNERSHIP_REVOKED, ORIGINAL, FAILURE_TIME.plusSeconds(1)),
                event(CLAIM_ACQUIRED, REPLACEMENT, FAILURE_TIME.plusSeconds(2)));

        InvariantResult result = evaluator.evaluate(history, DEADLINE, true);

        assertEquals("INV-004", result.invariant().invariantId());
        assertEquals(PASS, result.status());
        assertEquals(eventIds(history.subList(1, 5)), result.evidenceEventIds());
    }

    @Test
    void failsWhenTheTaskIsConfirmedUnavailableAfterTheDeadline() {
        ReliabilityEvent unavailable = taskEvent(SCENARIO, TASK_UNAVAILABLE, TASK, DEADLINE.plusSeconds(1));
        List<ReliabilityEvent> history = List.of(acquired(), failed(),
                event(OWNERSHIP_REVOKED, ORIGINAL, FAILURE_TIME.plusSeconds(1)), unavailable);

        InvariantResult result = evaluator.evaluate(history, DEADLINE, true);

        assertEquals(FAIL, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void retainsTheDeadlineViolationIfRecoveryIsObservedLater() {
        List<ReliabilityEvent> history = List.of(acquired(), failed(),
                taskEvent(SCENARIO, TASK_UNAVAILABLE, TASK, DEADLINE.plusSeconds(1)),
                event(CLAIM_ACQUIRED, REPLACEMENT, DEADLINE.plusSeconds(2)));

        InvariantResult result = evaluator.evaluate(history, DEADLINE, true);

        assertEquals(FAIL, result.status());
        assertEquals(eventIds(history.subList(0, 3)), result.evidenceEventIds());
    }

    @Test
    void laterAcquisitionProvesRecoveryWhenAvailabilityAtTheDeadlineWasUnobserved() {
        List<ReliabilityEvent> history = List.of(acquired(), failed(),
                event(CLAIM_ACQUIRED, REPLACEMENT, DEADLINE.plusSeconds(1)));

        assertEquals(PASS, evaluator.evaluate(history, DEADLINE, true).status());
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 0})
    void isInconclusiveWhenUnavailabilityIsObservedAtOrBeforeTheDeadline(long secondsFromDeadline) {
        List<ReliabilityEvent> history = List.of(acquired(), failed(),
                taskEvent(SCENARIO, TASK_UNAVAILABLE, TASK, DEADLINE.plusSeconds(secondsFromDeadline)));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, DEADLINE, true).status());
    }

    @Test
    void doesNotUseADeadlineThatPredatesTheWorkerFailure() {
        List<ReliabilityEvent> history = List.of(acquired(), failed(),
                taskEvent(SCENARIO, TASK_UNAVAILABLE, TASK, FAILURE_TIME.plusSeconds(1)));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, FAILURE_TIME.minusSeconds(1), true).status());
    }

    @Test
    void missingRecoveryObservationsStayInconclusiveAfterTheDeadline() {
        ReliabilityEvent acquired = acquired();
        ReliabilityEvent failure = failed();
        ReliabilityEvent revoked = event(OWNERSHIP_REVOKED, ORIGINAL, FAILURE_TIME.plusSeconds(1));
        List<ReliabilityEvent> history = List.of(acquired, failure, revoked,
                event(TASK_REASSIGNED, ORIGINAL, DEADLINE.plusSeconds(1)),
                event(HEARTBEAT_RECEIVED, ORIGINAL, DEADLINE.plusSeconds(2)));

        InvariantResult result = evaluator.evaluate(history, DEADLINE, true);

        assertEquals(INCONCLUSIVE, evaluator.evaluate(List.of(acquired, failure), DEADLINE, true).status());
        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(eventIds(List.of(acquired, failure, revoked)), result.evidenceEventIds());
    }

    @Test
    void requiresWorkerFailureToIdentifyTheActiveGrant() {
        ReliabilityEvent unattributedFailure = ReliabilityEvent.create(SCENARIO, WORKER_FAILED, FAILURE_TIME,
                Optional.empty(), Optional.empty(), "Worker failure observed");
        List<ReliabilityEvent> history = List.of(acquired(), unattributedFailure,
                event(CLAIM_ACQUIRED, REPLACEMENT, FAILURE_TIME.plusSeconds(1)),
                event(WORKER_FAILED, ORIGINAL, FAILURE_TIME.plusSeconds(2)));

        InvariantResult result = evaluator.evaluate(history, DEADLINE, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertTrue(result.evidenceEventIds().isEmpty());
    }

    @Test
    void doesNotInferRecoveryFromARepeatedOwnershipId() {
        Claim repeated = new Claim(TASK, ORIGINAL.ownershipId(), REPLACEMENT.workerId(), 1);
        List<ReliabilityEvent> history = List.of(acquired(), failed(),
                event(OWNERSHIP_REVOKED, ORIGINAL, FAILURE_TIME.plusSeconds(1)),
                event(CLAIM_ACQUIRED, repeated, FAILURE_TIME.plusSeconds(2)));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, DEADLINE, true).status());
    }

    @Test
    void requiresEvidenceThatAnotherWorkerCanAcquireTheTask() {
        Claim sameWorker = new Claim(TASK, REPLACEMENT.ownershipId(), ORIGINAL.workerId(), ORIGINAL.attempt());
        List<ReliabilityEvent> history = List.of(acquired(), failed(),
                event(CLAIM_ACQUIRED, sameWorker, FAILURE_TIME.plusSeconds(1)));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, DEADLINE, true).status());
    }

    @Test
    void passesWhenAnotherWorkerAcquiresTheTaskAfterSameWorkerReacquisition() {
        Claim reacquired = new Claim(TASK, "grant-2", ORIGINAL.workerId(), ORIGINAL.attempt());
        Claim replacement = new Claim(TASK, "grant-3", REPLACEMENT.workerId(), REPLACEMENT.attempt());
        List<ReliabilityEvent> history = List.of(acquired(), failed(),
                event(OWNERSHIP_REVOKED, ORIGINAL, FAILURE_TIME.plusSeconds(1)),
                event(CLAIM_ACQUIRED, reacquired, FAILURE_TIME.plusSeconds(2)),
                event(CLAIM_ACQUIRED, replacement, FAILURE_TIME.plusSeconds(3)));

        InvariantResult result = evaluator.evaluate(history, DEADLINE, true);

        assertEquals(PASS, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void unattributedUnavailabilityIsInconclusiveWhileAReacquiredGrantIsActive() {
        Claim reacquired = new Claim(TASK, "grant-2", ORIGINAL.workerId(), ORIGINAL.attempt());
        List<ReliabilityEvent> history = List.of(acquired(), failed(),
                event(CLAIM_ACQUIRED, reacquired, FAILURE_TIME.plusSeconds(1)),
                taskEvent(SCENARIO, TASK_UNAVAILABLE, TASK, DEADLINE.plusSeconds(1)));

        InvariantResult result = evaluator.evaluate(history, DEADLINE, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(eventIds(history.subList(0, 3)), result.evidenceEventIds());
    }

    @Test
    void ignoresLaterUnavailabilityIfTheReacquiredGrantCompletesTheTask() {
        Claim reacquired = new Claim(TASK, "grant-2", ORIGINAL.workerId(), ORIGINAL.attempt());
        List<ReliabilityEvent> history = List.of(acquired(), failed(),
                event(CLAIM_ACQUIRED, reacquired, FAILURE_TIME.plusSeconds(1)),
                event(TASK_COMPLETED, reacquired, FAILURE_TIME.plusSeconds(2)),
                taskEvent(SCENARIO, TASK_UNAVAILABLE, TASK, DEADLINE.plusSeconds(1)));

        InvariantResult result = evaluator.evaluate(history, DEADLINE, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(eventIds(history.subList(0, 4)), result.evidenceEventIds());
    }

    @Test
    void ignoresRecoveryAndUnavailabilityForOtherTasksOrScenarios() {
        TaskHandle otherTask = new TaskHandle("task-2");
        Claim otherClaim = new Claim(otherTask, REPLACEMENT.ownershipId(), REPLACEMENT.workerId(), 0);
        ReliabilityEvent otherScenarioClaim = ReliabilityEvent.create("other-scenario", CLAIM_ACQUIRED, FAILURE_TIME,
                Optional.empty(), Optional.of(REPLACEMENT), "Other scenario acquisition");
        List<ReliabilityEvent> history = List.of(acquired(), failed(), otherScenarioClaim,
                event(CLAIM_ACQUIRED, otherClaim, FAILURE_TIME.plusSeconds(1)),
                taskEvent("other-scenario", TASK_UNAVAILABLE, TASK, DEADLINE.plusSeconds(1)),
                taskEvent(SCENARIO, TASK_UNAVAILABLE, otherTask, DEADLINE.plusSeconds(1)));

        InvariantResult result = evaluator.evaluate(history, DEADLINE, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(eventIds(history.subList(0, 2)), result.evidenceEventIds());
    }

    @Test
    void unrelatedActiveOwnershipInASnapshotMakesUnavailabilityAmbiguous() {
        TaskSnapshot snapshot = new TaskSnapshot(TASK, TaskState.RUNNING, Optional.of(REPLACEMENT),
                Map.of(), Optional.empty());
        ReliabilityEvent unavailable = ReliabilityEvent.create(SCENARIO, TASK_UNAVAILABLE, DEADLINE.plusSeconds(1),
                Optional.empty(), Optional.empty(), "Task unavailable while another grant is active", snapshot);
        List<ReliabilityEvent> history = List.of(acquired(), failed(), unavailable);

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, DEADLINE, true).status());
    }

    @Test
    void ignoresLaterUnavailabilityAfterTheTaskHasCompleted() {
        List<ReliabilityEvent> history = List.of(acquired(), failed(),
                event(OWNERSHIP_REVOKED, ORIGINAL, FAILURE_TIME.plusSeconds(1)),
                event(TASK_COMPLETED, ORIGINAL, FAILURE_TIME.plusSeconds(2)),
                taskEvent(SCENARIO, TASK_UNAVAILABLE, TASK, DEADLINE.plusSeconds(1)));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, DEADLINE, true).status());
    }

    @Test
    void usesRecordingOrderForOwnershipAndPreservesTheOrderOfEvidenceIds() {
        List<ReliabilityEvent> history = List.of(event(CLAIM_ACQUIRED, ORIGINAL, FAILURE_TIME.plusSeconds(3)), failed(),
                event(CLAIM_ACQUIRED, REPLACEMENT, FAILURE_TIME.minusSeconds(3)));

        InvariantResult result = evaluator.evaluate(history, DEADLINE, true);

        assertEquals(PASS, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void distinguishesUnsupportedCapabilityFromMissingEvidence() {
        InvariantResult result = evaluator.evaluate(List.of(), DEADLINE, false);

        assertEquals(UNSUPPORTED, result.status());
        assertTrue(result.evidenceEventIds().isEmpty());
        assertEquals(INCONCLUSIVE, evaluator.evaluate(List.of(), DEADLINE, true).status());
    }

    @Test
    void requiresAnExplicitDeadline() {
        assertThrows(NullPointerException.class, () -> evaluator.evaluate(List.of(), null, true));
    }

    private static ReliabilityEvent acquired() {
        return event(CLAIM_ACQUIRED, ORIGINAL, FAILURE_TIME.minusSeconds(1));
    }

    private static ReliabilityEvent failed() {
        return event(WORKER_FAILED, ORIGINAL, FAILURE_TIME);
    }

    private static ReliabilityEvent event(EventType type, Claim claim, Instant timestamp) {
        return ReliabilityEvent.create(SCENARIO, type, timestamp, Optional.empty(), Optional.of(claim), type.name());
    }

    private static ReliabilityEvent taskEvent(String scenario, EventType type, TaskHandle task, Instant timestamp) {
        return ReliabilityEvent.create(scenario, type, timestamp, Optional.of(task), Optional.empty(), type.name());
    }

    private static List<UUID> eventIds(List<ReliabilityEvent> events) {
        return events.stream().map(ReliabilityEvent::eventId).toList();
    }
}
