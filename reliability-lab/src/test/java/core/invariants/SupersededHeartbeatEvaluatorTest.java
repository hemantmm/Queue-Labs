package core.invariants;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.TaskHandle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static core.events.EventType.CLAIM_ACQUIRED;
import static core.events.EventType.COMPLETION_RECEIVED;
import static core.events.EventType.COMPLETION_REJECTED;
import static core.events.EventType.HEARTBEAT_ACCEPTED;
import static core.events.EventType.HEARTBEAT_RECEIVED;
import static core.events.EventType.HEARTBEAT_REJECTED;
import static core.events.EventType.HEARTBEAT_SUBMITTED;
import static core.events.EventType.OWNERSHIP_REVOKED;
import static core.events.EventType.TASK_COMPLETED;
import static core.invariants.InvariantStatus.FAIL;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.invariants.InvariantStatus.UNSUPPORTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SupersededHeartbeatEvaluatorTest {
    private static final String SCENARIO = "stale-heartbeat";
    private static final Instant TIME = Instant.parse("2026-01-15T11:30:00Z");
    private static final TaskHandle TASK = new TaskHandle("task-1");
    private static final Claim ORIGINAL = new Claim(TASK, "grant-1", "worker-a", 0);
    private static final Claim REPLACEMENT = new Claim(TASK, "grant-2", "worker-b", 1);

    private final SupersededHeartbeatEvaluator evaluator = new SupersededHeartbeatEvaluator();

    @Test
    void passesWhenTheTargetReceivesAndRejectsAStaleHeartbeat() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(HEARTBEAT_SUBMITTED, ORIGINAL),
                event(HEARTBEAT_RECEIVED, ORIGINAL), event(HEARTBEAT_REJECTED, ORIGINAL));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals("INV-002", result.invariant().invariantId());
        assertEquals(PASS, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void failsWhenTheTargetReceivesAndAcceptsAStaleHeartbeat() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(HEARTBEAT_SUBMITTED, ORIGINAL),
                event(HEARTBEAT_RECEIVED, ORIGINAL), event(HEARTBEAT_ACCEPTED, ORIGINAL));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(FAIL, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void isInconclusiveWhenOnlySubmissionIsObserved() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(HEARTBEAT_SUBMITTED, ORIGINAL));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = EventType.class, names = {"HEARTBEAT_ACCEPTED", "HEARTBEAT_REJECTED"})
    void isInconclusiveWhenAnOutcomeIsRecordedWithoutReceipt(EventType outcome) {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(HEARTBEAT_SUBMITTED, ORIGINAL),
                event(outcome, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void isInconclusiveWhenAReceivedHeartbeatHasNoOutcome() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(HEARTBEAT_RECEIVED, ORIGINAL));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void isInconclusiveWhenOnlyTheCurrentOwnersHeartbeatIsObserved() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(HEARTBEAT_RECEIVED, REPLACEMENT),
                event(HEARTBEAT_ACCEPTED, REPLACEMENT));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertTrue(result.evidenceEventIds().isEmpty());
    }

    @Test
    void distinguishesUnsupportedCapabilityFromMissingHistory() {
        InvariantResult result = evaluator.evaluate(List.of(), false);

        assertEquals(UNSUPPORTED, result.status());
        assertTrue(result.evidenceEventIds().isEmpty());
        assertEquals(INCONCLUSIVE, evaluator.evaluate(List.of(), true).status());
    }

    @Test
    void distinguishesGrantsToTheSameWorkerOnTheSameAttempt() {
        Claim reacquired = new Claim(TASK, "grant-2", ORIGINAL.workerId(), ORIGINAL.attempt());
        List<ReliabilityEvent> history = reassignedTo(reacquired, event(HEARTBEAT_RECEIVED, ORIGINAL),
                event(HEARTBEAT_ACCEPTED, ORIGINAL));

        assertEquals(FAIL, evaluator.evaluate(history, true).status());
    }

    @Test
    void evaluatesAndCitesEvidenceInRecordingOrderWhenTimestampsRunBackward() {
        List<ReliabilityEvent> history = List.of(
                event(SCENARIO, CLAIM_ACQUIRED, ORIGINAL, TIME.plusSeconds(5)),
                event(SCENARIO, OWNERSHIP_REVOKED, ORIGINAL, TIME.plusSeconds(4)),
                event(SCENARIO, CLAIM_ACQUIRED, REPLACEMENT, TIME.plusSeconds(3)),
                event(SCENARIO, HEARTBEAT_SUBMITTED, ORIGINAL, TIME.plusSeconds(2)),
                event(SCENARIO, HEARTBEAT_RECEIVED, ORIGINAL, TIME.plusSeconds(1)),
                event(SCENARIO, HEARTBEAT_REJECTED, ORIGINAL, TIME));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(PASS, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void ignoresOutcomesForUnrelatedOperationsScenariosTasksAndGrants() {
        Claim otherTask = new Claim(new TaskHandle("task-2"), ORIGINAL.ownershipId(), ORIGINAL.workerId(), 0);
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(HEARTBEAT_RECEIVED, ORIGINAL),
                event(COMPLETION_RECEIVED, ORIGINAL), event(COMPLETION_REJECTED, ORIGINAL),
                event(SCENARIO + "-other", HEARTBEAT_ACCEPTED, ORIGINAL, TIME),
                event(HEARTBEAT_ACCEPTED, otherTask), event(HEARTBEAT_ACCEPTED, REPLACEMENT));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(eventIds(history.subList(0, 4)), result.evidenceEventIds());
        assertEquals(PASS, new CurrentOwnerCompletionEvaluator().evaluate(history, true).status());
    }

    @Test
    void requiresAnActiveReplacementWhenTheHeartbeatIsReceived() {
        List<ReliabilityEvent> history = List.of(event(CLAIM_ACQUIRED, ORIGINAL), event(OWNERSHIP_REVOKED, ORIGINAL),
                event(HEARTBEAT_RECEIVED, ORIGINAL), event(CLAIM_ACQUIRED, REPLACEMENT),
                event(HEARTBEAT_ACCEPTED, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void isInconclusiveWhenTheReplacementCompletesBeforeTheHeartbeatIsRejected() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(HEARTBEAT_RECEIVED, ORIGINAL),
                event(TASK_COMPLETED, REPLACEMENT), event(HEARTBEAT_REJECTED, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void failsWhenTheReplacementCompletesBeforeOrAfterTheAcceptanceObservation(boolean taskCompletesFirst) {
        ReliabilityEvent receipt = event(HEARTBEAT_RECEIVED, ORIGINAL);
        ReliabilityEvent taskCompleted = event(TASK_COMPLETED, REPLACEMENT);
        ReliabilityEvent acceptance = event(HEARTBEAT_ACCEPTED, ORIGINAL);
        List<ReliabilityEvent> history = taskCompletesFirst
                ? reassignedTo(REPLACEMENT, receipt, taskCompleted, acceptance)
                : reassignedTo(REPLACEMENT, receipt, acceptance, taskCompleted);

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(FAIL, result.status());
        assertEquals(eventIds(history.stream().filter(event -> event.type() != TASK_COMPLETED).toList()),
                result.evidenceEventIds());
    }

    @Test
    void isInconclusiveWhenOverlappingHeartbeatsShareAnOwnershipClaim() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(HEARTBEAT_SUBMITTED, ORIGINAL),
                event(HEARTBEAT_SUBMITTED, ORIGINAL), event(HEARTBEAT_RECEIVED, ORIGINAL),
                event(HEARTBEAT_REJECTED, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    private static List<ReliabilityEvent> reassignedTo(Claim replacement, ReliabilityEvent... heartbeatEvents) {
        List<ReliabilityEvent> history = new ArrayList<>(List.of(event(CLAIM_ACQUIRED, ORIGINAL),
                event(OWNERSHIP_REVOKED, ORIGINAL), event(CLAIM_ACQUIRED, replacement)));
        history.addAll(List.of(heartbeatEvents));
        return history;
    }

    private static ReliabilityEvent event(EventType type, Claim claim) {
        return event(SCENARIO, type, claim, TIME);
    }

    private static ReliabilityEvent event(String scenario, EventType type, Claim claim, Instant timestamp) {
        return ReliabilityEvent.create(scenario, type, timestamp, Optional.empty(), Optional.of(claim), type.name());
    }

    private static List<UUID> eventIds(List<ReliabilityEvent> events) {
        return events.stream().map(ReliabilityEvent::eventId).toList();
    }
}
