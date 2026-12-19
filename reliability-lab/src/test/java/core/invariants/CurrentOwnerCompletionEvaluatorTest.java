package core.invariants;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.TaskHandle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static core.events.EventType.CLAIM_ACQUIRED;
import static core.events.EventType.COMPLETION_ACCEPTED;
import static core.events.EventType.COMPLETION_RECEIVED;
import static core.events.EventType.COMPLETION_REJECTED;
import static core.events.EventType.COMPLETION_SUBMITTED;
import static core.events.EventType.OWNERSHIP_REVOKED;
import static core.events.EventType.TASK_COMPLETED;
import static core.invariants.InvariantStatus.FAIL;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.invariants.InvariantStatus.UNSUPPORTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CurrentOwnerCompletionEvaluatorTest {
    private static final String SCENARIO = "stale-worker-completion";
    private static final Instant TIME = Instant.parse("2026-01-15T11:30:00Z");
    private static final TaskHandle TASK = new TaskHandle("task-1");
    private static final Claim ORIGINAL = new Claim(TASK, "grant-1", "worker-a", 0);
    private static final Claim REPLACEMENT = new Claim(TASK, "grant-2", "worker-b", 1);

    private final CurrentOwnerCompletionEvaluator evaluator = new CurrentOwnerCompletionEvaluator();

    @Test
    void passesWhenTheTargetReceivesAndRejectsTheStaleCompletion() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(COMPLETION_SUBMITTED, ORIGINAL),
                event(COMPLETION_RECEIVED, ORIGINAL), event(COMPLETION_REJECTED, ORIGINAL));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals("INV-001", result.invariant().invariantId());
        assertEquals(PASS, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void failsWhenTheTargetReceivesAndAcceptsTheStaleCompletion() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(COMPLETION_SUBMITTED, ORIGINAL),
                event(COMPLETION_RECEIVED, ORIGINAL), event(COMPLETION_ACCEPTED, ORIGINAL));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(FAIL, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void isInconclusiveWhenOnlySubmissionIsObserved() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(COMPLETION_SUBMITTED, ORIGINAL));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = EventType.class, names = {"COMPLETION_ACCEPTED", "COMPLETION_REJECTED"})
    void isInconclusiveWhenAnOutcomeIsRecordedWithoutConfirmedReceipt(EventType outcome) {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(COMPLETION_SUBMITTED, ORIGINAL),
                event(outcome, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void isInconclusiveWhenTheTargetReceivesAStaleCompletionWithAnUnknownOutcome() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(COMPLETION_SUBMITTED, ORIGINAL),
                event(COMPLETION_RECEIVED, ORIGINAL));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void isInconclusiveWhenOnlyTheCurrentOwnersCompletionIsObserved() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(COMPLETION_RECEIVED, REPLACEMENT),
                event(COMPLETION_ACCEPTED, REPLACEMENT), event(TASK_COMPLETED, REPLACEMENT));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertTrue(result.evidenceEventIds().isEmpty());
    }

    @Test
    void distinguishesUnsupportedCapabilityFromMissingHistory() {
        InvariantResult unsupported = evaluator.evaluate(List.of(), false);

        assertEquals(UNSUPPORTED, unsupported.status());
        assertTrue(unsupported.evidenceEventIds().isEmpty());
        assertEquals(INCONCLUSIVE, evaluator.evaluate(List.of(), true).status());
    }

    @Test
    void distinguishesGrantsToTheSameWorkerOnTheSameAttempt() {
        Claim reacquired = new Claim(TASK, "grant-2", ORIGINAL.workerId(), ORIGINAL.attempt());
        List<ReliabilityEvent> history = reassignedTo(reacquired, event(COMPLETION_RECEIVED, ORIGINAL),
                event(COMPLETION_ACCEPTED, ORIGINAL));

        assertEquals(FAIL, evaluator.evaluate(history, true).status());
    }

    @Test
    void usesRecordingOrderWhenEventTimestampsRunBackward() {
        List<ReliabilityEvent> history = List.of(
                event(SCENARIO, CLAIM_ACQUIRED, ORIGINAL, TIME.plusSeconds(3)),
                event(SCENARIO, CLAIM_ACQUIRED, REPLACEMENT, TIME.plusSeconds(2)),
                event(SCENARIO, COMPLETION_RECEIVED, ORIGINAL, TIME.plusSeconds(1)),
                event(SCENARIO, COMPLETION_REJECTED, ORIGINAL, TIME));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(PASS, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void keepsReceiptAndOutcomeScopedToTheSameScenarioTaskAndGrant() {
        Claim otherTask = new Claim(new TaskHandle("task-2"), ORIGINAL.ownershipId(), ORIGINAL.workerId(), 0);
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL),
                event(SCENARIO + "-other", COMPLETION_ACCEPTED, ORIGINAL, TIME),
                event(COMPLETION_ACCEPTED, otherTask), event(COMPLETION_ACCEPTED, REPLACEMENT));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(eventIds(history.subList(0, 4)), result.evidenceEventIds());
    }

    @Test
    void usesOwnershipAtReceiptForACompletionSubmittedBeforeReassignment() {
        List<ReliabilityEvent> history = List.of(event(CLAIM_ACQUIRED, ORIGINAL),
                event(COMPLETION_SUBMITTED, ORIGINAL), event(OWNERSHIP_REVOKED, ORIGINAL),
                event(CLAIM_ACQUIRED, REPLACEMENT), event(COMPLETION_RECEIVED, ORIGINAL),
                event(COMPLETION_ACCEPTED, ORIGINAL));

        assertEquals(FAIL, evaluator.evaluate(history, true).status());
    }

    @Test
    void ignoresAnAcceptanceForARequestReceivedWhileItsClaimWasCurrent() {
        List<ReliabilityEvent> history = List.of(event(CLAIM_ACQUIRED, ORIGINAL),
                event(COMPLETION_RECEIVED, ORIGINAL), event(OWNERSHIP_REVOKED, ORIGINAL),
                event(CLAIM_ACQUIRED, REPLACEMENT), event(COMPLETION_ACCEPTED, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void requiresRejectionEvidenceWhileTheReplacementClaimIsActive() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL),
                event(TASK_COMPLETED, REPLACEMENT), event(COMPLETION_REJECTED, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void taskCompletionByTheCurrentClaimClosesTheOwnershipWindow() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(TASK_COMPLETED, REPLACEMENT),
                event(COMPLETION_RECEIVED, ORIGINAL), event(COMPLETION_ACCEPTED, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void taskCompletionByASupersededClaimPreservesTheReplacementOwner() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(TASK_COMPLETED, ORIGINAL),
                event(COMPLETION_RECEIVED, ORIGINAL), event(COMPLETION_ACCEPTED, ORIGINAL));

        assertEquals(FAIL, evaluator.evaluate(history, true).status());
    }

    @Test
    void taskCompletionWithoutAClaimPreservesTheRecordedOwner() {
        ReliabilityEvent unattributed = ReliabilityEvent.create(SCENARIO, TASK_COMPLETED, TIME,
                Optional.of(TASK), Optional.empty(), "Task completion was observed");
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, unattributed,
                event(COMPLETION_RECEIVED, ORIGINAL), event(COMPLETION_ACCEPTED, ORIGINAL));

        assertEquals(FAIL, evaluator.evaluate(history, true).status());
    }

    @Test
    void isInconclusiveWhenOverlappingSubmissionsShareTheSameClaim() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(COMPLETION_SUBMITTED, ORIGINAL),
                event(COMPLETION_SUBMITTED, ORIGINAL), event(COMPLETION_RECEIVED, ORIGINAL),
                event(COMPLETION_REJECTED, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void doesNotPassWhenAnotherStaleCompletionLacksAnOutcome() {
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL),
                event(COMPLETION_REJECTED, ORIGINAL), event(COMPLETION_RECEIVED, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void anEstablishedViolationTakesPrecedenceOverAnEarlierRejection() {
        ReliabilityEvent acceptedReceipt = event(COMPLETION_RECEIVED, ORIGINAL);
        ReliabilityEvent acceptance = event(COMPLETION_ACCEPTED, ORIGINAL);
        List<ReliabilityEvent> history = reassignedTo(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL),
                event(COMPLETION_REJECTED, ORIGINAL), acceptedReceipt, acceptance);

        InvariantResult result = evaluator.evaluate(history, true);

        List<UUID> expected = new ArrayList<>(eventIds(history.subList(0, 3)));
        expected.add(acceptedReceipt.eventId());
        expected.add(acceptance.eventId());
        assertEquals(FAIL, result.status());
        assertEquals(expected, result.evidenceEventIds());
    }

    private static List<ReliabilityEvent> reassignedTo(Claim replacement, ReliabilityEvent... completionEvents) {
        List<ReliabilityEvent> history = new ArrayList<>(List.of(event(CLAIM_ACQUIRED, ORIGINAL),
                event(OWNERSHIP_REVOKED, ORIGINAL), event(CLAIM_ACQUIRED, replacement)));
        history.addAll(List.of(completionEvents));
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
