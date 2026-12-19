package core.invariants;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;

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

class StaleResultOverwriteEvaluatorTest {
    private static final String SCENARIO = "stale-result-overwrite";
    private static final Instant TIME = Instant.parse("2026-01-15T11:30:00Z");
    private static final TaskHandle TASK = new TaskHandle("task-1");
    private static final Claim ORIGINAL = new Claim(TASK, "grant-1", "worker-a", 0);
    private static final Claim REPLACEMENT = new Claim(TASK, "grant-2", "worker-b", 1);
    private static final TaskSnapshot BASELINE = new TaskSnapshot(TASK, TaskState.SUCCEEDED, Optional.empty(),
            Map.of("result", "worker-b"), Optional.empty());
    private static final TaskSnapshot OVERWRITTEN = new TaskSnapshot(TASK, TaskState.SUCCEEDED, Optional.empty(),
            Map.of("result", "worker-a"), Optional.empty());

    private final StaleResultOverwriteEvaluator evaluator = new StaleResultOverwriteEvaluator();

    @ParameterizedTest
    @MethodSource("changedTaskData")
    void failsWhenAStaleResultChangesStateOutputOrError(TaskSnapshot after) {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_SUBMITTED, ORIGINAL),
                event(COMPLETION_RECEIVED, ORIGINAL), event(COMPLETION_ACCEPTED, ORIGINAL, after));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals("INV-003", result.invariant().invariantId());
        assertEquals(FAIL, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void observedMutationEstablishesFailureEvenWhenTheReportedOutcomeIsRejection() {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL),
                event(COMPLETION_REJECTED, ORIGINAL, OVERWRITTEN));

        assertEquals(FAIL, evaluator.evaluate(history, true).status());
    }

    @Test
    void passesWhenARejectionLeavesTheCompletedTaskDataUnchanged() {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_SUBMITTED, ORIGINAL),
                event(COMPLETION_RECEIVED, ORIGINAL), event(COMPLETION_REJECTED, ORIGINAL, BASELINE));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(PASS, result.status());
        assertEquals(eventIds(history), result.evidenceEventIds());
    }

    @Test
    void isInconclusiveWhenOnlySubmissionIsObserved() {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_SUBMITTED, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void isInconclusiveWhenAnOutcomeWithChangedDataHasNoReceipt() {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_SUBMITTED, ORIGINAL),
                event(COMPLETION_ACCEPTED, ORIGINAL, OVERWRITTEN));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void isInconclusiveWhenTheReceivedResultHasNoOutcome() {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @ParameterizedTest
    @EnumSource(value = EventType.class, names = {"COMPLETION_ACCEPTED", "COMPLETION_REJECTED"})
    void isInconclusiveWhenTheOutcomeHasNoTaskData(EventType outcome) {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL),
                event(outcome, ORIGINAL));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void isInconclusiveWhenTheCompletedTaskHasNoBaselineSnapshot() {
        List<ReliabilityEvent> history = List.of(event(CLAIM_ACQUIRED, ORIGINAL), event(OWNERSHIP_REVOKED, ORIGINAL),
                event(CLAIM_ACQUIRED, REPLACEMENT), event(TASK_COMPLETED, REPLACEMENT),
                event(COMPLETION_RECEIVED, ORIGINAL), event(COMPLETION_ACCEPTED, ORIGINAL, OVERWRITTEN));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void acceptanceWithUnchangedTaskDataEstablishesNeitherOverwriteNorRejection() {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL),
                event(COMPLETION_ACCEPTED, ORIGINAL, BASELINE));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void distinguishesUnsupportedCapabilityFromMissingEvidence() {
        InvariantResult unsupported = evaluator.evaluate(List.of(), false);

        assertEquals(UNSUPPORTED, unsupported.status());
        assertTrue(unsupported.evidenceEventIds().isEmpty());
        assertEquals(INCONCLUSIVE, evaluator.evaluate(completedBy(REPLACEMENT), true).status());
    }

    @Test
    void distinguishesGrantsToTheSameWorkerOnTheSameAttempt() {
        Claim reacquired = new Claim(TASK, "grant-2", ORIGINAL.workerId(), ORIGINAL.attempt());
        List<ReliabilityEvent> history = completedBy(reacquired, event(COMPLETION_RECEIVED, ORIGINAL),
                event(COMPLETION_ACCEPTED, ORIGINAL, OVERWRITTEN));

        assertEquals(FAIL, evaluator.evaluate(history, true).status());
    }

    @Test
    void scopesOutcomeSnapshotsToTheSameScenarioTaskAndGrant() {
        Claim otherTask = new Claim(new TaskHandle("task-2"), ORIGINAL.ownershipId(), ORIGINAL.workerId(), 0);
        TaskSnapshot otherTaskData = new TaskSnapshot(otherTask.task(), TaskState.FAILED, Optional.empty(),
                Map.of(), Optional.of("Other task failed"));
        ReliabilityEvent otherScenarioOutcome = ReliabilityEvent.create("other-scenario", COMPLETION_ACCEPTED, TIME,
                Optional.empty(), Optional.of(ORIGINAL), "Other scenario outcome", OVERWRITTEN);
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL),
                otherScenarioOutcome, event(COMPLETION_ACCEPTED, otherTask, otherTaskData),
                event(COMPLETION_ACCEPTED, REPLACEMENT, OVERWRITTEN));

        InvariantResult result = evaluator.evaluate(history, true);

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(eventIds(history.subList(0, 5)), result.evidenceEventIds());
    }

    @Test
    void evaluatesAndCitesObservationsInRecordingOrderWhenTimestampsRunBackward() {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL),
                event(COMPLETION_REJECTED, ORIGINAL, BASELINE));
        List<ReliabilityEvent> skewed = new ArrayList<>();
        for (int index = 0; index < history.size(); index++) {
            ReliabilityEvent event = history.get(index);
            skewed.add(new ReliabilityEvent(event.eventId(), event.scenarioId(), event.type(), TIME.minusSeconds(index),
                    event.task(), event.claim(), event.detail(), event.taskSnapshot()));
        }

        InvariantResult result = evaluator.evaluate(skewed, true);

        assertEquals(PASS, result.status());
        assertEquals(eventIds(skewed), result.evidenceEventIds());
    }

    @Test
    void requiresTheReplacementTaskToBeCompleteBeforeTheStaleResultIsReceived() {
        List<ReliabilityEvent> history = List.of(event(CLAIM_ACQUIRED, ORIGINAL), event(OWNERSHIP_REVOKED, ORIGINAL),
                event(CLAIM_ACQUIRED, REPLACEMENT), event(COMPLETION_RECEIVED, ORIGINAL),
                event(TASK_COMPLETED, REPLACEMENT, BASELINE), event(COMPLETION_ACCEPTED, ORIGINAL, OVERWRITTEN));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void isInconclusiveWhenAnInterveningOutcomeCouldHaveChangedTheCompletedData() {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL),
                event(COMPLETION_ACCEPTED, REPLACEMENT, OVERWRITTEN),
                event(COMPLETION_ACCEPTED, ORIGINAL, OVERWRITTEN));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void isInconclusiveWhenTheReceiptSnapshotShowsTheDataHadAlreadyChanged() {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL, OVERWRITTEN),
                event(COMPLETION_ACCEPTED, ORIGINAL, OVERWRITTEN));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    @Test
    void detectsAMutationBetweenReceiptAndOutcomeEvenWhenTheReceiptDataDiffersFromTheBaseline() {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_RECEIVED, ORIGINAL, OVERWRITTEN),
                event(COMPLETION_ACCEPTED, ORIGINAL, BASELINE));

        assertEquals(FAIL, evaluator.evaluate(history, true).status());
    }

    @Test
    void isInconclusiveWhenOverlappingResultsShareOneClaim() {
        List<ReliabilityEvent> history = completedBy(REPLACEMENT, event(COMPLETION_SUBMITTED, ORIGINAL),
                event(COMPLETION_SUBMITTED, ORIGINAL), event(COMPLETION_RECEIVED, ORIGINAL),
                event(COMPLETION_REJECTED, ORIGINAL, BASELINE));

        assertEquals(INCONCLUSIVE, evaluator.evaluate(history, true).status());
    }

    private static Stream<TaskSnapshot> changedTaskData() {
        return Stream.of(OVERWRITTEN,
                new TaskSnapshot(TASK, TaskState.FAILED, Optional.empty(), BASELINE.outputs(), Optional.empty()),
                new TaskSnapshot(TASK, BASELINE.state(), Optional.empty(), BASELINE.outputs(),
                        Optional.of("worker-a error")));
    }

    private static List<ReliabilityEvent> completedBy(Claim replacement, ReliabilityEvent... staleEvents) {
        List<ReliabilityEvent> history = new ArrayList<>(List.of(event(CLAIM_ACQUIRED, ORIGINAL),
                event(OWNERSHIP_REVOKED, ORIGINAL), event(CLAIM_ACQUIRED, replacement),
                event(TASK_COMPLETED, replacement, BASELINE)));
        history.addAll(List.of(staleEvents));
        return history;
    }

    private static ReliabilityEvent event(EventType type, Claim claim) {
        return ReliabilityEvent.create(SCENARIO, type, TIME, Optional.empty(), Optional.of(claim), type.name());
    }

    private static ReliabilityEvent event(EventType type, Claim claim, TaskSnapshot snapshot) {
        return ReliabilityEvent.create(SCENARIO, type, TIME, Optional.empty(), Optional.of(claim), type.name(), snapshot);
    }

    private static List<UUID> eventIds(List<ReliabilityEvent> events) {
        return events.stream().map(ReliabilityEvent::eventId).toList();
    }
}
