package core.invariants;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static core.events.EventType.CLAIM_ACQUIRED;
import static core.events.EventType.COMPLETION_ACCEPTED;
import static core.events.EventType.COMPLETION_RECEIVED;
import static core.events.EventType.COMPLETION_REJECTED;
import static core.events.EventType.COMPLETION_SUBMITTED;
import static core.events.EventType.TASK_SNAPSHOT_OBSERVED;
import static core.invariants.InvariantStatus.FAIL;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.invariants.InvariantStatus.UNSUPPORTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConcurrentCompletionEvaluatorTest {
    private static final String SCENARIO = "concurrent-completion";
    private static final Instant TIME = Instant.parse("2026-01-15T11:30:00Z");
    private static final TaskHandle TASK = new TaskHandle("task-1");
    private static final Claim CLAIM = new Claim(TASK, "grant-1", "worker-a", 0);
    private static final TaskSnapshot INITIAL = new TaskSnapshot(TASK, TaskState.RUNNING, Optional.of(CLAIM),
            Map.of(), Optional.empty());
    private static final TaskSnapshot SUCCESS = stored(TaskState.SUCCEEDED, Map.of("result", "first"), Optional.empty());
    private static final TaskSnapshot FAILURE = stored(TaskState.FAILED, Map.of(), Optional.of("second failed"));
    private static final CompletionRequest FIRST = new CompletionRequest(UUID.randomUUID(), SUCCESS);
    private static final CompletionRequest SECOND = new CompletionRequest(UUID.randomUUID(), FAILURE);

    private final ConcurrentCompletionEvaluator evaluator = new ConcurrentCompletionEvaluator();

    @Test
    void passesWhenTheWinningDataSurvivesTheCompetingRejection() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, FIRST, SUCCESS),
                completion(COMPLETION_REJECTED, SECOND), observed(SUCCESS));

        InvariantResult result = evaluate(history);

        assertEquals("INV-005", result.invariant().invariantId());
        assertEquals(PASS, result.status());
        assertEquals(history.stream().map(ReliabilityEvent::eventId).toList(), result.evidenceEventIds());
    }

    @Test
    void usesRequestIdentityWhenTheSecondOperationWinsWithAnError() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_REJECTED, FIRST, INITIAL),
                completion(COMPLETION_ACCEPTED, SECOND, FAILURE));

        assertEquals(PASS, evaluate(history).status());
    }

    @Test
    void twoConflictingAcceptancesProveFailureEvenWithoutAFinalSnapshot() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, FIRST),
                completion(COMPLETION_ACCEPTED, SECOND));

        assertEquals(FAIL, evaluate(history).status());
    }

    @Test
    void detectsRegressionEvenWhenTheWinningStateIsRestored() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, FIRST, SUCCESS),
                completion(COMPLETION_REJECTED, SECOND, INITIAL), observed(SUCCESS));

        assertEquals(FAIL, evaluate(history).status());
    }

    @Test
    void detectsARejectedCompetitorsOutputOverwritingTheWinningOutput() {
        TaskSnapshot competingData = stored(TaskState.SUCCEEDED, Map.of("result", "second"), Optional.empty());
        CompletionRequest competitor = new CompletionRequest(UUID.randomUUID(), competingData);
        List<ReliabilityEvent> history = List.of(acquired(), completion(COMPLETION_SUBMITTED, FIRST),
                completion(COMPLETION_SUBMITTED, competitor), completion(COMPLETION_RECEIVED, FIRST),
                completion(COMPLETION_RECEIVED, competitor), completion(COMPLETION_ACCEPTED, FIRST, SUCCESS),
                completion(COMPLETION_REJECTED, competitor, competingData), observed(competingData));

        assertEquals(FAIL, evaluate(history).status());
    }

    @Test
    void detectsAnErrorFromTheLosingRequestInTheFinalSnapshot() {
        TaskSnapshot mixed = stored(TaskState.SUCCEEDED, SUCCESS.outputs(), FAILURE.error());
        List<ReliabilityEvent> history = race(completion(COMPLETION_REJECTED, SECOND),
                completion(COMPLETION_ACCEPTED, FIRST), observed(mixed));

        assertEquals(FAIL, evaluate(history).status());
    }

    @Test
    void bothRejectionsWithoutAProvenViolationAreInconclusive() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_REJECTED, SECOND),
                completion(COMPLETION_REJECTED, FIRST), observed(INITIAL));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void terminalStateRegressionFailsEvenWhenBothRequestsAreRejected() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_REJECTED, FIRST),
                completion(COMPLETION_REJECTED, SECOND), observed(SUCCESS), observed(INITIAL));

        InvariantResult result = evaluate(history);

        assertEquals(FAIL, result.status());
        assertEquals("The task regressed from a terminal state to a non-terminal state.", result.explanation());
    }

    @ParameterizedTest
    @EnumSource(value = EventType.class, names = {"CLAIM_ACQUIRED", "COMPLETION_SUBMITTED", "COMPLETION_RECEIVED",
            "COMPLETION_ACCEPTED", "COMPLETION_REJECTED", "TASK_SNAPSHOT_OBSERVED"})
    void incompleteEvidenceIsInconclusive(EventType missing) {
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, FIRST),
                completion(COMPLETION_REJECTED, SECOND), observed(SUCCESS));
        history.removeIf(event -> event.type() == missing);

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void theWinningSnapshotBeforeTheRejectionCannotServeAsTheFinalRead() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, FIRST, SUCCESS),
                completion(COMPLETION_REJECTED, SECOND));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void anUnknownFinalStateCannotProveConsistencyOrRegression() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, FIRST, SUCCESS),
                completion(COMPLETION_REJECTED, SECOND), observed(stored(TaskState.UNKNOWN, Map.of(), Optional.empty())));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void requiresAnActiveInitialSnapshot() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, FIRST),
                completion(COMPLETION_REJECTED, SECOND), observed(SUCCESS));
        history.set(0, ReliabilityEvent.create(SCENARIO, CLAIM_ACQUIRED, TIME, Optional.of(TASK),
                Optional.of(CLAIM), "Acquired without a snapshot"));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void sequentialProcessingDoesNotEstablishARace() {
        List<ReliabilityEvent> history = List.of(acquired(), completion(COMPLETION_SUBMITTED, FIRST),
                completion(COMPLETION_SUBMITTED, SECOND), completion(COMPLETION_RECEIVED, FIRST),
                completion(COMPLETION_ACCEPTED, FIRST), completion(COMPLETION_RECEIVED, SECOND),
                completion(COMPLETION_REJECTED, SECOND), observed(SUCCESS));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void terminalDataBeforeTheSecondReceiptMakesOverlapUncertain() {
        List<ReliabilityEvent> history = List.of(acquired(), completion(COMPLETION_SUBMITTED, FIRST),
                completion(COMPLETION_SUBMITTED, SECOND), completion(COMPLETION_RECEIVED, FIRST),
                observed(SUCCESS), completion(COMPLETION_RECEIVED, SECOND), completion(COMPLETION_ACCEPTED, FIRST),
                completion(COMPLETION_REJECTED, SECOND), observed(SUCCESS));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void aDuplicateReceiptCannotSubstituteForTheCompetitorsReceipt() {
        List<ReliabilityEvent> history = List.of(acquired(), completion(COMPLETION_SUBMITTED, FIRST),
                completion(COMPLETION_SUBMITTED, SECOND), completion(COMPLETION_RECEIVED, FIRST),
                completion(COMPLETION_RECEIVED, FIRST), completion(COMPLETION_ACCEPTED, FIRST),
                completion(COMPLETION_REJECTED, SECOND), observed(SUCCESS));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void conflictingOutcomesForOneRequestAreAmbiguous() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, FIRST),
                completion(COMPLETION_REJECTED, FIRST), completion(COMPLETION_REJECTED, SECOND), observed(SUCCESS));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void uncorrelatedOutcomeCannotBeAssignedToARequestByElimination() {
        ReliabilityEvent uncorrelated = ReliabilityEvent.create(SCENARIO, COMPLETION_REJECTED, TIME,
                Optional.of(TASK), Optional.of(CLAIM), "Rejected");
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, FIRST), uncorrelated, observed(SUCCESS));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void inconsistentProposalsForOneRequestAreAmbiguous() {
        CompletionRequest changed = new CompletionRequest(FIRST.requestId(), FAILURE);
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, changed),
                completion(COMPLETION_REJECTED, SECOND), observed(FAILURE));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void ignoresOtherTasksAndScenariosEvenWhenRequestOrGrantIdsMatch() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, FIRST),
                completion(COMPLETION_REJECTED, SECOND), observed(SUCCESS));
        List<UUID> expected = history.stream().map(ReliabilityEvent::eventId).toList();
        history.add(5, ReliabilityEvent.completion("other", COMPLETION_ACCEPTED, TIME, CLAIM, SECOND,
                Optional.of(FAILURE), "Different scenario"));
        TaskHandle other = new TaskHandle("other");
        Claim otherClaim = new Claim(other, CLAIM.ownershipId(), CLAIM.workerId(), CLAIM.attempt());
        TaskSnapshot otherData = new TaskSnapshot(other, TaskState.FAILED, Optional.empty(), Map.of(), FAILURE.error());
        history.add(ReliabilityEvent.completion(SCENARIO, COMPLETION_ACCEPTED, TIME, otherClaim,
                new CompletionRequest(SECOND.requestId(), otherData), Optional.of(otherData), "Different task"));

        InvariantResult result = evaluate(history);

        assertEquals(PASS, result.status());
        assertEquals(expected, result.evidenceEventIds());
    }

    @Test
    void usesRecordingOrderWhenTimestampsRunBackward() {
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, FIRST),
                completion(COMPLETION_REJECTED, SECOND), observed(SUCCESS));
        List<ReliabilityEvent> skewed = new ArrayList<>();
        for (ReliabilityEvent event : history) {
            skewed.add(new ReliabilityEvent(event.eventId(), SCENARIO, event.type(), TIME.minusSeconds(skewed.size()),
                    event.task(), event.claim(), event.detail(), event.taskSnapshot(), event.completionRequest()));
        }

        InvariantResult result = evaluate(skewed);

        assertEquals(PASS, result.status());
        assertEquals(history.stream().map(ReliabilityEvent::eventId).toList(), result.evidenceEventIds());
    }

    @Test
    void respectsConfiguredTerminalStates() {
        ConcurrentCompletionEvaluator retryableFailure = new ConcurrentCompletionEvaluator(Set.of(TaskState.SUCCEEDED));
        List<ReliabilityEvent> history = race(completion(COMPLETION_ACCEPTED, SECOND),
                completion(COMPLETION_REJECTED, FIRST), observed(FAILURE));

        assertEquals(INCONCLUSIVE, retryableFailure.evaluate(history, SCENARIO, CLAIM, true).status());
        assertThrows(IllegalArgumentException.class, () -> new ConcurrentCompletionEvaluator(Set.of(TaskState.UNKNOWN)));
    }

    @Test
    void distinguishesUnsupportedCapabilityFromAnEmptyHistory() {
        InvariantResult unsupported = evaluator.evaluate(List.of(), SCENARIO, CLAIM, false);

        assertEquals(UNSUPPORTED, unsupported.status());
        assertTrue(unsupported.evidenceEventIds().isEmpty());
        assertEquals(INCONCLUSIVE, evaluate(List.of()).status());
    }

    private InvariantResult evaluate(List<ReliabilityEvent> history) {
        return evaluator.evaluate(history, SCENARIO, CLAIM, true);
    }

    private static List<ReliabilityEvent> race(ReliabilityEvent... outcomes) {
        List<ReliabilityEvent> events = new ArrayList<>(List.of(acquired(), completion(COMPLETION_SUBMITTED, FIRST),
                completion(COMPLETION_SUBMITTED, SECOND), completion(COMPLETION_RECEIVED, SECOND),
                completion(COMPLETION_RECEIVED, FIRST)));
        events.addAll(List.of(outcomes));
        return events;
    }

    private static ReliabilityEvent acquired() {
        return ReliabilityEvent.create(SCENARIO, CLAIM_ACQUIRED, TIME, Optional.empty(), Optional.of(CLAIM),
                "Acquired", INITIAL);
    }

    private static ReliabilityEvent completion(EventType type, CompletionRequest request) {
        return ReliabilityEvent.completion(SCENARIO, type, TIME, CLAIM, request, Optional.empty(), type.name());
    }

    private static ReliabilityEvent completion(EventType type, CompletionRequest request, TaskSnapshot observed) {
        return ReliabilityEvent.completion(SCENARIO, type, TIME, CLAIM, request, Optional.of(observed), type.name());
    }

    private static ReliabilityEvent observed(TaskSnapshot snapshot) {
        return ReliabilityEvent.create(SCENARIO, TASK_SNAPSHOT_OBSERVED, TIME, Optional.of(TASK), Optional.empty(),
                "Stored task data", snapshot);
    }

    private static TaskSnapshot stored(TaskState state, Map<String, String> outputs, Optional<String> error) {
        return new TaskSnapshot(TASK, state, Optional.empty(), outputs, error);
    }
}
