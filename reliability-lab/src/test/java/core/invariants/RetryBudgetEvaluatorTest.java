package core.invariants;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.invariants.RetryBudgetEvaluator.AttemptBudget;
import core.invariants.RetryBudgetEvaluator.AttemptCounting;
import core.invariants.RetryBudgetEvaluator.AttemptNumbering;
import core.model.Claim;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static core.events.EventType.CLAIM_ACQUIRED;
import static core.events.EventType.HEARTBEAT_RECEIVED;
import static core.events.EventType.TASK_COMPLETED;
import static core.events.EventType.TASK_REASSIGNED;
import static core.events.EventType.TASK_SNAPSHOT_OBSERVED;
import static core.events.EventType.WORKER_FAILED;
import static core.invariants.InvariantStatus.FAIL;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.invariants.InvariantStatus.UNSUPPORTED;
import static core.invariants.RetryBudgetEvaluator.AttemptCounting.PER_ATTEMPT_NUMBER;
import static core.invariants.RetryBudgetEvaluator.AttemptCounting.PER_GRANT;
import static core.invariants.RetryBudgetEvaluator.AttemptNumbering.ONE_BASED;
import static core.invariants.RetryBudgetEvaluator.AttemptNumbering.ZERO_BASED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RetryBudgetEvaluatorTest {
    private static final String SCENARIO = "retry-budget";
    private static final TaskHandle TASK = new TaskHandle("task-1");
    private static final Instant TIME = Instant.parse("2026-01-15T11:30:00Z");
    private static final AttemptBudget TWO_ATTEMPTS = budget(2, ZERO_BASED, PER_GRANT);

    private final RetryBudgetEvaluator evaluator = new RetryBudgetEvaluator();

    @Test
    void passesWhenARetrySucceedsWithinBudget() {
        ReliabilityEvent first = grant("first", 0);
        ReliabilityEvent retry = grant("second", 1);
        ReliabilityEvent completed = stored(TaskState.SUCCEEDED);
        List<ReliabilityEvent> history = List.of(first, event(WORKER_FAILED, "first", 0), retry, completed);

        InvariantResult result = evaluate(history, budget(3, ZERO_BASED, PER_GRANT));

        assertEquals("INV-006", result.invariant().invariantId());
        assertEquals(PASS, result.status());
        assertEquals(List.of(first.eventId(), retry.eventId(), completed.eventId()), result.evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(AttemptNumbering.class)
    void countsTheInitialExecutionAndRequiresTerminalExhaustion(AttemptNumbering numbering) {
        int firstNumber = numbering == ZERO_BASED ? 0 : 1;
        AttemptBudget budget = budget(2, numbering, PER_GRANT);
        ReliabilityEvent first = grant("first", firstNumber);
        ReliabilityEvent last = grant("second", firstNumber + 1);

        assertEquals(INCONCLUSIVE, evaluate(List.of(first, last), budget).status());
        assertEquals(PASS, evaluate(List.of(first, last, stored(TaskState.FAILED)), budget).status());
    }

    @ParameterizedTest
    @EnumSource(AttemptNumbering.class)
    void failsOnAnExcessGrantEvenAfterAnExhaustionObservation(AttemptNumbering numbering) {
        int firstNumber = numbering == ZERO_BASED ? 0 : 1;
        List<ReliabilityEvent> history = List.of(grant("first", firstNumber), grant("second", firstNumber + 1),
                stored(TaskState.FAILED), grant("excess", firstNumber + 2));

        InvariantResult result = evaluate(history, budget(2, numbering, PER_GRANT));

        assertEquals(FAIL, result.status());
        assertEquals(history.stream().map(ReliabilityEvent::eventId).toList(), result.evidenceEventIds());
    }

    @Test
    void aConfirmedGrantOutsideTheNumberRangeProvesExcessEvenWithAnIncompletePrefix() {
        assertEquals(FAIL, evaluate(List.of(grant("excess", 2)), TWO_ATTEMPTS).status());
    }

    @Test
    void duplicateEventIdsAndRepeatedObservationsOfOneGrantCountOnce() {
        ReliabilityEvent first = grant("first", 0);
        ReliabilityEvent last = grant("second", 1);
        ReliabilityEvent terminal = stored(TaskState.FAILED);
        List<ReliabilityEvent> history = List.of(first, first, last, grant("first", 0), terminal, last);

        InvariantResult result = evaluate(history, TWO_ATTEMPTS);

        assertEquals(PASS, result.status());
        assertEquals(List.of(first.eventId(), last.eventId(), terminal.eventId()), result.evidenceEventIds());
    }

    @Test
    void interpretsReacquisitionAtTheSameNumberUsingTheDeclaredCountingRule() {
        List<ReliabilityEvent> history = List.of(grant("first", 1), grant("new-grant", 1), stored(TaskState.FAILED));

        assertEquals(FAIL, evaluate(history, budget(1, ONE_BASED, PER_GRANT)).status());
        assertEquals(PASS, evaluate(history, budget(1, ONE_BASED, PER_ATTEMPT_NUMBER)).status());
        assertEquals(PASS, evaluate(history, budget(2, ONE_BASED, PER_GRANT)).status());
        assertEquals(INCONCLUSIVE, evaluate(history, budget(2, ONE_BASED, PER_ATTEMPT_NUMBER)).status());
    }

    @Test
    void missingBudgetIsInconclusiveEvenWithAnObservedFailure() {
        List<ReliabilityEvent> history = List.of(grant("first", 0), stored(TaskState.FAILED));

        InvariantResult result = evaluator.evaluate(history, SCENARIO, TASK, Optional.empty(), true);

        assertEquals(INCONCLUSIVE, result.status());
        assertTrue(result.evidenceEventIds().isEmpty());
    }

    @Test
    void missingOrInconsistentGrantEvidenceCannotEstablishCompliance() {
        ReliabilityEvent unattributed = ReliabilityEvent.create(SCENARIO, CLAIM_ACQUIRED, TIME,
                Optional.of(TASK), Optional.empty(), "Grant observed without ownership details");
        ReliabilityEvent first = grant("first", 0);
        ReliabilityEvent completed = stored(TaskState.SUCCEEDED);

        assertEquals(INCONCLUSIVE, evaluate(List.of(completed), TWO_ATTEMPTS).status());
        assertEquals(INCONCLUSIVE, evaluate(List.of(first, unattributed, completed), TWO_ATTEMPTS).status());
        assertEquals(INCONCLUSIVE, evaluate(List.of(first, grant("first", 1), completed), TWO_ATTEMPTS).status());
        assertEquals(INCONCLUSIVE, evaluate(List.of(grant("second", 1), completed), TWO_ATTEMPTS).status());
    }

    @Test
    void zeroIsInconsistentWithOneBasedNumbering() {
        List<ReliabilityEvent> history = List.of(grant("invalid", 0), grant("first", 1), stored(TaskState.FAILED));

        assertEquals(INCONCLUSIVE, evaluate(history, budget(1, ONE_BASED, PER_GRANT)).status());
    }

    @Test
    void missingEarlierEvidenceCannotHideAnIndependentlyProvenExcessGrant() {
        List<ReliabilityEvent> history = List.of(grant("invalid", 0), grant("excess", 2));

        assertEquals(FAIL, evaluate(history, budget(1, ONE_BASED, PER_ATTEMPT_NUMBER)).status());
    }

    @Test
    void aDuplicateEventIdWithConflictingGrantsCannotProveAnAdditionalAttempt() {
        ReliabilityEvent first = grant("first", 0);
        ReliabilityEvent conflicting = new ReliabilityEvent(first.eventId(), SCENARIO, CLAIM_ACQUIRED, TIME,
                Optional.of(TASK), Optional.of(claim("different", 1)), "Conflicting observation");
        List<ReliabilityEvent> history = List.of(first, conflicting, stored(TaskState.FAILED));

        InvariantResult result = evaluate(history, budget(1, ZERO_BASED, PER_GRANT));

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(List.of(first.eventId(), history.getLast().eventId()), result.evidenceEventIds());
    }

    @Test
    void failureHeartbeatAndReassignmentAreInsufficientToProveAnAdditionalGrant() {
        ReliabilityEvent first = grant("first", 0);
        List<ReliabilityEvent> history = List.of(first, event(WORKER_FAILED, "first", 0),
                event(WORKER_FAILED, "first", 0), event(HEARTBEAT_RECEIVED, "other", 1),
                event(TASK_REASSIGNED, "other", 1));

        InvariantResult result = evaluate(history, budget(1, ZERO_BASED, PER_GRANT));

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(List.of(first.eventId()), result.evidenceEventIds());
    }

    @Test
    void requiresTheConfiguredExhaustionStateAfterTheFinalGrant() {
        AttemptBudget budget = new AttemptBudget(1, ZERO_BASED, PER_GRANT, Set.of(TaskState.CANCELLED));
        ReliabilityEvent first = grant("first", 0);

        assertEquals(INCONCLUSIVE, evaluate(List.of(first, stored(TaskState.FAILED)), budget).status());
        assertEquals(INCONCLUSIVE, evaluate(List.of(first, stored(TaskState.RUNNING)), budget).status());
        assertEquals(PASS, evaluate(List.of(first, stored(TaskState.CANCELLED)), budget).status());
    }

    @Test
    void terminalSnapshotsBeforeTheLastGrantOrForAnEarlierGrantCannotProveExhaustion() {
        ReliabilityEvent earlierCompletion = ReliabilityEvent.create(SCENARIO, TASK_COMPLETED, TIME,
                Optional.of(TASK), Optional.of(claim("first", 0)), "Earlier result", snapshot(TaskState.FAILED));
        List<ReliabilityEvent> history = List.of(grant("first", 0), stored(TaskState.FAILED),
                grant("second", 1), earlierCompletion);

        assertEquals(INCONCLUSIVE, evaluate(history, TWO_ATTEMPTS).status());
    }

    @Test
    void ignoresGrantsAndSnapshotsFromOtherScenariosAndTasks() {
        TaskHandle otherTask = new TaskHandle("task-2");
        ReliabilityEvent otherGrant = ReliabilityEvent.create(SCENARIO, CLAIM_ACQUIRED, TIME, Optional.of(otherTask),
                Optional.of(new Claim(otherTask, "other", "worker", 5)), "Other task");
        ReliabilityEvent otherScenario = ReliabilityEvent.create("other-scenario", CLAIM_ACQUIRED, TIME,
                Optional.of(TASK), Optional.of(claim("excess", 4)), "Other scenario");
        ReliabilityEvent otherSnapshot = ReliabilityEvent.create("other-scenario", TASK_SNAPSHOT_OBSERVED, TIME,
                Optional.of(TASK), Optional.empty(), "Other scenario result", snapshot(TaskState.SUCCEEDED));
        ReliabilityEvent first = grant("first", 0);

        InvariantResult result = evaluate(List.of(first, otherGrant, otherScenario, otherSnapshot), TWO_ATTEMPTS);

        assertEquals(INCONCLUSIVE, result.status());
        assertEquals(List.of(first.eventId()), result.evidenceEventIds());
    }

    @Test
    void evaluatesAndCitesGrantsInRecordingOrderDespiteReversedTimestamps() {
        ReliabilityEvent first = ReliabilityEvent.create(SCENARIO, CLAIM_ACQUIRED, TIME.plusSeconds(2),
                Optional.of(TASK), Optional.of(claim("first", 0)), "First grant");
        ReliabilityEvent last = ReliabilityEvent.create(SCENARIO, CLAIM_ACQUIRED, TIME.plusSeconds(1),
                Optional.of(TASK), Optional.of(claim("second", 1)), "Last grant");
        ReliabilityEvent terminal = ReliabilityEvent.create(SCENARIO, TASK_COMPLETED, TIME, Optional.of(TASK),
                Optional.of(claim("second", 1)), "Exhausted", snapshot(TaskState.FAILED));

        InvariantResult result = evaluate(List.of(first, last, terminal), TWO_ATTEMPTS);

        assertEquals(PASS, result.status());
        assertEquals(List.of(first.eventId(), last.eventId(), terminal.eventId()), result.evidenceEventIds());
    }

    @Test
    void unsupportedCapabilityIsDistinctFromMissingBudgetEvidence() {
        InvariantResult result = evaluator.evaluate(List.of(), SCENARIO, TASK, Optional.empty(), false);

        assertEquals(UNSUPPORTED, result.status());
        assertTrue(result.evidenceEventIds().isEmpty());
    }

    @Test
    void rejectsInvalidBudgetDefinitions() {
        assertThrows(IllegalArgumentException.class, () -> budget(0, ZERO_BASED, PER_GRANT));
        assertThrows(IllegalArgumentException.class,
                () -> new AttemptBudget(2, ONE_BASED, PER_GRANT, Set.of(TaskState.RUNNING)));
        assertThrows(IllegalArgumentException.class, () -> new AttemptBudget(2, ONE_BASED, PER_GRANT, Set.of()));
    }

    private InvariantResult evaluate(List<ReliabilityEvent> history, AttemptBudget budget) {
        return evaluator.evaluate(history, SCENARIO, TASK, Optional.of(budget), true);
    }

    private static AttemptBudget budget(int maximum, AttemptNumbering numbering, AttemptCounting counting) {
        return new AttemptBudget(maximum, numbering, counting, Set.of(TaskState.FAILED));
    }

    private static Claim claim(String ownershipId, int attempt) {
        return new Claim(TASK, ownershipId, "worker-a", attempt);
    }

    private static ReliabilityEvent grant(String ownershipId, int attempt) {
        return event(CLAIM_ACQUIRED, ownershipId, attempt);
    }

    private static ReliabilityEvent event(EventType type, String ownershipId, int attempt) {
        return ReliabilityEvent.create(SCENARIO, type, TIME, Optional.of(TASK), Optional.of(claim(ownershipId, attempt)),
                type.name());
    }

    private static ReliabilityEvent stored(TaskState state) {
        return ReliabilityEvent.create(SCENARIO, TASK_SNAPSHOT_OBSERVED, TIME, Optional.of(TASK),
                Optional.empty(), "Stored task state", snapshot(state));
    }

    private static TaskSnapshot snapshot(TaskState state) {
        return new TaskSnapshot(TASK, state, Optional.empty(), Map.of(), Optional.empty());
    }
}
