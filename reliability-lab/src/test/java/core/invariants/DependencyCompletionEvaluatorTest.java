package core.invariants;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.TaskDependency;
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
import java.util.UUID;

import static core.events.EventType.CLAIM_ACQUIRED;
import static core.events.EventType.TASK_COMPLETED;
import static core.events.EventType.TASK_SNAPSHOT_OBSERVED;
import static core.events.EventType.TASK_SUBMITTED;
import static core.invariants.InvariantStatus.FAIL;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.invariants.InvariantStatus.UNSUPPORTED;
import static core.model.TaskState.CANCELLED;
import static core.model.TaskState.FAILED;
import static core.model.TaskState.RUNNING;
import static core.model.TaskState.SUCCEEDED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DependencyCompletionEvaluatorTest {
    private static final String SCENARIO = "dependency-completion";
    private static final Instant TIME = Instant.parse("2026-01-15T11:30:00Z");
    private static final TaskHandle A = new TaskHandle("a");
    private static final TaskHandle B = new TaskHandle("b");
    private static final TaskHandle C = new TaskHandle("c");
    private static final TaskHandle D = new TaskHandle("d");

    private final DependencyCompletionEvaluator evaluator = new DependencyCompletionEvaluator();

    @Test
    void passesWhenThePrerequisiteSucceedsBeforeTheGrant() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), completed(A, SUCCEEDED), grant(C));

        InvariantResult result = evaluate(history);

        assertEquals("INV-007", result.invariant().invariantId());
        assertEquals(PASS, result.status());
        assertEquals(ids(history), result.evidenceEventIds());
    }

    @Test
    void requiresAllConfiguredPrerequisitesToSucceedBeforeExecution() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 2), requires(C, B, 2),
                completed(B, SUCCEEDED), observed(A, SUCCEEDED), grant(C));

        InvariantResult result = evaluate(history);

        assertEquals(PASS, result.status());
        assertEquals(ids(history), result.evidenceEventIds());
    }

    @Test
    void laterSuccessAndAnotherGrantCannotUndoAnEarlyStart() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), grant(C), completed(A, SUCCEEDED), grant(C));

        assertEquals(FAIL, evaluate(history).status());
    }

    @Test
    void failsWhenOnePrerequisiteSucceedsAndTheOtherCompletesAfterTheGrant() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 2), requires(C, B, 2),
                completed(A, SUCCEEDED), grant(C), completed(B, SUCCEEDED));

        assertEquals(FAIL, evaluate(history).status());
    }

    @Test
    void failsWhenAnotherPrerequisiteIsStillRunningAfterTheGrant() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 2), requires(C, B, 2),
                completed(A, SUCCEEDED), grant(C), observed(B, RUNNING));

        assertEquals(FAIL, evaluate(history).status());
    }

    @ParameterizedTest
    @EnumSource(value = TaskState.class, names = {"FAILED", "CANCELLED"})
    void failsWhenAPrerequisiteEndsUnsuccessfullyBeforeExecution(TaskState state) {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), completed(A, state), grant(C));

        assertEquals(FAIL, evaluate(history).status());
    }

    @Test
    void isInconclusiveWithoutADeclaration() {
        assertEquals(INCONCLUSIVE, evaluate(List.of(completed(A, SUCCEEDED), grant(C))).status());
    }

    @Test
    void repeatedDeclarationsCannotFillInAMissingDependency() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 2), requires(C, A, 2),
                completed(A, SUCCEEDED), grant(C));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void inconsistentConfiguredCountsAreInconclusive() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), requires(C, B, 2),
                completed(A, SUCCEEDED), completed(B, SUCCEEDED), grant(C));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void aDeclarationFirstObservedAfterTheGrantCannotEstablishTheStartConditions() {
        List<ReliabilityEvent> history = List.of(completed(A, SUCCEEDED), grant(C), requires(C, A, 1));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void missingPrerequisiteEvidenceIsInconclusiveEvenWhenAnotherPrerequisiteSucceeded() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 2), requires(C, B, 2), completed(A, SUCCEEDED), grant(C));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void aLaterReadOfSuccessCannotDateTheCompletion() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), grant(C), observed(A, SUCCEEDED));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void completionWithoutAResultCannotEstablishSuccess() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), taskEvent(TASK_COMPLETED, A), grant(C));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void aTerminalSnapshotWithAnActiveClaimIsAmbiguous() {
        Claim claim = new Claim(A, "active", "worker", 0);
        TaskSnapshot inconsistent = new TaskSnapshot(A, SUCCEEDED, Optional.of(claim), Map.of(), Optional.empty());
        ReliabilityEvent success = ReliabilityEvent.create(SCENARIO, TASK_SNAPSHOT_OBSERVED, TIME,
                Optional.of(A), Optional.empty(), "Inconsistent state", inconsistent);

        assertEquals(INCONCLUSIVE, evaluate(List.of(requires(C, A, 1), success, grant(C))).status());
    }

    @Test
    void aRepeatedCompletionAfterTheGrantDoesNotMoveTheFirstSuccess() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), completed(A, SUCCEEDED),
                grant(C), completed(A, SUCCEEDED));

        assertEquals(PASS, evaluate(history).status());
    }

    @Test
    void conflictingTerminalObservationsAreInconclusive() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), completed(A, FAILED),
                completed(A, SUCCEEDED), grant(C));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void taskSubmissionAloneDoesNotEstablishExecution() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), taskEvent(TASK_SUBMITTED, C), completed(A, SUCCEEDED));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void submissionCanPrecedeSuccessWhenExecutionIsGrantedAfterward() {
        List<ReliabilityEvent> history = List.of(taskEvent(TASK_SUBMITTED, C), requires(C, A, 1),
                completed(A, SUCCEEDED), grant(C));

        assertEquals(PASS, evaluate(history).status());
    }

    @Test
    void aGrantWithoutAClaimCannotProveExecution() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), completed(A, SUCCEEDED), taskEvent(CLAIM_ACQUIRED, C));

        assertEquals(INCONCLUSIVE, evaluate(history).status());
    }

    @Test
    void duplicateDeclarationsOfTheSameRelationshipAreSafe() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), requires(C, A, 1), completed(A, SUCCEEDED), grant(C));

        assertEquals(PASS, evaluate(history).status());
    }

    @Test
    void duplicateEventIdsAreProcessedOnceAtTheirFirstRecordedPosition() {
        ReliabilityEvent declaration = requires(C, A, 1);
        ReliabilityEvent pending = observed(A, RUNNING);
        ReliabilityEvent success = completed(A, SUCCEEDED);
        ReliabilityEvent start = grant(C);
        List<ReliabilityEvent> history = List.of(declaration, declaration, pending, success, start, pending, success, start);

        InvariantResult result = evaluate(history);

        assertEquals(PASS, result.status());
        assertEquals(ids(List.of(declaration, pending, success, start)), result.evidenceEventIds());
    }

    @Test
    void conflictingObservationsWithOneEventIdCannotEstablishOrdering() {
        ReliabilityEvent success = completed(A, SUCCEEDED);
        ReliabilityEvent conflicting = new ReliabilityEvent(success.eventId(), SCENARIO, CLAIM_ACQUIRED, TIME,
                Optional.of(C), Optional.of(new Claim(C, "grant", "worker", 0)), "Grant");

        assertEquals(INCONCLUSIVE, evaluate(List.of(requires(C, A, 1), success, conflicting)).status());
    }

    @Test
    void ignoresOtherTasksAndScenarios() {
        ReliabilityEvent declaration = requires(C, A, 1);
        ReliabilityEvent success = completed(A, SUCCEEDED);
        ReliabilityEvent start = grant(C);
        ReliabilityEvent otherDeclaration = ReliabilityEvent.dependencyDeclared("other", TIME,
                new TaskDependency(C, B, 1), "Other scenario");
        ReliabilityEvent otherGrant = ReliabilityEvent.create("other", CLAIM_ACQUIRED, TIME, Optional.of(C),
                Optional.of(new Claim(C, "other", "worker", 0)), "Other scenario");
        List<ReliabilityEvent> history = List.of(declaration, otherDeclaration, otherGrant, completed(B, FAILED),
                grant(D), success, start);

        InvariantResult result = evaluate(history);

        assertEquals(PASS, result.status());
        assertEquals(ids(List.of(declaration, success, start)), result.evidenceEventIds());
    }

    @Test
    void preservesRecordingOrderAcrossReversedTimestamps() {
        ReliabilityEvent declaration = ReliabilityEvent.dependencyDeclared(SCENARIO, TIME.plusSeconds(2),
                new TaskDependency(C, A, 1), "Configured");
        ReliabilityEvent success = ReliabilityEvent.create(SCENARIO, TASK_COMPLETED, TIME.plusSeconds(1),
                Optional.of(A), Optional.empty(), "Succeeded", snapshot(A, SUCCEEDED));
        List<ReliabilityEvent> history = List.of(declaration, success, grant(C));

        InvariantResult result = evaluate(history);

        assertEquals(PASS, result.status());
        assertEquals(ids(history), result.evidenceEventIds());
    }

    @Test
    void unsupportedCapabilityIsExplicit() {
        InvariantResult result = evaluator.evaluate(List.of(), SCENARIO, C, false);

        assertEquals(UNSUPPORTED, result.status());
        assertTrue(result.evidenceEventIds().isEmpty());
        assertEquals(INCONCLUSIVE, evaluate(List.of()).status());
    }

    @Test
    void evaluatesEachDownstreamTaskAgainstItsOwnDependencies() {
        List<ReliabilityEvent> history = List.of(requires(C, A, 1), requires(D, B, 1), completed(A, SUCCEEDED),
                completed(B, CANCELLED), grant(C), grant(D));

        assertEquals(PASS, evaluator.evaluate(history, SCENARIO, C, true).status());
        assertEquals(FAIL, evaluator.evaluate(history, SCENARIO, D, true).status());
    }

    private InvariantResult evaluate(List<ReliabilityEvent> history) {
        return evaluator.evaluate(history, SCENARIO, C, true);
    }

    private static ReliabilityEvent requires(TaskHandle downstream, TaskHandle prerequisite, int count) {
        return ReliabilityEvent.dependencyDeclared(SCENARIO, TIME,
                new TaskDependency(downstream, prerequisite, count), "Configured dependency");
    }

    private static ReliabilityEvent grant(TaskHandle task) {
        Claim claim = new Claim(task, UUID.randomUUID().toString(), "worker", 0);
        return ReliabilityEvent.create(SCENARIO, CLAIM_ACQUIRED, TIME, Optional.of(task), Optional.of(claim), "Started");
    }

    private static ReliabilityEvent taskEvent(EventType type, TaskHandle task) {
        return ReliabilityEvent.create(SCENARIO, type, TIME, Optional.of(task), Optional.empty(), type.name());
    }

    private static ReliabilityEvent completed(TaskHandle task, TaskState state) {
        return ReliabilityEvent.create(SCENARIO, TASK_COMPLETED, TIME,
                Optional.of(task), Optional.empty(), "Completed", snapshot(task, state));
    }

    private static ReliabilityEvent observed(TaskHandle task, TaskState state) {
        return ReliabilityEvent.create(SCENARIO, TASK_SNAPSHOT_OBSERVED, TIME,
                Optional.of(task), Optional.empty(), "Stored state", snapshot(task, state));
    }

    private static TaskSnapshot snapshot(TaskHandle task, TaskState state) {
        return new TaskSnapshot(task, state, Optional.empty(), Map.of(), Optional.empty());
    }

    private static List<UUID> ids(List<ReliabilityEvent> history) {
        return history.stream().map(ReliabilityEvent::eventId).toList();
    }
}
