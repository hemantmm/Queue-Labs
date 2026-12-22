package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
import core.invariants.CurrentOwnerCompletionEvaluator;
import core.invariants.InvariantResult;
import core.invariants.SupersededHeartbeatEvaluator;
import core.model.Claim;
import core.model.OperationResult;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static core.adapters.AdapterCapabilities.Capability.CLAIM_OBSERVATION;
import static core.adapters.AdapterCapabilities.Capability.EVIDENCE_COLLECTION;
import static core.adapters.AdapterCapabilities.Capability.OWNERSHIP_FENCING;
import static core.adapters.AdapterCapabilities.Capability.TASK_OBSERVATION;
import static core.adapters.AdapterCapabilities.Capability.TASK_SUBMISSION;
import static core.events.EventType.CLAIM_ACQUIRED;
import static core.events.EventType.COMPLETION_ACCEPTED;
import static core.events.EventType.COMPLETION_RECEIVED;
import static core.events.EventType.COMPLETION_REJECTED;
import static core.events.EventType.OWNERSHIP_REVOKED;
import static core.invariants.CurrentOwnerCompletionEvaluator.INVARIANT;
import static core.invariants.InvariantStatus.FAIL;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.invariants.InvariantStatus.UNSUPPORTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class ScenarioExecutionTest {
    private static final String ID = StaleWorkerCompletionScenario.ID;
    private static final String DESCRIPTION = "Check how the target handles a stale completion.";
    private static final Set<Capability> REQUIRED = Set.of(EVIDENCE_COLLECTION, OWNERSHIP_FENCING);
    private static final Scenario.Action COLLECT = (run, adapter, recorder) ->
            adapter.eventsForRun(run).forEach(recorder::record);
    private static final Scenario.Evaluator EVALUATE = new CurrentOwnerCompletionEvaluator()::evaluate;

    private final ScenarioExecution execution = new DefaultScenarioExecution();

    @Test
    void validatesInputsBeforeRunningTheAction() {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, EVALUATE);
        SystemAdapter untouched = () -> fail("Adapter accessed for a null scenario");

        assertThrows(NullPointerException.class, () -> execution.execute(null, untouched));
        assertThrows(NullPointerException.class, () -> execution.execute(scenario, null));
        assertThrows(NullPointerException.class, () -> execution.execute(scenario, () -> null));
    }

    @Test
    void readsCapabilitiesOncePerRunAndLeavesEvidenceCollectionToTheAction() throws InterruptedException {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, EVALUATE);
        var adapter = new SystemAdapter() {
            int capabilityReads;
            int evidenceReads;

            @Override
            public AdapterCapabilities capabilities() {
                return new AdapterCapabilities(++capabilityReads == 1 ? REQUIRED : Set.of());
            }

            @Override
            public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
                assertEquals(ID, run.scenarioId());
                evidenceReads++;
                return List.of();
            }
        };

        assertEquals(INCONCLUSIVE, execution.execute(scenario, adapter).invariantResult().status());
        assertEquals(1, adapter.capabilityReads);
        assertEquals(1, adapter.evidenceReads);
        assertEquals(UNSUPPORTED, execution.execute(scenario, adapter).invariantResult().status());
        assertEquals(2, adapter.capabilityReads);
        assertEquals(1, adapter.evidenceReads);
    }

    @Test
    void isolatesRepeatedRunsAndExcludesOtherScenariosBeforeEvaluation() throws InterruptedException {
        EventRecorder shared = new EventRecorder();
        Scenario.Action record = (run, adapter, recorder) -> {
            assertTrue(recorder.events().isEmpty());
            shared.record(ReliabilityEvent.create(new ScenarioRun("other", run.executionId()), CLAIM_ACQUIRED,
                    Instant.EPOCH, Optional.empty(), Optional.empty(), "Unrelated claim"));
            shared.record(ReliabilityEvent.create(ID, CLAIM_ACQUIRED, Instant.EPOCH,
                    Optional.empty(), Optional.empty(), "Unknown execution"));
            history(run, new TaskHandle("task-1"), COMPLETION_REJECTED).forEach(shared::record);
            shared.events().forEach(recorder::record);
        };
        Scenario scenario = new Scenario(ID, DESCRIPTION, Set.of(OWNERSHIP_FENCING), record, INVARIANT,
                (history, supported) -> {
                    assertEquals(5, history.size());
                    return EVALUATE.evaluate(history, supported);
                });
        SystemAdapter adapter = () -> new AdapterCapabilities(Set.of(OWNERSHIP_FENCING));

        ScenarioResult first = execution.execute(scenario, adapter);
        ScenarioResult second = execution.execute(scenario, adapter);

        assertNotEquals(first.executionId(), second.executionId());
        assertEquals(shared.eventsForRun(first.run()), first.events());
        assertEquals(shared.eventsForRun(second.run()), second.events());
        assertEquals(PASS, first.invariantResult().status());
        assertEquals(PASS, second.invariantResult().status());
    }

    @Test
    void sameScenarioAndEvaluatorUseEachAdaptersOwnEvidenceInRecordingOrder() throws InterruptedException {
        Scenario scenario = submittingScenario(COLLECT);
        Target rejecting = new Target(COMPLETION_REJECTED);
        Target accepting = new Target(COMPLETION_ACCEPTED);

        ScenarioResult first = execution.execute(scenario, rejecting);
        ScenarioResult second = execution.execute(scenario, accepting);

        assertEquals(ID, first.scenarioId());
        assertEquals(INVARIANT, first.invariantResult().invariant());
        assertEquals(PASS, first.invariantResult().status());
        assertEquals(rejecting.observations.events(), first.events());
        assertEquals(first.events().stream().map(ReliabilityEvent::eventId).toList(),
                first.invariantResult().evidenceEventIds());
        assertEquals(FAIL, second.invariantResult().status());
        assertEquals(accepting.observations.events(), second.events());
    }

    @Test
    void delayedEvidenceFromAnEarlierExecutionCannotSupplyAMissingVerdict() throws InterruptedException {
        Target adapter = new Target(COMPLETION_ACCEPTED);
        ScenarioResult previous = execution.execute(submittingScenario(COLLECT), adapter);
        assertEquals(FAIL, previous.invariantResult().status());

        Scenario later = new Scenario(ID, DESCRIPTION, REQUIRED,
                (run, target, recorder) -> previous.events().forEach(recorder::record), INVARIANT, EVALUATE);
        ScenarioResult result = execution.execute(later, adapter);

        assertNotEquals(previous.executionId(), result.executionId());
        assertTrue(result.events().isEmpty());
        assertTrue(result.invariantResult().evidenceEventIds().isEmpty());
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
    }

    @Test
    void concurrentRunsOnOneAdapterKeepOppositeVerdictsAndCitationsSeparate() throws Exception {
        Target target = new Target(COMPLETION_ACCEPTED, COMPLETION_REJECTED);
        CountDownLatch submitted = new CountDownLatch(2);
        Scenario scenario = submittingScenario((run, adapter, recorder) -> {
            submitted.countDown();
            assertTrue(submitted.await(5, TimeUnit.SECONDS));
            COLLECT.perform(run, adapter, recorder);
        });

        List<ScenarioResult> results = executeConcurrently(scenario, target);
        assertEquals(10, target.observations.eventsForScenario(ID).size());
        for (ScenarioResult result : results) {
            assertEquals(5, result.events().size());
            assertEquals(target.observations.eventsForRun(result.run()), result.events());
            assertEquals(result.events().stream().map(ReliabilityEvent::eventId).toList(),
                    result.invariantResult().evidenceEventIds());
        }
    }

    @Test
    void concurrentRunsCanObserveTheSameHandleWithoutSharingStateOrClaims() throws Exception {
        TaskHandle task = new TaskHandle("shared-task");
        Target target = new Target(COMPLETION_ACCEPTED, COMPLETION_REJECTED);
        CountDownLatch submitted = new CountDownLatch(2);
        Scenario scenario = new Scenario(ID, DESCRIPTION, Set.of(TASK_SUBMISSION, TASK_OBSERVATION,
                CLAIM_OBSERVATION, EVIDENCE_COLLECTION, OWNERSHIP_FENCING), (run, adapter, recorder) -> {
            adapter.submitTask(run, task);
            submitted.countDown();
            assertTrue(submitted.await(5, TimeUnit.SECONDS));

            COLLECT.perform(run, adapter, recorder);
            TaskSnapshot state = adapter.observeTask(run, task);
            Optional<Claim> claim = adapter.awaitClaim(run, task, Duration.ofMillis(1));
            assertEquals(task, state.task());
            assertEquals(state.activeClaim(), claim);
            if (recorder.events().getLast().type() == COMPLETION_REJECTED) {
                assertEquals(TaskState.RUNNING, state.state());
                assertEquals(Optional.of(replacementClaim(task)), claim);
            } else {
                assertEquals(TaskState.SUCCEEDED, state.state());
                assertTrue(claim.isEmpty());
            }
        }, INVARIANT, EVALUATE);

        executeConcurrently(scenario, target);
    }

    private List<ScenarioResult> executeConcurrently(Scenario scenario, Target target) throws Exception {
        try (var pool = Executors.newFixedThreadPool(2)) {
            var a = pool.submit(() -> execution.execute(scenario, target));
            var b = pool.submit(() -> execution.execute(scenario, target));
            ScenarioResult first = a.get(10, TimeUnit.SECONDS);
            ScenarioResult second = b.get(10, TimeUnit.SECONDS);
            assertNotEquals(first.executionId(), second.executionId());
            assertEquals(Set.of(PASS, FAIL), Set.of(first.invariantResult().status(), second.invariantResult().status()));
            return List.of(first, second);
        }
    }

    @Test
    void directEvaluationRejectsMismatchedEvidenceBeforeCallingTheEvaluator() {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT,
                (events, supported) -> fail("Foreign evidence reached the evaluator"));
        ScenarioRun run = ScenarioRun.start(ID);
        AdapterCapabilities capabilities = new AdapterCapabilities(REQUIRED);
        List<ReliabilityEvent> foreign = history(ScenarioRun.start(ID), new TaskHandle("task"), COMPLETION_ACCEPTED);

        assertThrows(IllegalArgumentException.class, () -> scenario.evaluate(run, capabilities, foreign));
        assertThrows(IllegalArgumentException.class,
                () -> scenario.evaluate(new ScenarioRun("other", run.executionId()), capabilities, List.of()));
    }

    @Test
    void missingCapabilitySkipsActionAndEvaluator() throws InterruptedException {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED,
                (run, adapter, recorder) -> fail("Unsupported action ran"), INVARIANT,
                (history, supported) -> fail("Unsupported experiment was evaluated"));
        SystemAdapter adapter = () -> new AdapterCapabilities(Set.of(OWNERSHIP_FENCING));

        ScenarioResult result = execution.execute(scenario, adapter);

        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(result.invariantResult().explanation().contains(EVIDENCE_COLLECTION.name()));
        assertEquals(ID, result.scenarioId());
        assertNotEquals(result.executionId(), execution.execute(scenario, adapter).executionId());
        assertTrue(result.events().isEmpty());
    }

    @Test
    void missingCapabilityOverridesAnEvaluatorThatWouldPassWithoutSupport() throws InterruptedException {
        Scenario.Evaluator alwaysPass = (history, supported) -> new InvariantResult(
                INVARIANT, PASS, "Always passes", List.of());
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, alwaysPass);
        SystemAdapter adapter = () -> new AdapterCapabilities(Set.of(OWNERSHIP_FENCING));

        assertEquals(PASS, alwaysPass.evaluate(List.of(), false).status());
        ScenarioResult result = execution.execute(scenario, adapter);

        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertEquals(INVARIANT, result.invariantResult().invariant());
        assertTrue(result.invariantResult().evidenceEventIds().isEmpty());
        assertTrue(result.events().isEmpty());
    }

    @Test
    void supportedRunWithoutObservationsIsInconclusive() throws InterruptedException {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, EVALUATE);
        ScenarioResult result = execution.execute(scenario, new Target(COMPLETION_REJECTED));

        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertTrue(result.events().isEmpty());
    }

    @Test
    void rejectsAnEvaluatorBoundToADifferentInvariant() {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT,
                new SupersededHeartbeatEvaluator()::evaluate);

        assertThrows(IllegalStateException.class, () -> scenario.evaluate(ScenarioRun.start(ID),
                new AdapterCapabilities(REQUIRED), List.of()));
    }

    @Test
    void interruptionPropagatesWithoutEvaluation() {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED,
                (run, adapter, recorder) -> { throw new InterruptedException(); }, INVARIANT,
                (history, supported) -> fail("Interrupted run was evaluated"));

        assertThrows(InterruptedException.class, () -> execution.execute(scenario, new Target(COMPLETION_REJECTED)));
    }

    @Test
    void requirementsAreImmutableAndOnlyExplicitCapabilitiesAreRequired() {
        Set<Capability> required = EnumSet.copyOf(REQUIRED);
        Scenario scenario = new Scenario(ID, DESCRIPTION, required, COLLECT, INVARIANT, EVALUATE);
        required.clear();

        assertEquals(REQUIRED, scenario.requiredCapabilities());
        assertThrows(UnsupportedOperationException.class, () -> scenario.requiredCapabilities().clear());
        assertFalse(scenario.isSupportedBy(new AdapterCapabilities(Set.of(EVIDENCE_COLLECTION))));
        assertFalse(scenario.isSupportedBy(new AdapterCapabilities(Set.of(OWNERSHIP_FENCING))));
        assertTrue(scenario.isSupportedBy(new AdapterCapabilities(REQUIRED)));
        assertTrue(scenario.isSupportedBy(new AdapterCapabilities(EnumSet.allOf(Capability.class))));
        assertThrows(NullPointerException.class, () -> scenario.isSupportedBy(null));
    }

    @Test
    void rejectsIncompleteScenarioDefinitions() {
        assertThrows(NullPointerException.class, () -> new Scenario(null, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, null, REQUIRED, COLLECT, INVARIANT, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, DESCRIPTION, null, COLLECT, INVARIANT, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, DESCRIPTION, REQUIRED, null, INVARIANT, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, null, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, null));
        assertThrows(IllegalArgumentException.class,
                () -> new Scenario(" ", DESCRIPTION, REQUIRED, COLLECT, INVARIANT, EVALUATE));
        assertThrows(IllegalArgumentException.class, () -> new Scenario(ID, "\t", REQUIRED, COLLECT, INVARIANT, EVALUATE));
    }

    private static Scenario submittingScenario(Scenario.Action collect) {
        return new Scenario(ID, DESCRIPTION, Set.of(TASK_SUBMISSION, EVIDENCE_COLLECTION, OWNERSHIP_FENCING),
                (run, adapter, recorder) -> {
                    adapter.submitTask(run, new TaskHandle(run.executionId().toString()));
                    collect.perform(run, adapter, recorder);
                }, INVARIANT, EVALUATE);
    }

    private static final class Target implements SystemAdapter {
        private record RunTask(ScenarioRun run, TaskHandle task) {}

        private final EventRecorder observations = new EventRecorder();
        private final Map<RunTask, TaskSnapshot> states = new ConcurrentHashMap<>();
        private final AtomicInteger submissions = new AtomicInteger();
        private final List<EventType> outcomes;

        Target(EventType... outcomes) {
            this.outcomes = List.of(outcomes);
        }

        @Override
        public AdapterCapabilities capabilities() {
            return new AdapterCapabilities(Set.of(TASK_SUBMISSION, TASK_OBSERVATION, CLAIM_OBSERVATION,
                    EVIDENCE_COLLECTION, OWNERSHIP_FENCING));
        }

        @Override
        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            EventType outcome = outcomes.get(submissions.getAndIncrement());
            history(run, task, outcome).forEach(observations::record);
            TaskSnapshot snapshot = outcome == COMPLETION_REJECTED
                    ? new TaskSnapshot(task, TaskState.RUNNING, Optional.of(replacementClaim(task)), Map.of(), Optional.empty())
                    : new TaskSnapshot(task, TaskState.SUCCEEDED, Optional.empty(), Map.of(), Optional.empty());
            states.put(new RunTask(run, task), snapshot);
            return new OperationResult(OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        @Override
        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            return states.get(new RunTask(run, task));
        }

        @Override
        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            return observeTask(run, task).activeClaim();
        }

        @Override
        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            return observations.eventsForRun(run);
        }
    }

    private static Claim replacementClaim(TaskHandle task) {
        return new Claim(task, "grant-2", "worker-b", 1);
    }

    private static List<ReliabilityEvent> history(ScenarioRun run, TaskHandle task, EventType outcome) {
        Claim original = new Claim(task, "grant-1", "worker-a", 0);
        Claim replacement = replacementClaim(task);
        return List.of(event(run, CLAIM_ACQUIRED, original, 5), event(run, OWNERSHIP_REVOKED, original, 4),
                event(run, CLAIM_ACQUIRED, replacement, 3), event(run, COMPLETION_RECEIVED, original, 2),
                event(run, outcome, original, 1));
    }

    private static ReliabilityEvent event(ScenarioRun run, EventType type, Claim claim, int second) {
        return ReliabilityEvent.create(run, type, Instant.ofEpochSecond(second),
                Optional.empty(), Optional.of(claim), type.name());
    }
}
