package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.OperationResult;
import core.model.ScenarioRun;
import core.model.TaskDependency;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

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
import java.util.concurrent.atomic.AtomicReference;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.failures.FailureType.BLOCK_COMPLETION;
import static core.invariants.InvariantStatus.*;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

class DependencyCompletionScenarioTest {
    private static final TaskHandle A = new TaskHandle("source");
    private static final TaskHandle B = new TaskHandle("dependent");
    private static final TaskDependency EDGE = new TaskDependency(B, A, 1);
    private static final Claim FIRST = new Claim(A, "grant-a", "worker-a", 0);
    private static final Claim NEXT = new Claim(B, "grant-b", "worker-b", 0);
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final Scenario SCENARIO = DependencyCompletionScenario.create(EDGE, TIMEOUT);

    private enum Mode {
        NORMAL, EARLY, EARLY_WAIT_ONLY, FAILED_ALLOWED, FAILED_BLOCKED, CANCELLED_ALLOWED,
        NO_DECLARATION, WRONG_EDGE, INCOMPLETE, CONFLICTING_STATES, DUPLICATES, CONFLICTING_ID,
        NO_RESULT, NO_GRANT, NO_PENDING, MISSED_PROBE, SNAPSHOT_ONLY, GRANT_THEN_COMPLETION, GRANT_THEN_READ,
        INTERRUPT, THROW, CONCURRENT
    }

    private static ScenarioResult execute(Target target) throws InterruptedException {
        var result = new DefaultScenarioExecution(target.controls()).execute(SCENARIO, target);
        assertTrue(target.blocked.isEmpty());
        assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
        return result;
    }

    @Test
    void observesBlockingThenSuccessThenTheFirstDownstreamGrant() throws InterruptedException {
        var target = new Target(Mode.NORMAL);
        assertEquals(target.operations, SCENARIO.requiredCapabilities());
        assertEquals(Set.of(BLOCK_COMPLETION), SCENARIO.requiredFailureTypes());
        var result = execute(target);
        assertEquals("INV-007", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        var events = result.events();
        assertEquals(List.of(TASK_SUBMITTED, TASK_SUBMITTED, DEPENDENCY_DECLARED, CLAIM_ACQUIRED,
                TASK_SNAPSHOT_OBSERVED, TASK_SNAPSHOT_OBSERVED, TASK_SNAPSHOT_OBSERVED,
                COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_ACCEPTED, TASK_COMPLETED,
                TASK_SNAPSHOT_OBSERVED, CLAIM_ACQUIRED, TASK_SNAPSHOT_OBSERVED),
                events.stream().map(ReliabilityEvent::type).toList());
        assertEquals(EDGE, events.get(2).dependency().orElseThrow());
        assertEquals(FIRST, events.get(3).claim().orElseThrow());
        assertEquals(snapshot(B, PENDING), events.get(5).taskSnapshot().orElseThrow());
        assertEquals(snapshot(A, RUNNING), events.get(6).taskSnapshot().orElseThrow());
        assertEquals(snapshot(A, SUCCEEDED), events.get(10).taskSnapshot().orElseThrow());
        assertEquals(NEXT, events.get(12).claim().orElseThrow());
        assertEquals(List.of(2, 4, 5, 6, 10, 11, 12, 13).stream().map(i -> events.get(i).eventId()).toList(),
                result.invariantResult().evidenceEventIds());
        assertEquals(2, target.runs.get(result.run()).probes);
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"EARLY", "EARLY_WAIT_ONLY", "GRANT_THEN_COMPLETION",
            "FAILED_ALLOWED", "CANCELLED_ALLOWED"})
    void failsOnPrematureOrForbiddenExecution(Mode mode) throws InterruptedException {
        var result = execute(new Target(mode));
        assertEquals(FAIL, result.invariantResult().status());
        assertTrue(result.events().stream().anyMatch(e -> e.type() == CLAIM_ACQUIRED
                && e.claim().equals(Optional.of(NEXT))));
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"FAILED_BLOCKED", "NO_DECLARATION", "WRONG_EDGE", "INCOMPLETE",
            "CONFLICTING_STATES", "NO_RESULT", "NO_GRANT", "NO_PENDING", "MISSED_PROBE",
            "GRANT_THEN_READ", "CONFLICTING_ID"})
    void incompleteOrContradictoryEvidenceCannotEstablishEnforcement(Mode mode) throws InterruptedException {
        assertEquals(INCONCLUSIVE, execute(new Target(mode)).invariantResult().status());
    }

    @Test
    void independentSuccessReadBeforeTheGrantSuffices() throws InterruptedException {
        var result = execute(new Target(Mode.SNAPSHOT_ONLY));
        assertEquals(PASS, result.invariantResult().status());
        assertTrue(result.events().stream().noneMatch(e -> e.type() == TASK_COMPLETED));
    }

    @Test
    void repeatedEventsAndRepeatedDeclarationsPreserveEvidenceOrder() throws InterruptedException {
        var result = execute(new Target(Mode.DUPLICATES));
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(2, result.events().stream().filter(e -> e.type() == DEPENDENCY_DECLARED).count());
        assertEquals(1, result.events().stream().filter(e -> e.type() == TASK_COMPLETED).count());
        assertEquals(result.events().size(), result.events().stream().map(ReliabilityEvent::eventId).distinct().count());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "TASK_OBSERVATION",
            "COMPLETION_SUBMISSION", "EVIDENCE_COLLECTION"})
    void missingOperationSkipsBothSubmissions(Capability missing) throws InterruptedException {
        var target = new Target(Mode.NORMAL);
        target.operations.remove(missing);
        assertEquals(UNSUPPORTED, execute(target).invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @Test
    void missingControlSkipsBothSubmissions() throws InterruptedException {
        var target = new Target(Mode.NORMAL);
        var result = new DefaultScenarioExecution().execute(SCENARIO, target);
        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @Test
    void validatesTheSingleDependencyExperiment() {
        assertThrows(IllegalArgumentException.class, () -> DependencyCompletionScenario.create(A, A, TIMEOUT));
        assertThrows(IllegalArgumentException.class, () -> DependencyCompletionScenario.create(A, B, Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> DependencyCompletionScenario.create(new TaskDependency(B, A, 2), TIMEOUT));
    }

    @Test
    void concurrentRunsShareBothHandlesAndGrantsButKeepOppositeVerdicts() throws Exception {
        var target = new Target(Mode.CONCURRENT);
        var runner = new DefaultScenarioExecution(target.controls());
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(() -> runner.execute(SCENARIO, target));
            var second = pool.submit(() -> runner.execute(SCENARIO, target));
            var results = List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
            assertNotEquals(results.getFirst().run(), results.getLast().run());
            for (var result : results) {
                assertEquals(result.run().equals(target.early.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
        assertTrue(target.blocked.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"INTERRUPT", "THROW"})
    void abortedProbeReleasesControlWithoutSubmittingCompletion(Mode mode) {
        var target = new Target(mode);
        if (mode == Mode.INTERRUPT) {
            assertThrows(InterruptedException.class, () -> execute(target));
        } else {
            assertThrows(IllegalStateException.class, () -> execute(target));
        }
        assertTrue(target.blocked.isEmpty());
        assertTrue(target.runs.values().stream().noneMatch(r -> r.requested));
    }

    private static TaskSnapshot snapshot(TaskHandle task, TaskState state) {
        return new TaskSnapshot(task, state, state == RUNNING ? Optional.of(task.equals(A) ? FIRST : NEXT)
                : Optional.empty(), Map.of(), Optional.empty());
    }

    private static final class Execution {
        TaskState source = PENDING;
        boolean submitted, granted, requested;
        int probes;
    }

    private static final class Target implements SystemAdapter {
        final Mode mode;
        final Set<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                COMPLETION_SUBMISSION, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, Execution> runs = new ConcurrentHashMap<>();
        final Set<FailureTarget> blocked = ConcurrentHashMap.newKeySet();
        final AtomicReference<ScenarioRun> early = new AtomicReference<>();
        final CountDownLatch barrier = new CountDownLatch(2);
        final EventRecorder history = new EventRecorder();

        Target(Mode mode) {
            this.mode = mode;
        }

        FailureInjector controls() {
            return FailureInjector.of(Map.of(BLOCK_COMPLETION, target -> {
                assertEquals(new FailureTarget(target.run(), FIRST), target);
                assertTrue(blocked.add(target));
                return () -> assertTrue(blocked.remove(target));
            }));
        }

        @Override
        public AdapterCapabilities capabilities() {
            return new AdapterCapabilities(operations);
        }

        @Override
        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            if (task.equals(A)) {
                assertNull(runs.putIfAbsent(run, new Execution()));
                if (mode == Mode.CONCURRENT) {
                    early.compareAndSet(null, run);
                }
            } else {
                assertEquals(B, task);
                runs.get(run).submitted = true;
                var edge = switch (mode) {
                    case WRONG_EDGE -> new TaskDependency(B, new TaskHandle("other"), 1);
                    case INCOMPLETE -> new TaskDependency(B, A, 2);
                    default -> EDGE;
                };
                if (mode != Mode.NO_DECLARATION) {
                    var declaration = ReliabilityEvent.dependencyDeclared(run, Instant.EPOCH, edge, "Requires success");
                    publish(declaration);
                    if (mode == Mode.DUPLICATES) {
                        publish(ReliabilityEvent.dependencyDeclared(run, Instant.EPOCH, edge, "Repeated declaration"));
                    }
                    if (mode == Mode.CONFLICTING_ID) {
                        history.record(new ReliabilityEvent(declaration.eventId(), run.scenarioId(), DEPENDENCY_DECLARED,
                                Instant.EPOCH, Optional.of(B), Optional.empty(), "Conflicting count", Optional.empty(),
                                Optional.empty(), Optional.of(new TaskDependency(B, A, 2)), Optional.of(run.executionId())));
                    }
                }
            }
            return new OperationResult(OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        @Override
        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) throws InterruptedException {
            assertEquals(TIMEOUT, timeout);
            var execution = runs.get(run);
            assertTrue(execution.submitted);
            if (task.equals(A)) {
                execution.source = RUNNING;
                return Optional.of(FIRST);
            }
            assertEquals(B, task);
            execution.probes++;
            if (execution.probes == 1) {
                assertTrue(blocked.contains(new FailureTarget(run, FIRST)));
                assertEquals(RUNNING, execution.source);
                if (mode == Mode.INTERRUPT) {
                    throw new InterruptedException();
                }
                if (mode == Mode.THROW) {
                    throw new IllegalStateException("Probe failed");
                }
                if (mode == Mode.CONCURRENT) {
                    barrier.countDown();
                    assertTrue(barrier.await(5, TimeUnit.SECONDS));
                }
                if (mode == Mode.EARLY || mode == Mode.EARLY_WAIT_ONLY || run.equals(early.get())) {
                    grant(run);
                }
                if (mode == Mode.MISSED_PROBE) {
                    execution.source = SUCCEEDED;
                    completed(run, SUCCEEDED);
                }
            } else if (!execution.granted && mode != Mode.NO_GRANT && mode != Mode.FAILED_BLOCKED) {
                grant(run);
            }
            return execution.granted ? Optional.of(NEXT) : Optional.empty();
        }

        private void grant(ScenarioRun run) {
            runs.get(run).granted = true;
            if (mode != Mode.EARLY_WAIT_ONLY) {
                publish(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH, Optional.of(B),
                        Optional.of(NEXT), "Downstream grant"));
            }
        }

        @Override
        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var execution = runs.get(run);
            if (task.equals(A)) {
                return snapshot(A, execution.source);
            }
            assertEquals(B, task);
            assertTrue(blocked.contains(new FailureTarget(run, FIRST)));
            return snapshot(B, mode == Mode.NO_PENDING ? UNKNOWN : execution.granted ? RUNNING : PENDING);
        }

        @Override
        public void submitCompletion(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout) {
            var execution = runs.get(run);
            assertFalse(blocked.contains(new FailureTarget(run, FIRST)));
            assertEquals(FIRST, claim);
            assertEquals(snapshot(A, SUCCEEDED), request.proposedResult());
            assertEquals(1, execution.probes);
            execution.requested = true;
            publish(ReliabilityEvent.completion(run, COMPLETION_RECEIVED, Instant.EPOCH, claim, request,
                    Optional.of(snapshot(A, RUNNING)), "Request received"));
            var outcome = switch (mode) {
                case FAILED_ALLOWED, FAILED_BLOCKED -> FAILED;
                case CANCELLED_ALLOWED -> CANCELLED;
                case NO_RESULT -> UNKNOWN;
                default -> SUCCEEDED;
            };
            boolean rejected = outcome == FAILED || outcome == CANCELLED;
            publish(ReliabilityEvent.completion(run, rejected ? COMPLETION_REJECTED : COMPLETION_ACCEPTED,
                    Instant.EPOCH, claim, request, Optional.empty(), "Request processed"));
            if (mode == Mode.GRANT_THEN_COMPLETION || mode == Mode.GRANT_THEN_READ) {
                grant(run);
            }
            if (mode == Mode.CONFLICTING_STATES) {
                completed(run, FAILED);
            }
            execution.source = outcome;
            if (mode != Mode.NO_RESULT && mode != Mode.SNAPSHOT_ONLY && mode != Mode.GRANT_THEN_READ) {
                completed(run, execution.source);
            }
        }

        private void completed(ScenarioRun run, TaskState state) {
            publish(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH.plusSeconds(1), Optional.of(A),
                    Optional.of(FIRST), "Stored completion", snapshot(A, state)));
        }

        private void publish(ReliabilityEvent event) {
            history.record(event);
            if (mode == Mode.DUPLICATES) {
                history.record(event);
            }
        }

        @Override
        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            return history.events(); // Include both runs to test defensive filtering.
        }
    }
}
