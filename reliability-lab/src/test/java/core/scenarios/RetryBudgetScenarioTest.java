package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.failures.FailureType;
import core.invariants.InvariantStatus;
import core.invariants.RetryBudgetEvaluator.AttemptBudget;
import core.invariants.RetryBudgetEvaluator.AttemptCounting;
import core.invariants.RetryBudgetEvaluator.AttemptNumbering;
import core.model.Claim;
import core.model.OperationResult;
import core.model.ScenarioRun;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.failures.FailureType.PAUSE_EXECUTION;
import static core.failures.FailureType.SUPPRESS_HEARTBEATS;
import static core.invariants.InvariantStatus.*;
import static core.invariants.RetryBudgetEvaluator.AttemptCounting.*;
import static core.invariants.RetryBudgetEvaluator.AttemptNumbering.*;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

class RetryBudgetScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private static AttemptBudget budget(int max, AttemptCounting counting) {
        return new AttemptBudget(max, ZERO_BASED, counting, Set.of(FAILED));
    }

    private static ScenarioResult execute(Target target, AttemptBudget budget, InvariantStatus expected)
            throws InterruptedException {
        var scenario = RetryBudgetScenario.create(TASK, budget, TIMEOUT);
        var result = new DefaultScenarioExecution(target.controls()).execute(scenario, target);
        assertEquals(expected, result.invariantResult().status());
        target.assertReleased();
        return result;
    }

    @Test
    void retrySucceedsWithBudgetRemaining() throws InterruptedException {
        var target = new Target(0, 1);
        target.terminal = SUCCEEDED;
        var budget = budget(3, PER_GRANT);
        var result = execute(target, budget, PASS);
        assertEquals("INV-006", result.invariantResult().invariant().invariantId());
        assertTrue(result.events().getFirst().detail().contains(budget.toString()));
        var events = result.events().subList(1, result.events().size());
        assertEquals(List.of(CLAIM_ACQUIRED, TASK_SNAPSHOT_OBSERVED, WORKER_FAILED, TASK_SNAPSHOT_OBSERVED,
                CLAIM_ACQUIRED, TASK_SNAPSHOT_OBSERVED), events.stream().map(ReliabilityEvent::type).toList());
        assertEquals(2, target.claimWaits.get());
        assertEquals(List.of("grant-0", "grant-1"), events.subList(0, events.size() - 1).stream()
                .filter(e -> e.type() == CLAIM_ACQUIRED).map(e -> e.claim().orElseThrow().ownershipId()).toList());
        assertEquals(List.of(RUNNING, PENDING, SUCCEEDED), events.stream()
                .flatMap(e -> e.taskSnapshot().stream()).map(TaskSnapshot::state).toList());
        assertTrue(events.getLast().taskSnapshot().orElseThrow().activeClaim().isEmpty());
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
        assertEquals(1, target.failed.size());
    }

    @ParameterizedTest
    @EnumSource(AttemptNumbering.class)
    void firstGrantConsumesTheOnlyAttempt(AttemptNumbering numbering) throws InterruptedException {
        int initial = numbering == ZERO_BASED ? 0 : 1;
        var budget = new AttemptBudget(1, numbering, PER_GRANT, Set.of(FAILED));
        execute(new Target(initial), budget, PASS);
        execute(new Target(initial, initial + 1), budget, FAIL);
    }

    @Test
    void exhaustionRequiresTheConfiguredTerminalState() throws InterruptedException {
        var budget = new AttemptBudget(3, ONE_BASED, PER_ATTEMPT_NUMBER, Set.of(CANCELLED));
        var target = new Target(1, 2, 3);
        target.terminal = CANCELLED;
        execute(target, budget, PASS);
        assertEquals(3, target.failed.size());
        assertEquals(3, target.claimWaits.get());
        execute(new Target(1, 2, 3), budget, INCONCLUSIVE);
    }

    @Test
    void aGrantAfterExhaustionSurvivesALaterTerminalSnapshot() throws InterruptedException {
        var target = new Target(0, 1);
        target.lateGrant = true;
        var result = execute(target, budget(2, PER_GRANT), FAIL);
        var events = result.events();
        var excess = events.get(events.size() - 2);
        assertEquals(TASK_COMPLETED, events.get(events.size() - 3).type());
        assertEquals(2, excess.claim().orElseThrow().attempt());
        assertEquals(excess.eventId(), result.invariantResult().evidenceEventIds().getLast());
        assertEquals(FAILED, events.getLast().taskSnapshot().orElseThrow().state());
    }

    @Test
    void sameWorkerReacquiresWithNewOwnershipAtTheSameNumber() throws InterruptedException {
        execute(new Target(0, 0), budget(1, PER_GRANT), FAIL);
        execute(new Target(0, 0), budget(1, PER_ATTEMPT_NUMBER), PASS);
        execute(new Target(0, 0), budget(2, PER_GRANT), PASS);
        execute(new Target(0, 0), budget(2, PER_ATTEMPT_NUMBER), INCONCLUSIVE);
        execute(new Target(0, 0, 1), budget(2, PER_ATTEMPT_NUMBER), PASS);
    }

    @Test
    void repeatedObservationsAndRepeatedEventIdsDoNotConsumeAttempts() throws InterruptedException {
        var target = new Target(0, 1);
        target.duplicates = true;
        var result = execute(target, budget(2, PER_GRANT), PASS);
        assertEquals(4, result.events().stream().filter(e -> e.type() == CLAIM_ACQUIRED).count());
        assertEquals(2, target.failed.size());
    }

    @Test
    void claimWaitCanSupplyAnObservedGrant() throws InterruptedException {
        var target = new Target(0, 1);
        target.publishGrants = false;
        execute(target, budget(2, PER_GRANT), PASS);
    }

    @Test
    void leaseExpiryAloneCannotSupplyWorkerFailureEvidence() throws InterruptedException {
        var target = new Target(0, 1);
        target.omitFailure = 0;
        var result = execute(target, budget(2, PER_GRANT), INCONCLUSIVE);
        assertEquals(1, result.events().stream().filter(e -> e.type() == WORKER_FAILED).count());
        execute(target, budget(1, PER_GRANT), FAIL);
    }

    @Test
    void missingFinalFailureOrTerminalObservationIsInconclusive() throws InterruptedException {
        var target = new Target(0);
        target.omitFailure = 0;
        execute(target, budget(1, PER_GRANT), INCONCLUSIVE);
        target.omitFailure = -1;
        target.terminal = UNKNOWN;
        execute(target, budget(1, PER_GRANT), INCONCLUSIVE);
    }

    @Test
    void inconsistentNumbersCannotPassOrConcealAnExcessGrant() throws InterruptedException {
        var oneBased = new AttemptBudget(2, ONE_BASED, PER_GRANT, Set.of(FAILED));
        execute(new Target(0, 1, 2), oneBased, INCONCLUSIVE);
        execute(new Target(0, 2), budget(2, PER_GRANT), FAIL);
        var skipped = new Target(0, 2);
        skipped.terminal = SUCCEEDED;
        execute(skipped, budget(3, PER_GRANT), INCONCLUSIVE);
        execute(new Target(0, 1, 0), budget(3, PER_GRANT), INCONCLUSIVE);
    }

    @Test
    void contradictoryAttemptNumbersForOneOwnershipAreAmbiguous() throws InterruptedException {
        var target = new Target(0);
        target.conflict = true;
        execute(target, budget(1, PER_GRANT), INCONCLUSIVE);
    }

    @Test
    void unconfirmedExpiryReleasesControlsWithoutInventingAFailure() throws InterruptedException {
        var target = new Target(0);
        target.expired = false;
        var result = execute(target, budget(1, PER_GRANT), INCONCLUSIVE);
        assertTrue(result.events().stream().noneMatch(e -> e.type() == WORKER_FAILED));
    }

    @Test
    void unknownBudgetSkipsTheExperimentAndInvalidSettingsAreRejected() throws InterruptedException {
        var target = new Target(0);
        var scenario = RetryBudgetScenario.create(TASK, Optional.empty(), TIMEOUT);
        var result = new DefaultScenarioExecution(target.controls()).execute(scenario, target);
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertTrue(target.runs.isEmpty());
        assertThrows(IllegalArgumentException.class, () -> budget(0, PER_GRANT));
        assertThrows(IllegalArgumentException.class,
                () -> RetryBudgetScenario.create(TASK, budget(1, PER_GRANT), Duration.ZERO));
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION",
            "TASK_OBSERVATION", "LEASE_EXPIRY", "EVIDENCE_COLLECTION"})
    void missingOperationPreventsSubmission(Capability missing) throws InterruptedException {
        var target = new Target(0);
        target.operations.remove(missing);
        execute(target, budget(1, PER_GRANT), UNSUPPORTED);
        assertTrue(target.runs.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = FailureType.class, names = {"PAUSE_EXECUTION", "SUPPRESS_HEARTBEATS"})
    void partialFailureSupportPreventsSubmission(FailureType available) throws InterruptedException {
        var target = new Target(0);
        var runner = new DefaultScenarioExecution(FailureInjector.of(Map.of(available, t -> () -> {})));
        var scenario = RetryBudgetScenario.create(TASK, budget(1, PER_GRANT), TIMEOUT);
        assertEquals(UNSUPPORTED, runner.execute(scenario, target).invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @Test
    void interruptedWaitReleasesAllGrants() {
        var target = new Target(0, 1);
        target.interruptAt = 1;
        var runner = new DefaultScenarioExecution(target.controls());
        var scenario = RetryBudgetScenario.create(TASK, budget(2, PER_GRANT), TIMEOUT);
        assertThrows(InterruptedException.class, () -> runner.execute(scenario, target));
        assertEquals(2, target.failed.size());
        target.assertReleased();
    }

    @Test
    void concurrentExecutionsWithIdenticalGrantsKeepOppositeVerdicts() throws Exception {
        var target = new Target(0, 1);
        target.barrier = new CountDownLatch(2);
        var runner = new DefaultScenarioExecution(target.controls());
        var scenario = RetryBudgetScenario.create(TASK, budget(2, PER_GRANT), TIMEOUT);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(() -> runner.execute(scenario, target));
            var second = pool.submit(() -> runner.execute(scenario, target));
            var results = List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
            assertNotEquals(results.getFirst().run(), results.getLast().run());
            for (var result : results) {
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
        target.assertReleased();
    }

    private static final class Target implements SystemAdapter {
        final Set<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION,
                TASK_OBSERVATION, LEASE_EXPIRY, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, Integer> runs = new ConcurrentHashMap<>();
        final Map<ScenarioRun, TaskSnapshot> states = new ConcurrentHashMap<>();
        final Set<FailureTarget> paused = ConcurrentHashMap.newKeySet();
        final Set<FailureTarget> suppressed = ConcurrentHashMap.newKeySet();
        final Set<FailureTarget> failed = ConcurrentHashMap.newKeySet();
        final EventRecorder history = new EventRecorder();
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final int[] numbers;
        TaskState terminal = FAILED;
        int omitFailure = -1;
        int interruptAt = -1;
        boolean publishGrants = true;
        boolean expired = true;
        boolean duplicates, lateGrant, conflict;
        final AtomicInteger claimWaits = new AtomicInteger();
        CountDownLatch barrier;

        Target(int... numbers) {
            this.numbers = numbers;
        }

        FailureInjector controls() {
            return FailureInjector.of(Map.of(PAUSE_EXECUTION, t -> apply(paused, t),
                    SUPPRESS_HEARTBEATS, t -> apply(suppressed, t)));
        }

        private Runnable apply(Set<FailureTarget> active, FailureTarget target) {
            assertEquals(new FailureTarget(target.run(), claim(runs.get(target.run()))), target);
            assertTrue(active.add(target));
            return () -> assertTrue(active.remove(target));
        }

        void assertReleased() {
            assertTrue(paused.isEmpty());
            assertTrue(suppressed.isEmpty());
        }

        private Claim claim(int index) {
            return new Claim(TASK, "grant-" + index, "worker", numbers[index]);
        }

        private TaskSnapshot unowned(TaskState state) {
            return new TaskSnapshot(TASK, state, Optional.empty(), Map.of(), Optional.empty());
        }

        private ReliabilityEvent event(ScenarioRun run, EventType type, Claim claim) {
            return ReliabilityEvent.create(run, type, Instant.EPOCH, Optional.of(TASK), Optional.of(claim), type.name());
        }

        @Override
        public AdapterCapabilities capabilities() {
            return new AdapterCapabilities(operations);
        }

        @Override
        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            assertNull(runs.putIfAbsent(run, 0));
            states.put(run, unowned(PENDING));
            if (barrier != null) {
                broken.compareAndSet(null, run);
            }
            return new OperationResult(OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        @Override
        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            assertEquals(TASK, task);
            assertTrue(timeout.isPositive() && timeout.compareTo(TIMEOUT) <= 0);
            claimWaits.incrementAndGet();
            int index = runs.get(run);
            if (index == numbers.length) {
                return Optional.empty();
            }
            assertEquals(unowned(PENDING), states.get(run));
            var grant = claim(index);
            states.put(run, new TaskSnapshot(task, RUNNING, Optional.of(grant), Map.of(), Optional.empty()));
            if (publishGrants) {
                var observed = event(run, CLAIM_ACQUIRED, grant);
                history.record(observed);
                if (duplicates) {
                    history.record(observed);
                    history.record(event(run, CLAIM_ACQUIRED, grant));
                }
                if (conflict) {
                    history.record(event(run, CLAIM_ACQUIRED,
                            new Claim(task, grant.ownershipId(), grant.workerId(), grant.attempt() + 1)));
                }
            }
            // The scripted final worker completes immediately after acquiring its grant.
            if (terminal == SUCCEEDED && index == numbers.length - 1) {
                states.put(run, unowned(SUCCEEDED));
            }
            return Optional.of(grant);
        }

        @Override
        public boolean awaitLeaseExpiry(ScenarioRun run, Claim grant, Duration timeout) throws InterruptedException {
            int index = runs.get(run);
            assertEquals(Optional.of(grant), states.get(run).activeClaim());
            var target = new FailureTarget(run, grant);
            assertTrue(paused.contains(target) && suppressed.contains(target));
            if (!expired) {
                return false;
            }
            assertTrue(failed.add(target));
            if (index == interruptAt) {
                throw new InterruptedException();
            }
            if (index != omitFailure) {
                history.record(event(run, WORKER_FAILED, grant));
            }
            runs.put(run, index + 1);
            states.put(run, unowned(index + 1 < numbers.length ? PENDING : terminal));
            if (barrier != null && index == 0) {
                barrier.countDown();
                assertTrue(barrier.await(5, TimeUnit.SECONDS));
            }
            return true;
        }

        @Override
        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            var state = states.get(run);
            if (runs.get(run) == numbers.length && (lateGrant || run.equals(broken.get()))) {
                history.record(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                        Optional.of(task), Optional.empty(), "Exhausted", state));
                history.record(event(run, CLAIM_ACQUIRED, new Claim(task, "extra", "worker", 2)));
            }
            return state;
        }

        @Override
        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            return history.events(); // Include other executions to challenge run filtering.
        }
    }
}
