package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.OperationResult;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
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
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

class CancellationCompletionRaceScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim OWNER = new Claim(TASK, "grant", "worker", 0);
    private static final Claim OTHER = new Claim(TASK, "other", OWNER.workerId(), OWNER.attempt());
    private static final TaskSnapshot INITIAL = new TaskSnapshot(TASK, RUNNING, Optional.of(OWNER),
            Map.of(), Optional.empty());
    private static final TaskSnapshot CANCEL = new TaskSnapshot(TASK, CANCELLED, Optional.empty(),
            Map.of(), Optional.empty());
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final Scenario SCENARIO = CancellationCompletionRaceScenario.create(TASK, TIMEOUT);
    private final ScenarioExecution runner = new DefaultScenarioExecution();

    private enum Mode {
        COMPLETE, CANCEL_TASK, BOTH_ACCEPTED, BOTH_REJECTED, CONTRADICTION, REGRESSION, LOST_OUTPUT,
        RETAINED_OWNER, NO_RECEIPT, NO_DECISION, NO_FINAL, WRONG_ID, STALE_GRANT, REPLACED, SERIAL,
        NOT_RUNNING, SHARED, INTERRUPT, BLOCK
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"COMPLETE", "CANCEL_TASK"})
    void eitherOperationCanWinWithMatchingReceiptsAndStoredData(Mode mode) throws InterruptedException {
        var target = new Target(mode);
        var result = runner.execute(SCENARIO, target);
        assertEquals("INV-005", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        var race = target.races.get(result.run());
        assertNotEquals(race.success.requestId(), race.cancel.requestId());
        var winner = mode == Mode.COMPLETE ? race.success : race.cancel;
        var loser = mode == Mode.COMPLETE ? race.cancel : race.success;
        var events = result.events();
        assertEquals(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED, COMPLETION_SUBMITTED, COMPLETION_SUBMITTED,
                COMPLETION_RECEIVED, COMPLETION_RECEIVED), events.subList(0, 6).stream()
                .map(ReliabilityEvent::type).toList());
        assertEquals(INITIAL, events.get(1).taskSnapshot().orElseThrow());
        for (var request : List.of(winner, loser)) {
            var stages = events.stream().filter(e -> e.completionRequest().filter(request::equals).isPresent()).toList();
            assertTrue(stages.stream().allMatch(e -> e.claim().equals(Optional.of(OWNER))));
            assertEquals(List.of(COMPLETION_SUBMITTED, COMPLETION_RECEIVED,
                    request == winner ? COMPLETION_ACCEPTED : COMPLETION_REJECTED),
                    stages.stream().map(ReliabilityEvent::type).toList());
        }
        assertEquals(TASK_SNAPSHOT_OBSERVED, events.getLast().type());
        assertEquals(winner.proposedResult(), events.getLast().taskSnapshot().orElseThrow());
        assertEquals(events.stream().skip(1).map(ReliabilityEvent::eventId).toList(),
                result.invariantResult().evidenceEventIds());
    }

    @Test
    void twoAcceptancesFailEvenWhenOnlyOneResultWasStored() throws InterruptedException {
        var result = runner.execute(SCENARIO, new Target(Mode.BOTH_ACCEPTED));
        var accepted = result.events().stream().filter(e -> e.type() == COMPLETION_ACCEPTED).toList();
        assertEquals(2, accepted.size());
        assertEquals(1, accepted.stream().map(e -> e.taskSnapshot().orElseThrow()).distinct().count());
        assertEquals(accepted.getFirst().taskSnapshot(), result.events().getLast().taskSnapshot());
        assertEquals(FAIL, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"CONTRADICTION", "REGRESSION",
            "LOST_OUTPUT", "RETAINED_OWNER"})
    void rejectsConflictingDecisionsAndCorruptedState(Mode mode) throws InterruptedException {
        assertEquals(FAIL, runner.execute(SCENARIO, new Target(mode)).invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"BOTH_REJECTED", "NO_RECEIPT", "NO_DECISION", "NO_FINAL",
            "WRONG_ID", "STALE_GRANT", "SERIAL"})
    void requiresAnOverlappingRaceWithCorrelatedEvidence(Mode mode) throws InterruptedException {
        assertEquals(INCONCLUSIVE, runner.execute(SCENARIO, new Target(mode)).invariantResult().status());
    }

    @Test
    void cancellationAgainstASupersededGrantCannotProveASameGrantRace() throws InterruptedException {
        var result = runner.execute(SCENARIO, new Target(Mode.REPLACED));
        var receipt = result.events().stream().filter(e -> e.type() == COMPLETION_RECEIVED)
                .filter(e -> e.completionRequest().orElseThrow().proposedResult().equals(CANCEL))
                .findFirst().orElseThrow();
        assertEquals(OWNER, receipt.claim().orElseThrow());
        assertEquals(OTHER, receipt.taskSnapshot().orElseThrow().activeClaim().orElseThrow());
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
    }

    @Test
    void noOperationsBeforeRunningIsConfirmed() throws InterruptedException {
        var target = new Target(Mode.NOT_RUNNING);
        var result = runner.execute(SCENARIO, target);
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertEquals(2, target.races.get(result.run()).arrivals.getCount());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "TASK_OBSERVATION",
            "COMPLETION_SUBMISSION", "CANCELLATION_SUBMISSION", "CONCURRENT_COMPLETION", "EVIDENCE_COLLECTION"})
    void missingOperationSkipsSubmission(Capability missing) throws InterruptedException {
        var target = new Target(Mode.COMPLETE);
        target.operations.remove(missing);
        var result = runner.execute(SCENARIO, target);
        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(target.races.isEmpty());
        assertTrue(result.events().isEmpty());
    }

    @Test
    void cancellationValidatesTheRequestBeforeCheckingSupport() {
        var run = ScenarioRun.start(SCENARIO.scenarioId());
        var request = new CompletionRequest(UUID.randomUUID(), CANCEL);
        var wrongTask = new Claim(new TaskHandle("different"), "grant", "worker", 0);
        SystemAdapter unsupported = () -> new AdapterCapabilities(Set.of());
        SystemAdapter missingOverride = () -> new AdapterCapabilities(Set.of(CANCELLATION_SUBMISSION));
        assertThrows(UnsupportedOperationException.class,
                () -> unsupported.submitCancellation(run, OWNER, request, TIMEOUT));
        assertThrows(IllegalStateException.class,
                () -> missingOverride.submitCancellation(run, OWNER, request, TIMEOUT));
        assertThrows(NullPointerException.class, () -> unsupported.submitCancellation(null, OWNER, request, TIMEOUT));
        assertThrows(NullPointerException.class, () -> unsupported.submitCancellation(run, null, request, TIMEOUT));
        assertThrows(NullPointerException.class, () -> unsupported.submitCancellation(run, OWNER, null, TIMEOUT));
        assertThrows(NullPointerException.class, () -> unsupported.submitCancellation(run, OWNER, request, null));
        assertThrows(IllegalArgumentException.class,
                () -> unsupported.submitCancellation(run, OWNER, request, Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> unsupported.submitCancellation(run, wrongTask, request, TIMEOUT));
        for (var invalid : List.of(INITIAL, new TaskSnapshot(TASK, CANCELLED, Optional.of(OWNER),
                Map.of(), Optional.empty()))) {
            assertThrows(IllegalArgumentException.class, () -> unsupported.submitCancellation(run, OWNER,
                    new CompletionRequest(UUID.randomUUID(), invalid), TIMEOUT));
        }
    }

    @Test
    void identicalTaskAndGrantInOverlappingRunsHaveIndependentVerdicts() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var a = pool.submit(() -> runner.execute(SCENARIO, target));
            var b = pool.submit(() -> runner.execute(SCENARIO, target));
            var results = List.of(a.get(10, TimeUnit.SECONDS), b.get(10, TimeUnit.SECONDS));
            assertNotEquals(results.getFirst().run(), results.getLast().run());
            for (var result : results) {
                assertEquals(target.broken.get().equals(result.run()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
    }

    @Test
    void interruptedCancellationStopsAndJoinsTheCompletion() {
        var target = new Target(Mode.INTERRUPT);
        assertSame(target.interruption, assertThrows(InterruptedException.class,
                () -> runner.execute(SCENARIO, target)));
        assertEquals(1, target.interrupted.get());
        assertEquals(0, target.active.get());
    }

    @Test
    void interruptingTheRunnerStopsBothOperations() throws InterruptedException {
        var target = new Target(Mode.BLOCK);
        var failure = new AtomicReference<Throwable>();
        var thread = Thread.startVirtualThread(() -> {
            try {
                runner.execute(SCENARIO, target);
            } catch (Throwable thrown) {
                failure.set(thrown);
            }
        });
        try {
            assertTrue(target.blocked.await(5, TimeUnit.SECONDS));
        } finally {
            thread.interrupt();
            assertTrue(thread.join(TIMEOUT));
        }
        assertInstanceOf(InterruptedException.class, failure.get());
        assertEquals(2, target.interrupted.get());
        assertEquals(0, target.active.get());
    }

    private static final class Race {
        final CountDownLatch arrivals = new CountDownLatch(2);
        CompletionRequest success;
        CompletionRequest cancel;
        TaskSnapshot stored = INITIAL;
    }

    private static final class Target implements SystemAdapter {
        final Mode mode;
        final Set<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                COMPLETION_SUBMISSION, CANCELLATION_SUBMISSION, CONCURRENT_COMPLETION, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, Race> races = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final CountDownLatch allRuns = new CountDownLatch(4);
        final CountDownLatch blocked;
        final AtomicInteger active = new AtomicInteger();
        final AtomicInteger interrupted = new AtomicInteger();
        final InterruptedException interruption = new InterruptedException("Cancellation interrupted");

        Target(Mode mode) {
            this.mode = mode;
            blocked = new CountDownLatch(mode == Mode.BLOCK ? 2 : 1);
        }

        public AdapterCapabilities capabilities() {
            return new AdapterCapabilities(operations);
        }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            assertNull(races.putIfAbsent(run, new Race()));
            if (mode == Mode.SHARED) {
                broken.compareAndSet(null, run);
            }
            return new OperationResult(OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            return Optional.of(OWNER);
        }

        public void submitCompletion(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout)
                throws InterruptedException {
            assertEquals(SUCCEEDED, request.proposedResult().state());
            races.get(run).success = request;
            handle(run, claim, request, timeout, false);
        }

        public void submitCancellation(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout)
                throws InterruptedException {
            assertEquals(CANCEL, request.proposedResult());
            races.get(run).cancel = request;
            handle(run, claim, request, timeout, true);
        }

        private void handle(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout, boolean cancel)
                throws InterruptedException {
            assertEquals(OWNER, claim);
            assertEquals(TIMEOUT, timeout);
            var race = races.get(run);
            active.incrementAndGet();
            try {
                var observed = cancel && mode == Mode.STALE_GRANT ? OTHER : claim;
                synchronized (race) {
                    if (cancel && mode == Mode.REPLACED) {
                        history.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                                Optional.of(TASK), Optional.of(OWNER), "Expired before cancellation"));
                        race.stored = new TaskSnapshot(TASK, RUNNING, Optional.of(OTHER), Map.of(), Optional.empty());
                        history.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH,
                                Optional.of(TASK), Optional.of(OTHER), "Replacement grant", race.stored));
                    }
                    if (mode != Mode.SERIAL && !(cancel && mode == Mode.NO_RECEIPT)) {
                        stage(run, COMPLETION_RECEIVED, observed, request, race.stored);
                    }
                }
                meet(race.arrivals);
                if (mode == Mode.SHARED) {
                    meet(allRuns);
                }
                if (mode == Mode.INTERRUPT || mode == Mode.BLOCK) {
                    blockOrInterrupt(cancel);
                }
                synchronized (race) {
                    if (mode == Mode.SERIAL) {
                        stage(run, COMPLETION_RECEIVED, claim, request, race.stored);
                    }
                    boolean accepted = run.equals(broken.get()) || switch (mode) {
                        case BOTH_ACCEPTED -> true;
                        case BOTH_REJECTED, REPLACED -> false;
                        case CANCEL_TASK, STALE_GRANT -> cancel;
                        default -> !cancel;
                    };
                    if (accepted && race.stored == INITIAL) {
                        race.stored = request.proposedResult();
                    }
                    if (cancel && mode == Mode.WRONG_ID) {
                        request = new CompletionRequest(UUID.randomUUID(), request.proposedResult());
                    }
                    if (!(cancel && mode == Mode.NO_DECISION)) {
                        stage(run, accepted ? COMPLETION_ACCEPTED : COMPLETION_REJECTED, observed, request, race.stored);
                    }
                    if (accepted && (mode == Mode.CONTRADICTION || mode == Mode.REGRESSION)) {
                        history.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.EPOCH,
                                Optional.of(TASK), Optional.empty(), "Intermediate stored state",
                                mode == Mode.REGRESSION ? INITIAL : CANCEL));
                    }
                }
            } finally {
                active.decrementAndGet();
            }
        }

        private static void meet(CountDownLatch latch) throws InterruptedException {
            latch.countDown();
            assertTrue(latch.await(5, TimeUnit.SECONDS), "Adapter calls did not overlap");
        }

        private void blockOrInterrupt(boolean cancel) throws InterruptedException {
            if (mode == Mode.INTERRUPT && cancel) {
                assertTrue(blocked.await(5, TimeUnit.SECONDS));
                throw interruption;
            }
            try {
                blocked.countDown();
                new CountDownLatch(1).await(5, TimeUnit.SECONDS);
                fail("Expected interruption");
            } catch (InterruptedException failure) {
                interrupted.incrementAndGet();
                throw failure;
            }
        }

        private void stage(ScenarioRun run, EventType type, Claim claim, CompletionRequest request, TaskSnapshot state) {
            history.record(ReliabilityEvent.completion(run, type, Instant.EPOCH, claim, request,
                    Optional.of(state), type.name()));
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var race = races.get(run);
            if (mode == Mode.NOT_RUNNING) {
                return new TaskSnapshot(task, PENDING, Optional.empty(), Map.of(), Optional.empty());
            }
            if (race.arrivals.getCount() == 2) {
                return INITIAL;
            }
            return switch (mode) {
                case NO_FINAL -> null;
                case LOST_OUTPUT -> new TaskSnapshot(task, SUCCEEDED, Optional.empty(), Map.of(), Optional.empty());
                case RETAINED_OWNER -> new TaskSnapshot(task, SUCCEEDED, Optional.of(OWNER),
                        race.stored.outputs(), Optional.empty());
                default -> race.stored;
            };
        }

        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            return history.events(); // Deliberately mix runs.
        }
    }
}
