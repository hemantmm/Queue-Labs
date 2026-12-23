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
import org.junit.jupiter.api.RepeatedTest;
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
import static core.invariants.InvariantStatus.*;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

class ConcurrentTaskUpdateScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim OWNER = new Claim(TASK, "grant", "worker", 0);
    private static final TaskSnapshot INITIAL = new TaskSnapshot(TASK, RUNNING, Optional.of(OWNER),
            Map.of(), Optional.empty());
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final Scenario SCENARIO = ConcurrentTaskUpdateScenario.create(TASK, TIMEOUT);
    private final ScenarioExecution runner = new DefaultScenarioExecution();

    private enum Mode {
        RACE, SUCCESS_WINS, FAILURE_WINS, BOTH_ACCEPTED, BOTH_REJECTED, SERIAL,
        DUPLICATE_SUBMISSION, MISSING_RECEIPT, MISSING_OUTCOME, MISSING_FINAL,
        LOST_OUTPUT, LOST_ERROR, REGRESSION, RETAINED_OWNER, OTHER_OWNER, INTERRUPT, THROW, BLOCK
    }

    @RepeatedTest(20)
    void racesTwoRealCallsAndChecksTheActualWinner() throws InterruptedException {
        var target = new Target(Mode.RACE);
        var result = runner.execute(SCENARIO, target);
        assertEquals("INV-005", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        var events = result.events();
        assertEquals(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED, COMPLETION_SUBMITTED, COMPLETION_SUBMITTED,
                COMPLETION_RECEIVED, COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED,
                TASK_SNAPSHOT_OBSERVED), events.stream().map(ReliabilityEvent::type).toList());
        var requests = events.subList(2, 4).stream().map(e -> e.completionRequest().orElseThrow()).toList();
        assertNotEquals(requests.getFirst().requestId(), requests.getLast().requestId());
        for (int index : List.of(4, 6)) {
            assertEquals(Set.copyOf(requests), Set.of(events.get(index).completionRequest().orElseThrow(),
                    events.get(index + 1).completionRequest().orElseThrow()));
        }
        assertEquals(events.get(6).completionRequest().orElseThrow().proposedResult(),
                events.getLast().taskSnapshot().orElseThrow());
        assertEquals(events.subList(1, events.size()).stream().map(ReliabilityEvent::eventId).toList(),
                result.invariantResult().evidenceEventIds());
        assertEquals(0, target.active.get());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"SUCCESS_WINS", "FAILURE_WINS"})
    void eitherTerminalOutcomeMayWin(Mode mode) throws InterruptedException {
        var result = runner.execute(SCENARIO, new Target(mode));
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(mode == Mode.SUCCESS_WINS ? SUCCEEDED : FAILED,
                result.events().getLast().taskSnapshot().orElseThrow().state());
    }

    @Test
    void twoSuccessfulResultsWithDifferentOutputsStillRequireASingleWinner() throws InterruptedException {
        var scenario = ConcurrentTaskUpdateScenario.create(success("left"), success("right"), TIMEOUT);
        assertEquals(PASS, runner.execute(scenario, new Target(Mode.RACE)).invariantResult().status());
        assertEquals(FAIL, runner.execute(scenario, new Target(Mode.BOTH_ACCEPTED)).invariantResult().status());
    }

    private static TaskSnapshot success(String value) {
        return new TaskSnapshot(TASK, SUCCEEDED, Optional.empty(), Map.of("result", value), Optional.empty());
    }

    @Test
    void requiresDistinctTerminalUpdatesForOneTaskAndAPositiveTimeout() {
        var other = new TaskSnapshot(new TaskHandle("other"), FAILED, Optional.empty(), Map.of(), Optional.empty());
        for (var invalid : List.of(other, INITIAL, success("left"))) {
            assertThrows(IllegalArgumentException.class,
                    () -> ConcurrentTaskUpdateScenario.create(success("left"), invalid, TIMEOUT));
        }
        assertThrows(IllegalArgumentException.class, () -> ConcurrentTaskUpdateScenario.create(TASK, Duration.ZERO));
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"BOTH_ACCEPTED", "LOST_OUTPUT", "LOST_ERROR",
            "REGRESSION", "RETAINED_OWNER"})
    void detectsContradictionsAndLostData(Mode mode) throws InterruptedException {
        assertEquals(FAIL, runner.execute(SCENARIO, new Target(mode)).invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"BOTH_REJECTED", "SERIAL", "DUPLICATE_SUBMISSION",
            "MISSING_RECEIPT", "MISSING_OUTCOME", "MISSING_FINAL", "OTHER_OWNER"})
    void incompleteOrAmbiguousEvidenceCannotPass(Mode mode) throws InterruptedException {
        assertEquals(INCONCLUSIVE, runner.execute(SCENARIO, new Target(mode)).invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION",
            "TASK_OBSERVATION", "COMPLETION_SUBMISSION", "CONCURRENT_COMPLETION", "EVIDENCE_COLLECTION"})
    void missingCapabilityPreventsSubmission(Capability missing) throws InterruptedException {
        var target = new Target(Mode.RACE);
        target.operations.remove(missing);
        var result = runner.execute(SCENARIO, target);
        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(target.races.isEmpty());
        assertTrue(result.events().isEmpty());
    }

    @Test
    void concurrentRunsShareAHandleAndGrantButKeepOppositeVerdicts() throws Exception {
        var target = new Target(Mode.RACE);
        target.allCalls = new CountDownLatch(4);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(() -> runner.execute(SCENARIO, target));
            var second = pool.submit(() -> runner.execute(SCENARIO, target));
            var results = List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
            assertNotEquals(results.getFirst().run(), results.getLast().run());
            for (var result : results) {
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"INTERRUPT", "THROW"})
    void propagatesOperationFailureAndJoinsTheBlockedPeer(Mode mode) {
        var target = new Target(mode);
        if (mode == Mode.INTERRUPT) {
            assertSame(target.interruption, assertThrows(InterruptedException.class, () -> runner.execute(SCENARIO, target)));
        } else {
            assertSame(target.failure, assertThrows(IllegalStateException.class, () -> runner.execute(SCENARIO, target)));
        }
        assertEquals(0, target.active.get());
        assertEquals(1, target.cancelled.get());
        assertEquals(1, target.reads.get());
    }

    @Test
    void interruptingTheRunnerStopsBothOperationsBeforeReturning() throws InterruptedException {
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
        assertEquals(0, target.active.get());
        assertEquals(2, target.cancelled.get());
        assertEquals(1, target.reads.get());
    }

    private static final class Race {
        final CountDownLatch receipts = new CountDownLatch(2);
        TaskSnapshot stored = INITIAL;
    }

    private static final class Target implements SystemAdapter {
        final Set<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                COMPLETION_SUBMISSION, CONCURRENT_COMPLETION, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, Race> races = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final AtomicInteger active = new AtomicInteger();
        final AtomicInteger cancelled = new AtomicInteger();
        final AtomicInteger reads = new AtomicInteger();
        final InterruptedException interruption = new InterruptedException("Interrupted update");
        final IllegalStateException failure = new IllegalStateException("Adapter failed");
        final Mode mode;
        final CountDownLatch blocked;
        CountDownLatch allCalls;

        Target(Mode mode) {
            this.mode = mode;
            blocked = new CountDownLatch(mode == Mode.BLOCK ? 2 : 1);
        }

        @Override
        public AdapterCapabilities capabilities() {
            return new AdapterCapabilities(operations);
        }

        @Override
        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            assertNull(races.putIfAbsent(run, new Race()));
            if (allCalls != null) {
                broken.compareAndSet(null, run);
            }
            return new OperationResult(OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        @Override
        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            assertTrue(races.containsKey(run));
            assertEquals(TASK, task);
            assertEquals(TIMEOUT, timeout);
            return Optional.of(OWNER);
        }

        @Override
        public void submitCompletion(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout)
                throws InterruptedException {
            assertEquals(OWNER, claim);
            assertEquals(TIMEOUT, timeout);
            Race race = races.get(run);
            boolean success = request.proposedResult().state() == SUCCEEDED;
            active.incrementAndGet();
            try {
                if (mode == Mode.DUPLICATE_SUBMISSION && success) {
                    event(run, COMPLETION_SUBMITTED, request, null);
                    event(run, COMPLETION_SUBMITTED, request, null);
                }
                if (mode != Mode.SERIAL && !(mode == Mode.MISSING_RECEIPT && success)) {
                    event(run, COMPLETION_RECEIVED, request, INITIAL);
                }
                // Neither call can finish until both are inside this adapter.
                meet(race.receipts);
                if (allCalls != null) {
                    meet(allCalls);
                }
                if (mode == Mode.INTERRUPT || mode == Mode.THROW || mode == Mode.BLOCK) {
                    failOrBlock(success);
                }
                synchronized (race) {
                    if (mode == Mode.SERIAL) {
                        event(run, COMPLETION_RECEIVED, request, null);
                    }
                    boolean accepted = run.equals(broken.get()) || switch (mode) {
                        case BOTH_ACCEPTED -> true;
                        case BOTH_REJECTED -> false;
                        case SUCCESS_WINS, LOST_OUTPUT -> success;
                        case FAILURE_WINS, LOST_ERROR -> !success;
                        default -> race.stored == INITIAL;
                    };
                    if (accepted) {
                        race.stored = request.proposedResult();
                    }
                    if (mode != Mode.MISSING_OUTCOME || !success) {
                        event(run, accepted ? COMPLETION_ACCEPTED : COMPLETION_REJECTED, request, race.stored);
                    }
                    if (mode == Mode.REGRESSION && accepted) {
                        history.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.EPOCH,
                                Optional.of(TASK), Optional.empty(), "Transient regression", INITIAL));
                    }
                }
            } finally {
                active.decrementAndGet();
            }
        }

        private void failOrBlock(boolean success) throws InterruptedException {
            if (success && mode != Mode.BLOCK) {
                assertTrue(blocked.await(5, TimeUnit.SECONDS));
                if (mode == Mode.INTERRUPT) {
                    throw interruption;
                }
                throw failure;
            }
            try {
                blocked.countDown();
                new CountDownLatch(1).await(5, TimeUnit.SECONDS);
                fail("The blocked operation was never interrupted");
            } catch (InterruptedException expected) {
                cancelled.incrementAndGet();
                throw expected;
            }
        }

        private static void meet(CountDownLatch latch) throws InterruptedException {
            latch.countDown();
            assertTrue(latch.await(5, TimeUnit.SECONDS), "Concurrent calls did not overlap");
        }

        private void event(ScenarioRun run, EventType type, CompletionRequest request, TaskSnapshot snapshot) {
            history.record(ReliabilityEvent.completion(run, type, Instant.EPOCH, OWNER, request,
                    Optional.ofNullable(snapshot), type.name()));
        }

        @Override
        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            reads.incrementAndGet();
            assertEquals(TASK, task);
            Race race = races.get(run);
            if (race.receipts.getCount() == 2) {
                return INITIAL;
            }
            var stored = race.stored;
            return switch (mode) {
                case MISSING_FINAL -> null;
                case LOST_OUTPUT, LOST_ERROR -> new TaskSnapshot(task, stored.state(), Optional.empty(),
                        Map.of(), Optional.empty());
                case RETAINED_OWNER -> new TaskSnapshot(task, stored.state(), Optional.of(OWNER),
                        stored.outputs(), stored.error());
                case OTHER_OWNER -> new TaskSnapshot(task, RUNNING,
                        Optional.of(new Claim(task, "other", "worker-b", 0)), Map.of(), Optional.empty());
                default -> stored;
            };
        }

        @Override
        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            return history.events(); // Deliberately mix runs to exercise isolation.
        }
    }
}
