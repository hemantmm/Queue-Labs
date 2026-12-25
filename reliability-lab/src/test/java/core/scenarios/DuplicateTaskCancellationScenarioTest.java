package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

class DuplicateTaskCancellationScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim OWNER = new Claim(TASK, "a", "worker", 0);
    private static final Claim OTHER = new Claim(TASK, "b", "worker", 0);
    private static final TaskSnapshot INITIAL = new TaskSnapshot(TASK, RUNNING, Optional.of(OWNER),
            Map.of(), Optional.empty());
    private static final TaskSnapshot CANCEL = snapshot(CANCELLED);
    private static final Duration WAIT = Duration.ofSeconds(1);
    private static final Scenario SERIAL = DuplicateTaskCancellationScenario.create(TASK, WAIT);
    private static final Scenario RACE = DuplicateTaskCancellationScenario.concurrent(TASK, WAIT);
    private final DefaultScenarioExecution runner = new DefaultScenarioExecution();

    private static TaskSnapshot snapshot(TaskState state) {
        return new TaskSnapshot(TASK, state, Optional.empty(), Map.of(), Optional.empty());
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void independentRequestsUseTheOriginalGrantAndPreserveCancellation(int count) throws Exception {
        var scenario = DuplicateTaskCancellationScenario.create(TASK, count, WAIT);
        var result = runner.execute(scenario, new Target(Mode.REJECT));
        assertEquals(PASS, result.invariantResult().status());
        var calls = result.events().stream().filter(e -> e.type() == COMPLETION_SUBMITTED)
                .map(e -> e.completionRequest().orElseThrow().requestId()).toList();
        assertEquals(count, new HashSet<>(calls).size());
        for (var stage : List.of(COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED)) {
            var expected = stage == COMPLETION_RECEIVED ? calls
                    : stage == COMPLETION_ACCEPTED ? calls.subList(0, 1) : calls.subList(1, count);
            assertEquals(expected, result.events().stream().filter(e -> e.type() == stage)
                    .map(e -> e.completionRequest().orElseThrow().requestId()).toList());
        }
        assertEquals(CANCEL, result.events().getLast().taskSnapshot().orElseThrow());
        assertEquals(result.events().stream().map(ReliabilityEvent::eventId).toList(),
                result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"ACCEPT_ALL", "REPEAT_IDS", "SNAPSHOTS", "SEPARATE_READ"})
    void oneTransitionCanServeMultipleAcceptances(Mode mode) throws Exception {
        var result = runner.execute(SERIAL, new Target(mode));
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(2, result.events().stream().filter(e -> e.type() == COMPLETION_ACCEPTED).count());
        assertEquals(1, result.events().stream().filter(e -> e.type() == TASK_COMPLETED).count());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"TWICE", "SUCCESS", "FAILURE", "REGRESS", "OUTPUT",
            "ERROR", "TRANSIENT", "RETAIN_OWNER", "CONFLICTING_TRANSITION", "LATE_RUNNING"})
    void detectsIndependentViolationsEvenAfterRejection(Mode mode) throws Exception {
        assertEquals(FAIL, runner.execute(SERIAL, new Target(mode)).invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_RECEIPT", "NO_FIRST_DECISION", "NO_DECISION", "RECEIPTS_ONLY",
            "EXTRA_RECEIPT", "CONTRADICTORY", "WRONG_ID", "WRONG_GRANT", "WRONG_PROPOSAL", "NO_TRANSITION",
            "ACCEPT_ONLY", "REVOKE_ONLY", "NO_FINAL", "CACHED_NO_FINAL", "UNKNOWN_FINAL", "NO_OVERLAP", "OTHER_TRANSITION"})
    void needsIndependentCorrelatedEvidence(Mode mode) throws Exception {
        var result = runner.execute(mode == Mode.NO_OVERLAP ? RACE : SERIAL, new Target(mode));
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"COLLISION", "COLLISION_AND_TWICE"})
    void excludesDisputedIdsAndRetainsIndependentTransitions(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = runner.execute(SERIAL, target);
        var disputed = target.history.eventsForRun(result.run()).stream()
                .filter(e -> e.eventId().equals(target.disputed)).toList();
        assertEquals(List.of(CANCEL, snapshot(FAILED)),
                disputed.stream().map(e -> e.taskSnapshot().orElseThrow()).toList());
        assertTrue(result.events().stream().noneMatch(e -> e.eventId().equals(target.disputed)));
        assertFalse(result.invariantResult().evidenceEventIds().contains(target.disputed));
        assertEquals(1, result.events().stream().filter(e -> e.type() == EVENT_ID_COLLISION).count());
        assertEquals(mode == Mode.COLLISION ? INCONCLUSIVE : FAIL, result.invariantResult().status());
        if (mode == Mode.COLLISION_AND_TWICE) {
            var transitions = result.events().stream().filter(e -> e.type() == TASK_COMPLETED)
                    .map(ReliabilityEvent::eventId).toList();
            assertEquals(2, transitions.size());
            assertEquals(transitions, result.invariantResult().evidenceEventIds());
        }
    }

    @Test
    void laterAcceptanceCannotJustifyAnEarlierTransition() throws Exception {
        var result = runner.execute(RACE, new Target(Mode.TRANSITION_BEFORE_ACCEPTANCE));
        var events = result.events();
        assertEquals(List.of(COMPLETION_RECEIVED, COMPLETION_RECEIVED, COMPLETION_REJECTED,
                        TASK_COMPLETED, COMPLETION_ACCEPTED, TASK_SNAPSHOT_OBSERVED),
                events.stream().skip(4).map(ReliabilityEvent::type).toList());
        assertNotEquals(events.get(6).completionRequest(), events.get(8).completionRequest());
        assertEquals(CANCEL, events.getLast().taskSnapshot().orElseThrow());
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"PARALLEL", "PARALLEL_ACCEPT", "PARALLEL_TWICE", "REJECT_FIRST"})
    void concurrentRequestsOverlapAtTheTarget(Mode mode) throws Exception {
        var result = runner.execute(RACE, new Target(mode));
        assertEquals(mode == Mode.PARALLEL_TWICE ? FAIL : PASS, result.invariantResult().status());
        assertEquals(List.of(COMPLETION_SUBMITTED, COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_RECEIVED),
                result.events().subList(2, 6).stream().map(ReliabilityEvent::type).toList());
        assertNotEquals(result.events().get(2).completionRequest(), result.events().get(3).completionRequest());
    }

    @Test
    void concurrentRunsKeepIdenticalTasksAndGrantsIsolated() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var left = pool.submit(() -> runner.execute(SERIAL, target));
            var right = pool.submit(() -> runner.execute(SERIAL, target));
            var a = left.get(5, TimeUnit.SECONDS);
            var b = right.get(5, TimeUnit.SECONDS);
            assertNotEquals(a.run(), b.run());
            for (var result : List.of(a, b)) {
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
    }

    @Test
    void interruptionStopsAndJoinsTheSibling() {
        var target = new Target(Mode.INTERRUPT);
        assertSame(target.interruption, assertThrows(InterruptedException.class, () -> runner.execute(RACE, target)));
        assertTrue(target.stopped);
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "TASK_OBSERVATION", "CLAIM_OBSERVATION",
            "EVIDENCE_COLLECTION", "CANCELLATION_SUBMISSION", "CONCURRENT_COMPLETION"})
    void unsupportedOperationsSkipTheEntireExperiment(Capability missing) throws Exception {
        var target = new Target(Mode.REJECT);
        target.operations.remove(missing);
        assertEquals(UNSUPPORTED, runner.execute(RACE, target).invariantResult().status());
        assertTrue(target.runs.isEmpty());
        if (missing == CONCURRENT_COMPLETION) assertEquals(PASS, runner.execute(SERIAL, target).invariantResult().status());
    }

    @Test
    void validatesCountAndTimeout() {
        assertThrows(IllegalArgumentException.class, () -> DuplicateTaskCancellationScenario.create(TASK, 1, WAIT));
        assertThrows(IllegalArgumentException.class, () -> DuplicateTaskCancellationScenario.concurrent(TASK, Duration.ZERO));
    }

    private enum Mode {
        REJECT, ACCEPT_ALL, REPEAT_IDS, SNAPSHOTS, SEPARATE_READ, TWICE, SUCCESS, FAILURE, REGRESS, OUTPUT,
        ERROR, TRANSIENT, RETAIN_OWNER, NO_RECEIPT, NO_FIRST_DECISION, NO_DECISION, RECEIPTS_ONLY, EXTRA_RECEIPT,
        CONTRADICTORY, WRONG_ID, WRONG_GRANT, WRONG_PROPOSAL, NO_TRANSITION, ACCEPT_ONLY, REVOKE_ONLY, NO_FINAL,
        UNKNOWN_FINAL, NO_OVERLAP, OTHER_TRANSITION, COLLISION, COLLISION_AND_TWICE, PARALLEL, PARALLEL_ACCEPT,
        PARALLEL_TWICE, SHARED, INTERRUPT, CACHED_NO_FINAL, CONFLICTING_TRANSITION, LATE_RUNNING, REJECT_FIRST,
        TRANSITION_BEFORE_ACCEPTANCE
    }

    private static final class State {
        int calls;
        TaskSnapshot stored = INITIAL;
    }

    private static final class Target implements SystemAdapter {
        final Mode mode;
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, TASK_OBSERVATION, CLAIM_OBSERVATION,
                EVIDENCE_COLLECTION, CANCELLATION_SUBMISSION, CONCURRENT_COMPLETION);
        final Map<ScenarioRun, State> runs = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final CountDownLatch both = new CountDownLatch(2);
        final CountDownLatch blocked = new CountDownLatch(1);
        final InterruptedException interruption = new InterruptedException("Cancellation interrupted");
        final UUID disputed = UUID.randomUUID();
        volatile boolean stopped;

        Target(Mode mode) { this.mode = mode; }

        public AdapterCapabilities capabilities() { return new AdapterCapabilities(operations); }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            assertNull(runs.putIfAbsent(run, new State()));
            if (mode == Mode.SHARED) broken.compareAndSet(null, run);
            return new OperationResult(OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            return Optional.of(OWNER);
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var state = runs.get(run);
            if (state.calls == 2 && (mode == Mode.NO_FINAL || mode == Mode.CACHED_NO_FINAL)) return null;
            if (state.calls == 2 && mode == Mode.UNKNOWN_FINAL) return snapshot(UNKNOWN);
            return state.stored;
        }

        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            return history.events(); // Return mixed histories to exercise run filtering.
        }

        public void submitCancellation(ScenarioRun run, Claim grant, CompletionRequest request, Duration timeout)
                throws InterruptedException {
            assertEquals(OWNER, grant);
            assertEquals(CANCEL, request.proposedResult());
            assertEquals(WAIT, timeout);
            var state = runs.get(run);
            if (mode == Mode.INTERRUPT) {
                interruptOrBlock(run);
                return;
            }
            boolean parallel = mode == Mode.PARALLEL || mode == Mode.PARALLEL_ACCEPT
                    || mode == Mode.PARALLEL_TWICE || mode == Mode.REJECT_FIRST || mode == Mode.TRANSITION_BEFORE_ACCEPTANCE;
            if (parallel) stage(run, COMPLETION_RECEIVED, grant, request);
            if (parallel || (mode == Mode.SHARED && state.calls == 0)) {
                both.countDown();
                assertTrue(both.await(3, TimeUnit.SECONDS));
            }
            synchronized (state) {
                boolean first = ++state.calls == 1;
                if (mode == Mode.TRANSITION_BEFORE_ACCEPTANCE) {
                    stage(run, first ? COMPLETION_REJECTED : COMPLETION_ACCEPTED, grant, request);
                    if (first) {
                        state.stored = CANCEL;
                        history.record(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                                Optional.of(TASK), Optional.of(grant), "Before acceptance", CANCEL));
                    }
                    return;
                }
                if (first && mode == Mode.REJECT_FIRST) {
                    stage(run, COMPLETION_REJECTED, grant, request);
                    return;
                }
                if (!first && mode == Mode.WRONG_ID) request = new CompletionRequest(UUID.randomUUID(), CANCEL);
                if (!first && mode == Mode.WRONG_PROPOSAL) request = new CompletionRequest(request.requestId(), snapshot(FAILED));
                if (!first && mode == Mode.WRONG_GRANT) grant = OTHER;
                if (!parallel && (first || mode != Mode.NO_RECEIPT)) stage(run, COMPLETION_RECEIVED, grant, request);
                if (!first && mode == Mode.EXTRA_RECEIPT) stage(run, COMPLETION_RECEIVED, grant, request);
                boolean accept = first || switch (mode) {
                    case ACCEPT_ALL, REPEAT_IDS, SNAPSHOTS, SEPARATE_READ, PARALLEL_ACCEPT, REJECT_FIRST -> true;
                    default -> false;
                };
                if (mode != Mode.RECEIPTS_ONLY && mode != (first ? Mode.NO_FIRST_DECISION : Mode.NO_DECISION)) {
                    stage(run, accept ? COMPLETION_ACCEPTED : COMPLETION_REJECTED, grant, request);
                }
                if (!first && mode == Mode.CONTRADICTORY) stage(run, COMPLETION_ACCEPTED, grant, request);
                if (mode == Mode.ACCEPT_ONLY) return;
                if (mode == Mode.REVOKE_ONLY) {
                    history.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                            Optional.of(TASK), Optional.of(OWNER), "Revoked"));
                    state.stored = snapshot(PENDING);
                    return;
                }
                state.stored = !first ? switch (mode) {
                    case SUCCESS -> snapshot(SUCCEEDED);
                    case FAILURE -> snapshot(FAILED);
                    case REGRESS -> INITIAL;
                    case OUTPUT -> new TaskSnapshot(TASK, CANCELLED, Optional.empty(), Map.of("new", "value"), Optional.empty());
                    case ERROR -> new TaskSnapshot(TASK, CANCELLED, Optional.empty(), Map.of(), Optional.of("changed"));
                    case RETAIN_OWNER -> new TaskSnapshot(TASK, CANCELLED, Optional.of(OWNER), Map.of(), Optional.empty());
                    default -> CANCEL;
                } : CANCEL;
                if (mode == Mode.COLLISION || mode == Mode.COLLISION_AND_TWICE) {
                    history.record(new ReliabilityEvent(disputed, run.scenarioId(), TASK_SNAPSHOT_OBSERVED,
                            Instant.EPOCH, Optional.of(TASK), Optional.empty(), "Disputed",
                            Optional.of(first ? CANCEL : snapshot(FAILED)), Optional.empty(), Optional.empty(),
                            Optional.of(run.executionId())));
                }
                if ((first && mode != Mode.NO_TRANSITION) || mode == Mode.REJECT_FIRST
                        || mode == Mode.TWICE || mode == Mode.PARALLEL_TWICE
                        || mode == Mode.COLLISION_AND_TWICE || run.equals(broken.get())) {
                    var owner = mode == Mode.OTHER_TRANSITION ? OTHER : OWNER;
                    var event = mode == Mode.SEPARATE_READ || mode == Mode.LATE_RUNNING
                            ? ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH, Optional.of(TASK),
                                    Optional.of(owner), "Completed")
                            : ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH, Optional.of(TASK),
                                    Optional.of(owner), "Completed",
                                    mode == Mode.CONFLICTING_TRANSITION ? snapshot(SUCCEEDED) : state.stored);
                    history.record(event);
                    if (mode == Mode.REPEAT_IDS) history.record(event);
                    if (mode == Mode.LATE_RUNNING) {
                        history.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.EPOCH,
                                Optional.of(TASK), Optional.empty(), "After transition", INITIAL));
                    }
                }
                if (mode == Mode.SNAPSHOTS || (!first && (mode == Mode.TRANSIENT || mode == Mode.CACHED_NO_FINAL))) {
                    history.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.EPOCH,
                            Optional.of(TASK), Optional.empty(), "Stored", mode == Mode.TRANSIENT ? snapshot(FAILED) : CANCEL));
                }
            }
        }

        private void stage(ScenarioRun run, EventType type, Claim grant, CompletionRequest request) {
            var event = ReliabilityEvent.completion(run, type, Instant.EPOCH, grant, request, Optional.empty(), "Stage");
            history.record(event);
            if (mode == Mode.REPEAT_IDS) history.record(event);
        }

        private void interruptOrBlock(ScenarioRun run) throws InterruptedException {
            if (broken.compareAndSet(null, run)) {
                assertTrue(blocked.await(3, TimeUnit.SECONDS));
                throw interruption;
            }
            try {
                blocked.countDown();
                if (!new CountDownLatch(1).await(3, TimeUnit.SECONDS)) fail("Sibling was not interrupted");
            } finally {
                stopped = true;
            }
        }
    }
}
