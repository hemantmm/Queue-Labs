package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
import core.events.ReliabilityEvent.Reassignment;
import core.failures.FailureInjector;
import core.invariants.InvariantStatus;
import core.model.*;
import core.model.TaskSnapshot.Lease;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.events.ReliabilityEvent.Reassignment.Effect.NO_EFFECT;
import static core.events.ReliabilityEvent.Reassignment.Effect.TRANSFERRED;
import static core.invariants.InvariantStatus.*;
import static core.model.TaskSnapshot.Lease.Status.*;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class ConcurrentWorkerReassignmentScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim ORIGINAL = new Claim(TASK, "original", "worker-0", 0);
    private static final Claim A = new Claim(TASK, "a", "worker-1", 0);
    private static final Claim B = new Claim(TASK, "b", "worker-2", 0);
    private static final Lease BASE = new Lease(ORIGINAL, "z", ACTIVE);
    private static final Lease INVALID = new Lease(ORIGINAL, "z", INVALIDATED);
    private static final TaskSnapshot INITIAL = running(ORIGINAL, BASE);
    private static final TaskSnapshot FIRST = running(A, new Lease(A, "q", ACTIVE));
    private static final TaskSnapshot SECOND = running(B, new Lease(B, "a", ACTIVE));
    private static final Duration WAIT = Duration.ofSeconds(3);
    private static final Scenario SCENARIO = ConcurrentWorkerReassignmentScenario.create(TASK, WAIT);

    private static TaskSnapshot running(Claim owner, Lease lease) {
        return new TaskSnapshot(TASK, RUNNING, Optional.of(owner), Map.of(), Optional.empty(), Optional.ofNullable(lease));
    }

    private static Reassignment transfer(UUID id, Claim replacement) {
        return new Reassignment(id, TRANSFERRED, Optional.of(replacement));
    }

    private static Reassignment noEffect(UUID id) {
        return new Reassignment(id, NO_EFFECT, Optional.empty());
    }

    @Test
    void bothSubmissionsAreVisibleWhenTheFirstAdapterCallStarts() throws Exception {
        var recorder = new EventRecorder();
        var run = ScenarioRun.start(SCENARIO.scenarioId());
        var target = new Target(Mode.NEITHER) {
            @Override
            public void attemptReassignment(ScenarioRun run, Lease lease, UUID id, Duration timeout)
                    throws InterruptedException {
                // Inspect the live recorder before waiting for the other call or importing target history.
                var atEntry = recorder.eventsForRun(run);
                history.record(boundary(run, REASSIGNMENT_STARTED, ORIGINAL, Reassignment.pending(id), INITIAL));
                assertEquals(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED, REASSIGNMENT_SUBMITTED, REASSIGNMENT_SUBMITTED),
                        atEntry.stream().map(ReliabilityEvent::type).toList());
                assertTrue(atEntry.stream().anyMatch(e -> e.reassignment().equals(Optional.of(Reassignment.pending(id)))));

                var started = runs.get(run).bothStarted;
                started.countDown();
                started.await();
                history.record(boundary(run, REASSIGNMENT_FINISHED, ORIGINAL, noEffect(id), INITIAL));
            }
        };

        SCENARIO.action().perform(run, target, recorder, FailureInjector.of(Map.of()));
        assertEquals(List.of(REASSIGNMENT_STARTED, REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED, REASSIGNMENT_FINISHED),
                target.history.events().stream().map(ReliabilityEvent::type).toList());
        var result = SCENARIO.evaluate(run, target.capabilities(), recorder.eventsForRun(run));
        assertEquals(PASS, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"FIRST_WINS", "SECOND_WINS", "NEITHER", "LOSER_FIRST",
            "REVOKE", "ECHO", "NOISE"})
    void verifiesBothTargetStartsAndTheIndependentFinalRead(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var s = target.runs.get(result.run());
        assertEquals("INV-016", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status(), mode.name());
        assertEquals(2, s.reads);
        assertEquals(2, s.threads.size());
        assertTrue(s.threads.stream().allMatch(Thread::isVirtual));
        var events = result.events();
        assertTrue(events.stream().allMatch(e -> e.belongsTo(result.run()) && e.task().equals(Optional.of(TASK))));
        assertEquals(INITIAL, events.get(1).taskSnapshot().orElseThrow());
        assertEquals(List.of(REASSIGNMENT_SUBMITTED, REASSIGNMENT_SUBMITTED, REASSIGNMENT_STARTED, REASSIGNMENT_STARTED),
                events.subList(2, 6).stream().map(ReliabilityEvent::type).toList());
        var requested = Set.of(s.first.get(), s.second);
        for (var type : List.of(REASSIGNMENT_SUBMITTED, REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED)) {
            var pair = events.stream().filter(e -> e.type() == type).toList();
            assertEquals(2, pair.size());
            assertEquals(requested, Set.of(pair.getFirst().reassignment().orElseThrow().requestId(),
                    pair.getLast().reassignment().orElseThrow().requestId()));
            assertTrue(pair.stream().allMatch(e -> e.claim().equals(Optional.of(ORIGINAL))));
        }
        var finishes = events.stream().filter(e -> e.type() == REASSIGNMENT_FINISHED).toList();
        assertTrue(events.get(5).timestamp().isAfter(finishes.getFirst().timestamp()));
        var effects = finishes.stream().map(e -> e.reassignment().orElseThrow()).filter(r -> r.effect() == TRANSFERRED).toList();
        if (mode == Mode.NEITHER) assertTrue(effects.isEmpty());
        else assertEquals(List.of(mode == Mode.SECOND_WINS ? transfer(s.second, B) : transfer(s.first.get(), A)), effects);
        var expected = mode == Mode.NEITHER ? INITIAL : mode == Mode.SECOND_WINS ? SECOND : FIRST;
        assertEquals(TASK_SNAPSHOT_OBSERVED, events.getLast().type());
        assertEquals(expected, events.getLast().taskSnapshot().orElseThrow());
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"DOUBLE", "DOUBLE_NO_READ", "DOUBLE_ONE_VISIBLE", "RESTORED",
            "RESTORED_EVENT", "RESTORED_LEASE", "TWO_ACTIVE", "OLD_ACTIVE", "INVALID_WINNER", "TERMINAL_OWNER",
            "DOUBLE_MISSING_SNAPSHOTS", "RESTORED_AFTER_CONFLICT"})
    void preservesIndependentConflicts(Mode mode) throws Exception {
        var result = new Target(mode).execute();
        assertEquals(FAIL, result.invariantResult().status(), mode.name());
        if (mode == Mode.DOUBLE_NO_READ) assertEquals(UNKNOWN, result.events().getLast().taskSnapshot().orElseThrow().state());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"OWNERLESS_ORIGINAL", "OWNERLESS_REPLACEMENT"})
    void runningTaskWithActiveLeaseRequiresAnOwnerEvenWithoutATransfer(Mode mode) throws Exception {
        var result = new Target(mode).execute();
        var effects = result.events().stream().filter(e -> e.type() == REASSIGNMENT_FINISHED)
                .map(e -> e.reassignment().orElseThrow().effect()).toList();
        boolean neither = mode == Mode.OWNERLESS_ORIGINAL;
        assertEquals(neither ? List.of(NO_EFFECT, NO_EFFECT) : List.of(TRANSFERRED, NO_EFFECT), effects);
        var snapshot = result.events().getLast().taskSnapshot().orElseThrow();
        assertEquals(RUNNING, snapshot.state());
        assertTrue(snapshot.activeClaim().isEmpty());
        assertEquals(neither ? INITIAL.lease() : FIRST.lease(), snapshot.lease());
        assertEquals(ACTIVE, snapshot.lease().orElseThrow().status());
        assertEquals(FAIL, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_SUBMIT", "NO_CLAIM", "NO_LEASE", "NO_START", "NO_FINISH",
            "NO_RESULT", "NO_FINAL", "UNKNOWN_FINAL", "NO_FINAL_LEASE", "WRONG_START", "WRONG_FINISH",
            "WRONG_GRANT", "WRONG_REVISION", "WRONG_RUN", "MISSING_ID", "DUPLICATE_START", "DUPLICATE_FINISH",
            "SERIAL", "NO_RELEASE", "LATE_REVOKE", "WRONG_REVOKE", "UNATTRIBUTED", "SAME_GRANT", "SAME_WORKER",
            "BOTH_REPORT_SAME_GRANT", "CHANGED_LEASE", "UNEXPLAINED_OWNER", "CHANGED_ORIGINAL",
            "CONTRADICTORY_FINISH", "NO_FINISH_SNAPSHOT", "SAME_REQUEST_TWO_RESULTS", "OWNERLESS_NO_LEASE"})
    void incompleteOrAmbiguousEvidenceCannotProveConsistency(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertEquals(INCONCLUSIVE, result.invariantResult().status(), mode.name());
        if (mode == Mode.NO_SUBMIT || mode == Mode.NO_CLAIM || mode == Mode.NO_LEASE) {
            assertTrue(target.runs.get(result.run()).threads.isEmpty());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"COLLISION", "DISPUTED_TRANSFER", "DOUBLE_COLLISION"})
    void removesBothDisputedPayloadsAndKeepsIndependentFailureEvidence(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var id = target.runs.get(result.run()).disputed;
        assertNotNull(id);
        assertTrue(result.events().stream().noneMatch(e -> e.eventId().equals(id)));
        assertFalse(result.invariantResult().evidenceEventIds().contains(id));
        assertTrue(result.events().stream().anyMatch(e -> e.type() == EVENT_ID_COLLISION));
        assertEquals(mode == Mode.DOUBLE_COLLISION ? FAIL : INCONCLUSIVE, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "TASK_OBSERVATION",
            "CONCURRENT_REASSIGNMENT", "EVIDENCE_COLLECTION"})
    void requiredOperationsAreIndependent(Capability missing) throws Exception {
        var target = new Target(Mode.NEITHER);
        assertEquals(target.operations, SCENARIO.requiredCapabilities());
        target.operations.remove(missing);
        target.operations.addAll(Set.of(HEARTBEAT_REASSIGNMENT_RACE, COMPLETION_REASSIGNMENT_RACE,
                CANCELLATION_REASSIGNMENT_RACE));
        assertEquals(UNSUPPORTED, target.execute().invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @Test
    void sameTaskAndClaimsStayIsolatedWhenAllFourCallsOverlap() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(target::execute);
            var second = pool.submit(target::execute);
            var a = first.get();
            var b = second.get();
            assertNotEquals(a.run(), b.run());
            var requests = new HashSet<UUID>();
            for (var result : List.of(a, b)) {
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
                var state = target.runs.get(result.run());
                assertTrue(requests.add(state.first.get()));
                assertTrue(requests.add(state.second));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"INTERRUPT", "ERROR"})
    void preservesOriginalFailureAndInterruptsPeer(Mode mode) {
        var target = new Target(mode);
        if (mode == Mode.INTERRUPT) assertSame(target.interruption, assertThrows(InterruptedException.class, target::execute));
        else assertSame(target.failure, assertThrows(IllegalStateException.class, target::execute));
        assertEquals(1, target.stopped.getCount());
        assertEquals(1, target.runs.values().iterator().next().reads);
    }

    @Test
    void callerInterruptionStopsBothWorkers() throws Exception {
        var target = new Target(Mode.BLOCK_BOTH);
        var outcome = new AtomicReference<Throwable>();
        var runner = Thread.startVirtualThread(() -> {
            try {
                target.execute();
            } catch (Throwable failure) {
                outcome.set(failure);
            }
        });
        try {
            target.blocked.await();
        } finally {
            runner.interrupt();
            runner.join();
        }
        assertInstanceOf(InterruptedException.class, outcome.get());
        assertEquals(0, target.stopped.getCount());
        assertEquals(1, target.runs.values().iterator().next().reads);
    }

    @Test
    void validatesContractAndEvidence() {
        var run = ScenarioRun.start(SCENARIO.scenarioId());
        var id = UUID.randomUUID();
        SystemAdapter inconsistent = () -> new AdapterCapabilities(Set.of(CONCURRENT_REASSIGNMENT));
        assertThrows(IllegalStateException.class, () -> inconsistent.attemptReassignment(run, BASE, id, WAIT));
        assertThrows(IllegalArgumentException.class, () -> ConcurrentWorkerReassignmentScenario.create(TASK, Duration.ZERO));
        assertThrows(NullPointerException.class, () -> ConcurrentWorkerReassignmentScenario.create(null, WAIT));
        assertThrows(NullPointerException.class, () -> Reassignment.pending(null));
        assertThrows(IllegalArgumentException.class, () -> new Reassignment(id, TRANSFERRED, Optional.empty()));
        assertThrows(IllegalArgumentException.class, () -> new Reassignment(id, NO_EFFECT, Optional.of(A)));
        assertThrows(IllegalArgumentException.class, () -> boundary(run, REASSIGNMENT_STARTED, ORIGINAL, transfer(id, A), INITIAL));
        assertThrows(IllegalArgumentException.class, () -> boundary(run, HEARTBEAT_RECEIVED, ORIGINAL, noEffect(id), INITIAL));
        var other = new Claim(new TaskHandle("other"), "a", "worker-1", 0);
        assertThrows(IllegalArgumentException.class, () -> boundary(run, REASSIGNMENT_FINISHED, ORIGINAL, transfer(id, other), FIRST));
        assertThrows(IllegalArgumentException.class, () -> new ReliabilityEvent(UUID.randomUUID(), run.scenarioId(),
                REASSIGNMENT_FINISHED, Instant.EPOCH, Optional.of(TASK), Optional.of(ORIGINAL), "mixed", Optional.of(FIRST),
                Optional.empty(), Optional.empty(), Optional.of(run.executionId()), Optional.empty(), Optional.of(id),
                Optional.of(noEffect(id))));
    }

    private enum Mode {
        FIRST_WINS, SECOND_WINS, NEITHER, LOSER_FIRST, REVOKE, ECHO, NOISE, DOUBLE, DOUBLE_NO_READ,
        DOUBLE_ONE_VISIBLE, RESTORED, RESTORED_EVENT, RESTORED_LEASE, TWO_ACTIVE, OLD_ACTIVE, INVALID_WINNER,
        TERMINAL_OWNER, OWNERLESS_ORIGINAL, OWNERLESS_REPLACEMENT, OWNERLESS_NO_LEASE,
        NO_SUBMIT, NO_CLAIM, NO_LEASE, NO_START, NO_FINISH, NO_RESULT, NO_FINAL, UNKNOWN_FINAL,
        NO_FINAL_LEASE, WRONG_START, WRONG_FINISH, WRONG_GRANT, WRONG_REVISION, WRONG_RUN, MISSING_ID,
        DUPLICATE_START, DUPLICATE_FINISH, SERIAL, NO_RELEASE, LATE_REVOKE, WRONG_REVOKE, UNATTRIBUTED,
        SAME_GRANT, SAME_WORKER, BOTH_REPORT_SAME_GRANT, CHANGED_LEASE, UNEXPLAINED_OWNER, CHANGED_ORIGINAL,
        COLLISION, DISPUTED_TRANSFER, DOUBLE_COLLISION, INTERRUPT, ERROR, BLOCK_BOTH, SHARED,
        DOUBLE_MISSING_SNAPSHOTS, RESTORED_AFTER_CONFLICT, CONTRADICTORY_FINISH, NO_FINISH_SNAPSHOT, SAME_REQUEST_TWO_RESULTS
    }

    private static ReliabilityEvent boundary(ScenarioRun run, EventType type, Claim original,
                                             Reassignment attempt, TaskSnapshot state) {
        return ReliabilityEvent.reassignment(run, type, type == REASSIGNMENT_STARTED ? Instant.MAX : Instant.EPOCH,
                original, attempt, Optional.ofNullable(state), "Target evidence");
    }

    private static final class State {
        final AtomicReference<UUID> first = new AtomicReference<>();
        UUID second;
        final Set<Thread> threads = ConcurrentHashMap.newKeySet();
        final CountDownLatch entered = new CountDownLatch(2);
        final CountDownLatch firstStarted = new CountDownLatch(1);
        final CountDownLatch bothStarted = new CountDownLatch(2);
        final CountDownLatch firstOutcome = new CountDownLatch(1);
        UUID disputed;
        int reads;
    }

    private static class Target implements SystemAdapter {
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                CONCURRENT_REASSIGNMENT, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, State> runs = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final CountDownLatch allCalls = new CountDownLatch(4);
        final CountDownLatch blocked = new CountDownLatch(2);
        final CountDownLatch stopped = new CountDownLatch(2);
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final InterruptedException interruption = new InterruptedException("Interrupted reassignment");
        final IllegalStateException failure = new IllegalStateException("Reassignment failed");
        final Mode mode;

        Target(Mode mode) { this.mode = mode; }
        ScenarioResult execute() throws InterruptedException { return new DefaultScenarioExecution().execute(SCENARIO, this); }
        public AdapterCapabilities capabilities() { return new AdapterCapabilities(operations); }
        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) { return history.events(); }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            assertNull(runs.putIfAbsent(run, new State()));
            if (mode == Mode.SHARED) broken.compareAndSet(null, run);
            if (mode == Mode.NOISE) emit(ReliabilityEvent.create(run, TASK_REASSIGNED, Instant.EPOCH,
                    Optional.of(TASK), Optional.of(B), "Prior observation", SECOND));
            return new OperationResult(mode == Mode.NO_SUBMIT ? OperationResult.Outcome.INDETERMINATE
                    : OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            assertEquals(WAIT, timeout);
            return mode == Mode.NO_CLAIM ? Optional.empty() : Optional.of(ORIGINAL);
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var s = runs.get(run);
            if (++s.reads == 1) return mode == Mode.NO_LEASE ? running(ORIGINAL, null) : INITIAL;
            return switch (mode) {
                case NO_FINAL, DOUBLE_NO_READ -> null;
                case NEITHER, RESTORED, RESTORED_AFTER_CONFLICT, SERIAL -> INITIAL;
                case SECOND_WINS, DOUBLE, UNEXPLAINED_OWNER -> SECOND;
                case RESTORED_LEASE, OWNERLESS_ORIGINAL -> new TaskSnapshot(TASK, RUNNING, Optional.empty(), Map.of(), Optional.empty(), INITIAL.lease());
                case OWNERLESS_REPLACEMENT -> new TaskSnapshot(TASK, RUNNING, Optional.empty(), Map.of(), Optional.empty(), FIRST.lease());
                case OWNERLESS_NO_LEASE -> new TaskSnapshot(TASK, RUNNING, Optional.empty(), Map.of(), Optional.empty());
                case TWO_ACTIVE -> running(A, SECOND.lease().orElseThrow());
                case OLD_ACTIVE -> running(A, BASE);
                case INVALID_WINNER -> running(A, new Lease(A, "q", INVALIDATED));
                case TERMINAL_OWNER -> new TaskSnapshot(TASK, CANCELLED, Optional.of(A), Map.of(), Optional.empty());
                case NO_FINAL_LEASE -> running(A, null);
                case CHANGED_LEASE -> running(A, new Lease(A, "other", ACTIVE));
                case CHANGED_ORIGINAL -> running(ORIGINAL, new Lease(ORIGINAL, "other", ACTIVE));
                case UNKNOWN_FINAL -> new TaskSnapshot(TASK, UNKNOWN, Optional.empty(), Map.of(), Optional.empty());
                default -> FIRST;
            };
        }

        public void attemptReassignment(ScenarioRun run, Lease lease, UUID id, Duration timeout) throws InterruptedException {
            assertEquals(BASE, lease);
            assertEquals(WAIT, timeout);
            var s = runs.get(run);
            boolean first = s.first.compareAndSet(null, id);
            if (!first) s.second = id;
            s.threads.add(Thread.currentThread());
            s.entered.countDown();
            s.entered.await();
            assertNotEquals(s.first.get(), s.second);
            if (mode == Mode.SHARED) {
                allCalls.countDown();
                allCalls.await();
            }
            if (mode == Mode.BLOCK_BOTH || mode == Mode.ERROR || mode == Mode.INTERRUPT) {
                if (mode != Mode.BLOCK_BOTH && first) {
                    blocked.countDown();
                    blocked.await();
                    if (mode == Mode.ERROR) throw failure;
                    throw interruption;
                }
                blocked.countDown();
                try {
                    new CountDownLatch(1).await();
                } finally {
                    stopped.countDown();
                }
            }

            if (!first) s.firstStarted.await();
            if (!first && mode == Mode.SERIAL) s.firstOutcome.await();
            if (first || mode != Mode.NO_START) {
                var start = boundary(run, REASSIGNMENT_STARTED, ORIGINAL,
                        Reassignment.pending(!first && mode == Mode.WRONG_START ? UUID.randomUUID() : id),
                        !first && mode == Mode.WRONG_REVISION ? running(ORIGINAL, new Lease(ORIGINAL, "other", ACTIVE)) : INITIAL);
                emit(start);
                if (!first && mode == Mode.DUPLICATE_START) emit(boundary(run, REASSIGNMENT_STARTED, ORIGINAL,
                        Reassignment.pending(id), INITIAL));
            }
            if (first) s.firstStarted.countDown();
            s.bothStarted.countDown();
            if (mode != Mode.SERIAL) s.bothStarted.await();
            boolean secondFinishesFirst = mode == Mode.SECOND_WINS || mode == Mode.LOSER_FIRST;
            boolean goesFirst = secondFinishesFirst ? !first : first;
            if (!goesFirst) s.firstOutcome.await();
            finish(run, s, id, first);
            if (goesFirst) s.firstOutcome.countDown();
        }

        private void finish(ScenarioRun run, State s, UUID id, boolean first) {
            if (mode == Mode.NOISE) {
                emit(boundary(ScenarioRun.start(run.scenarioId()), REASSIGNMENT_FINISHED, ORIGINAL, transfer(id, B), SECOND));
                var other = new Claim(new TaskHandle("other"), ORIGINAL.ownershipId(), ORIGINAL.workerId(), 0);
                emit(boundary(run, REASSIGNMENT_FINISHED, other, noEffect(id), null));
            }
            boolean neither = mode == Mode.NEITHER || mode == Mode.SERIAL || mode == Mode.CHANGED_ORIGINAL
                    || mode == Mode.OWNERLESS_ORIGINAL;
            boolean both = mode == Mode.DOUBLE || mode == Mode.DOUBLE_NO_READ || mode == Mode.DOUBLE_COLLISION
                    || mode == Mode.DOUBLE_ONE_VISIBLE || mode == Mode.DOUBLE_MISSING_SNAPSHOTS || run.equals(broken.get());
            boolean wins = !neither && (both || (mode == Mode.SECOND_WINS ? !first : first));
            Claim next = first ? A : B;
            if (mode == Mode.SAME_GRANT) next = ORIGINAL;
            if (mode == Mode.SAME_WORKER) next = new Claim(TASK, "new", ORIGINAL.workerId(), 0);
            if (mode == Mode.BOTH_REPORT_SAME_GRANT) {
                next = A;
                wins = true;
            }
            TaskSnapshot snapshot = wins ? running(next, INVALID) : mode == Mode.SECOND_WINS ? SECOND : FIRST;
            if (neither || !first && mode == Mode.LOSER_FIRST) snapshot = INITIAL;
            if (mode == Mode.SAME_GRANT) snapshot = INITIAL;
            if (mode == Mode.DOUBLE_ONE_VISIBLE) snapshot = FIRST;
            if (first && (mode == Mode.CONTRADICTORY_FINISH || mode == Mode.RESTORED_AFTER_CONFLICT)) snapshot = INITIAL;
            if (mode == Mode.DOUBLE_MISSING_SNAPSHOTS || !first && mode == Mode.NO_FINISH_SNAPSHOT) snapshot = null;
            if (mode == Mode.NO_RELEASE || mode == Mode.REVOKE || mode == Mode.LATE_REVOKE
                    || mode == Mode.WRONG_REVOKE || mode == Mode.UNATTRIBUTED) snapshot = FIRST;
            if (first && mode == Mode.REVOKE) emit(boundary(run, OWNERSHIP_REVOKED, ORIGINAL, Reassignment.pending(id), null));
            if (first && mode == Mode.WRONG_REVOKE) emit(boundary(run, OWNERSHIP_REVOKED, ORIGINAL, Reassignment.pending(s.second), null));
            if (first && mode == Mode.UNATTRIBUTED) emit(ReliabilityEvent.create(run, OWNERSHIP_REVOKED,
                    Instant.EPOCH, Optional.of(TASK), Optional.of(ORIGINAL), "Uncorrelated release"));
            if (!first && mode == Mode.NO_FINISH) return;
            var result = wins ? transfer(id, next) : noEffect(id);
            if (!first && mode == Mode.NO_RESULT) result = Reassignment.pending(id);
            if (!first && mode == Mode.WRONG_FINISH) result = noEffect(UUID.randomUUID());
            var end = boundary(!first && mode == Mode.WRONG_RUN ? ScenarioRun.start(run.scenarioId()) : run,
                    REASSIGNMENT_FINISHED, !first && mode == Mode.WRONG_GRANT ? A : ORIGINAL, result, snapshot);
            if (!first && mode == Mode.MISSING_ID) end = ReliabilityEvent.create(run, REASSIGNMENT_FINISHED,
                    Instant.EPOCH, Optional.of(TASK), Optional.of(ORIGINAL), "Missing ID", snapshot);
            emit(end);
            if (first && mode == Mode.LATE_REVOKE) emit(boundary(run, OWNERSHIP_REVOKED, ORIGINAL, Reassignment.pending(id), null));
            if (first && mode == Mode.DUPLICATE_FINISH) emit(boundary(run, REASSIGNMENT_FINISHED, ORIGINAL, result, snapshot));
            if (first && mode == Mode.SAME_REQUEST_TWO_RESULTS) {
                emit(boundary(run, REASSIGNMENT_FINISHED, ORIGINAL, transfer(id, B), SECOND));
            }
            if (!first && mode == Mode.RESTORED_EVENT) emit(ReliabilityEvent.create(run, CLAIM_ACQUIRED,
                    Instant.EPOCH, Optional.of(TASK), Optional.of(ORIGINAL), "Original restored", INITIAL));
            if (first && (mode == Mode.COLLISION || mode == Mode.DOUBLE_COLLISION || mode == Mode.DISPUTED_TRANSFER)) {
                var disputed = mode == Mode.DISPUTED_TRANSFER ? end : ReliabilityEvent.create(run, CLAIM_ACQUIRED,
                        Instant.EPOCH, Optional.of(TASK), Optional.of(ORIGINAL), "Spurious restoration", INITIAL);
                if (disputed != end) emit(disputed);
                s.disputed = disputed.eventId();
                emit(new ReliabilityEvent(s.disputed, run.scenarioId(), OWNERSHIP_REVOKED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(ORIGINAL), "Conflicting payload", Optional.empty(),
                        Optional.empty(), Optional.empty(), Optional.of(run.executionId())));
            }
        }

        private void emit(ReliabilityEvent event) {
            history.record(event);
            if (mode == Mode.ECHO) history.record(event);
        }
    }
}
