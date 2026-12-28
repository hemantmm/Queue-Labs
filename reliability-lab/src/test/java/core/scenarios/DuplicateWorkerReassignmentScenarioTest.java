package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
import core.events.ReliabilityEvent.Reassignment;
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
import static core.events.ReliabilityEvent.Reassignment.Effect.*;
import static core.invariants.InvariantStatus.*;
import static core.model.TaskSnapshot.Lease.Status.*;
import static core.model.TaskState.RUNNING;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class DuplicateWorkerReassignmentScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim ORIGINAL = new Claim(TASK, "grant-0", "worker-0", 0);
    private static final Claim A = new Claim(TASK, "grant-1", "worker-1", 0);
    private static final Claim B = new Claim(TASK, "grant-2", "worker-1", 0);
    private static final Lease BASE = new Lease(ORIGINAL, "z", ACTIVE);
    private static final Lease FIRST = new Lease(A, "a", ACTIVE);
    private static final Lease SECOND = new Lease(B, "k", ACTIVE);
    private static final Duration WAIT = Duration.ofSeconds(2);
    private static final Scenario SCENARIO = DuplicateWorkerReassignmentScenario.create(TASK, WAIT);

    private static TaskSnapshot running(Claim owner, Lease lease) {
        return new TaskSnapshot(TASK, RUNNING, Optional.ofNullable(owner), Map.of(), Optional.empty(),
                Optional.ofNullable(lease));
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"CACHED", "REJECTED", "LATE", "NEITHER", "ECHO", "REVOKE", "NOISE"})
    void twoDeliveriesUseOneOriginalLeaseAndTwoIndependentlyObservedResults(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertEquals("INV-017", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        var state = target.runs.get(result.run());
        assertEquals(2, state.calls);
        assertEquals(3, state.reads);
        assertEquals(2, state.deliveries.size());
        assertEquals(mode == Mode.NEITHER ? 0 : 1, state.transfers);
        if (mode == Mode.CACHED) assertEquals(2, state.acceptances);
        if (mode == Mode.REJECTED) assertEquals(1, state.acceptances);

        var events = result.events();
        assertTrue(events.stream().allMatch(e -> e.belongsTo(result.run()) && e.task().equals(Optional.of(TASK))));
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
        var relevant = events.stream().filter(e -> e.type() != OWNERSHIP_REVOKED).toList();
        assertEquals(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED,
                REASSIGNMENT_SUBMITTED, REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED, TASK_SNAPSHOT_OBSERVED,
                REASSIGNMENT_SUBMITTED, REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED, TASK_SNAPSHOT_OBSERVED),
                relevant.stream().map(ReliabilityEvent::type).toList());
        for (int i = 0; i < 2; i++) {
            var window = relevant.subList(2 + 4 * i, 6 + 4 * i);
            for (var event : window.subList(0, 3)) {
                assertEquals(ORIGINAL, event.claim().orElseThrow());
                var attempt = event.reassignment().orElseThrow();
                assertEquals(state.request, attempt.requestId());
                assertEquals(state.deliveries.get(i), attempt.deliveryId().orElseThrow());
            }
            assertTrue(window.get(1).timestamp().isAfter(window.get(2).timestamp()));
            boolean changed = mode != Mode.NEITHER && (mode == Mode.LATE ? i == 1 : i == 0);
            assertEquals(changed ? TRANSFERRED : NO_EFFECT, window.get(2).reassignment().orElseThrow().effect());
            var expected = mode == Mode.NEITHER || mode == Mode.LATE && i == 0 ? BASE : FIRST;
            assertEquals(running(expected.grant(), expected), window.getLast().taskSnapshot().orElseThrow());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"EXTERNAL_OWNER", "UNCONFIRMED_TRANSFER"})
    void originalOwnerRequiresAnIndependentlyConfirmedTransferToProveRestoration(Mode mode) throws Exception {
        var result = new Target(mode).execute();
        var events = result.events();
        var firstStart = events.stream().filter(e -> e.type() == REASSIGNMENT_STARTED).findFirst().orElseThrow();
        var finishes = events.stream().filter(e -> e.type() == REASSIGNMENT_FINISHED).toList();
        boolean external = mode == Mode.EXTERNAL_OWNER;
        assertEquals(running(ORIGINAL, BASE), events.get(1).taskSnapshot().orElseThrow());
        assertEquals(external ? running(A, FIRST) : running(ORIGINAL, BASE), firstStart.taskSnapshot().orElseThrow());
        assertEquals(List.of(external ? NO_EFFECT : TRANSFERRED, NO_EFFECT),
                finishes.stream().map(e -> e.reassignment().orElseThrow().effect()).toList());
        assertEquals(external ? Optional.empty() : Optional.of(A),
                finishes.getFirst().reassignment().orElseThrow().replacement());
        assertEquals(running(A, FIRST), finishes.getFirst().taskSnapshot().orElseThrow());
        assertEquals(List.of(running(ORIGINAL, BASE), running(ORIGINAL, BASE)), events.stream()
                .filter(e -> e.type() == TASK_SNAPSHOT_OBSERVED).map(e -> e.taskSnapshot().orElseThrow()).toList());
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"DOUBLE", "RESTORED", "MISMATCH", "OWNERLESS", "INVALID",
            "TERMINAL_OWNER", "DOUBLE_NO_READ", "RESTORED_NO_DECISION", "RESTORED_AT_START", "DOUBLE_EXTRA_DECISION"})
    void failsForIndependentOwnershipViolations(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertEquals(FAIL, result.invariantResult().status());
        if (mode == Mode.DOUBLE) {
            assertEquals(2, target.runs.get(result.run()).transfers);
            assertEquals(List.of(FIRST, SECOND), result.events().stream().filter(e -> e.type() == TASK_SNAPSHOT_OBSERVED)
                    .map(e -> e.taskSnapshot().orElseThrow().lease().orElseThrow()).toList());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_SUBMIT", "NO_CLAIM", "NO_BASE", "NO_FIRST_READ", "NO_FINAL",
            "NO_LEASE", "NO_START", "NO_FINISH", "NO_SNAPSHOT", "NO_RELEASE", "MISSING_DELIVERY", "WRONG_ID",
            "WRONG_DELIVERY", "WRONG_GRANT", "WRONG_RUN", "REVERSED", "EXTRA_START", "EXTRA_FINISH",
            "UNCERTAIN", "REPEATED_TRANSFER", "CHANGED_REVISION", "OTHER_OWNER", "COMPETING", "WRONG_START",
            "REUSED_DELIVERY", "MISSING_START_ID", "UNATTRIBUTED"})
    void incompleteEvidenceIsInconclusive(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertEquals(INCONCLUSIVE, result.invariantResult().status(), mode.name());
        if (mode == Mode.NO_SUBMIT || mode == Mode.NO_CLAIM || mode == Mode.NO_BASE) {
            assertEquals(0, target.runs.get(result.run()).calls);
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"DISPUTED", "DOUBLE_COLLISION"})
    void lateCollisionExcludesBothPayloadsButKeepsIndependentViolations(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var disputed = target.runs.get(result.run()).disputed.eventId();
        assertTrue(result.events().stream().anyMatch(e -> e.type() == EVENT_ID_COLLISION));
        assertFalse(result.events().stream().anyMatch(e -> e.eventId().equals(disputed)));
        assertFalse(result.invariantResult().evidenceEventIds().contains(disputed));
        assertEquals(mode == Mode.DISPUTED ? INCONCLUSIVE : FAIL, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "TASK_OBSERVATION",
            "REASSIGNMENT_REPLAY", "EVIDENCE_COLLECTION"})
    void requiresOnlyOperationalSupport(Capability missing) throws Exception {
        var target = new Target(Mode.CACHED);
        assertEquals(target.operations, SCENARIO.requiredCapabilities());
        target.operations.remove(missing);
        target.operations.add(CONCURRENT_REASSIGNMENT);
        assertEquals(UNSUPPORTED, target.execute().invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @Test
    void sameTaskAndGrantsAcrossOverlappingRuns() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var left = pool.submit(target::execute);
            var right = pool.submit(target::execute);
            var requests = new HashSet<UUID>();
            var deliveries = new HashSet<UUID>();
            for (var result : List.of(left.get(), right.get())) {
                var state = target.runs.get(result.run());
                assertTrue(requests.add(state.request));
                state.deliveries.forEach(id -> assertTrue(deliveries.add(id)));
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
            }
            assertEquals(4, deliveries.size());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"BLOCK_FIRST", "BLOCK_REPLAY"})
    void interruptionPropagatesAndReleasesDelivery(Mode mode) throws Exception {
        var target = new Target(mode);
        var outcome = new AtomicReference<Throwable>();
        var caller = Thread.startVirtualThread(() -> {
            try {
                target.execute();
            } catch (Throwable t) {
                outcome.set(t);
            }
        });
        try {
            target.entered.await();
        } finally {
            caller.interrupt();
            caller.join();
        }
        assertInstanceOf(InterruptedException.class, outcome.get());
        assertEquals(0, target.released.getCount());
        var state = target.runs.values().iterator().next();
        assertEquals(mode == Mode.BLOCK_FIRST ? 1 : 2, state.calls);
        assertEquals(state.calls, state.reads);
    }

    @Test
    void exceptionAbortsBeforeReplayAndPreservesCleanup() {
        var target = new Target(Mode.ERROR);
        assertSame(target.failure, assertThrows(IllegalStateException.class, target::execute));
        assertEquals(0, target.released.getCount());
        assertEquals(1, target.runs.values().iterator().next().calls);
    }

    @Test
    void validatesReplayContract() {
        var run = ScenarioRun.start(SCENARIO.scenarioId());
        var request = UUID.randomUUID();
        var delivery = UUID.randomUUID();
        SystemAdapter legacy = () -> new AdapterCapabilities(Set.of(CONCURRENT_REASSIGNMENT));
        SystemAdapter inconsistent = () -> new AdapterCapabilities(Set.of(REASSIGNMENT_REPLAY));
        assertThrows(UnsupportedOperationException.class, () -> legacy.attemptReassignment(run, BASE, request, delivery, WAIT));
        assertThrows(IllegalStateException.class, () -> inconsistent.attemptReassignment(run, BASE, request, delivery, WAIT));
        assertThrows(NullPointerException.class, () -> legacy.attemptReassignment(run, BASE, request, null, WAIT));
        assertThrows(IllegalArgumentException.class, () -> legacy.attemptReassignment(run, BASE, request, request, WAIT));
        assertThrows(IllegalArgumentException.class, () -> legacy.attemptReassignment(run, BASE, request, delivery, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> Reassignment.pending(request, request));
        assertThrows(IllegalArgumentException.class, () -> DuplicateWorkerReassignmentScenario.create(TASK, Duration.ZERO));
        assertThrows(NullPointerException.class, () -> DuplicateWorkerReassignmentScenario.create(null, WAIT));
    }

    enum Mode {
        EXTERNAL_OWNER, UNCONFIRMED_TRANSFER,
        CACHED, REJECTED, LATE, NEITHER, ECHO, REVOKE, NOISE, DOUBLE, DOUBLE_EXTRA_DECISION, RESTORED, RESTORED_AT_START, MISMATCH, OWNERLESS, INVALID,
        TERMINAL_OWNER, DOUBLE_NO_READ, RESTORED_NO_DECISION, NO_SUBMIT, NO_CLAIM, NO_BASE, NO_FIRST_READ, NO_FINAL,
        NO_LEASE, NO_START, NO_FINISH, NO_SNAPSHOT, NO_RELEASE, MISSING_DELIVERY, WRONG_ID, WRONG_DELIVERY,
        WRONG_GRANT, WRONG_RUN, REVERSED, EXTRA_START, EXTRA_FINISH, UNCERTAIN, REPEATED_TRANSFER, CHANGED_REVISION,
        OTHER_OWNER, COMPETING, WRONG_START, REUSED_DELIVERY, MISSING_START_ID, UNATTRIBUTED, DISPUTED,
        DOUBLE_COLLISION, SHARED, BLOCK_FIRST, BLOCK_REPLAY, ERROR
    }

    private static final class State {
        int calls, reads, transfers, acceptances;
        UUID request;
        final List<UUID> deliveries = new ArrayList<>();
        Lease current = BASE;
        ReliabilityEvent disputed;
    }

    private static final class Target implements SystemAdapter {
        final Mode mode;
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                REASSIGNMENT_REPLAY, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, State> runs = new ConcurrentHashMap<>();
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final EventRecorder history = new EventRecorder();
        final CountDownLatch concurrent = new CountDownLatch(2);
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch released = new CountDownLatch(1);
        final IllegalStateException failure = new IllegalStateException("Adapter failed");

        Target(Mode mode) { this.mode = mode; }
        ScenarioResult execute() throws InterruptedException { return new DefaultScenarioExecution().execute(SCENARIO, this); }
        public AdapterCapabilities capabilities() { return new AdapterCapabilities(operations); }
        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) { return history.events(); }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            assertNull(runs.putIfAbsent(run, new State()));
            if (mode == Mode.SHARED) broken.compareAndSet(null, run);
            return new OperationResult(mode == Mode.NO_SUBMIT ? OperationResult.Outcome.INDETERMINATE
                    : OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            assertEquals(WAIT, timeout);
            return mode == Mode.NO_CLAIM ? Optional.empty() : Optional.of(ORIGINAL);
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var s = runs.get(run);
            assertEquals(s.calls, s.reads++);
            if (s.calls == 0 && mode == Mode.NO_BASE || s.calls == 1 && mode == Mode.NO_FIRST_READ) return null;
            if (s.calls == 2) {
                switch (mode) {
                    case NO_FINAL, DOUBLE_NO_READ -> { return null; }
                    case NO_LEASE -> { return running(A, null); }
                    case RESTORED, RESTORED_NO_DECISION -> { return running(ORIGINAL, BASE); }
                    case MISMATCH -> { return running(A, SECOND); }
                    case OWNERLESS -> { return running(null, FIRST); }
                    case INVALID -> { return running(A, new Lease(A, "a", INVALIDATED)); }
                    case TERMINAL_OWNER -> { return new TaskSnapshot(TASK, TaskState.CANCELLED, Optional.of(A), Map.of(), Optional.empty()); }
                    case CHANGED_REVISION -> { return running(A, new Lease(A, "k", ACTIVE)); }
                    case OTHER_OWNER -> { return running(B, SECOND); }
                    default -> { }
                }
            }
            return running(s.current.grant(), s.current);
        }

        public void attemptReassignment(ScenarioRun run, Lease lease, UUID request, UUID delivery, Duration timeout)
                throws InterruptedException {
            var s = runs.get(run);
            assertSame(BASE, lease);
            assertEquals(WAIT, timeout);
            assertEquals(++s.calls, s.reads);
            boolean replay = s.calls == 2;
            if (replay) assertEquals(s.request, request);
            else s.request = request;
            assertFalse(s.deliveries.contains(delivery));
            s.deliveries.add(delivery);
            if (mode == Mode.SHARED && !replay) {
                concurrent.countDown();
                concurrent.await();
            }
            if (mode == Mode.ERROR || mode == Mode.BLOCK_FIRST && !replay || mode == Mode.BLOCK_REPLAY && replay) {
                entered.countDown();
                try {
                    if (mode == Mode.ERROR) throw failure;
                    new CountDownLatch(1).await();
                } finally {
                    released.countDown();
                }
            }

            var prior = s.current;
            var initial = running(prior.grant(), prior);
            if (!replay && mode == Mode.EXTERNAL_OWNER) initial = running(A, FIRST);
            var trace = replay && mode == Mode.REUSED_DELIVERY ? s.deliveries.getFirst() : delivery;
            var pending = Reassignment.pending(request, trace);
            var start = startFor(run, replay && mode == Mode.MISSING_START_ID ? Reassignment.pending(request) : pending,
                    replay && mode == Mode.RESTORED_AT_START ? running(ORIGINAL, BASE)
                            : replay && mode == Mode.WRONG_START ? running(A, new Lease(A, "other", ACTIVE)) : initial);
            if (!replay || mode != Mode.NO_START && mode != Mode.REVERSED) emit(start);
            if (replay && mode == Mode.EXTRA_START) emit(startFor(run, pending, initial));
            if (mode == Mode.NOISE) {
                emit(startFor(ScenarioRun.start(run.scenarioId()), pending, initial));
                var other = new Claim(new TaskHandle("other"), "original", "worker-0", 0);
                emit(boundary(run, REASSIGNMENT_STARTED, other, pending, null));
            }

            boolean twice = mode == Mode.DOUBLE || mode == Mode.DOUBLE_COLLISION || mode == Mode.DOUBLE_NO_READ
                    || mode == Mode.DOUBLE_EXTRA_DECISION || run.equals(broken.get());
            boolean transfer = mode != Mode.NEITHER && mode != Mode.EXTERNAL_OWNER
                    && (mode == Mode.LATE ? replay : !replay || twice);
            boolean cached = mode == Mode.CACHED && replay;
            if (transfer || cached) s.acceptances++;
            if (transfer) {
                s.current = replay && twice ? SECOND : FIRST;
                s.transfers++;
            }
            var result = running(s.current.grant(), s.current);
            if (transfer && mode != Mode.NO_RELEASE && mode != Mode.REVOKE && mode != Mode.DOUBLE_NO_READ) {
                result = running(s.current.grant(), new Lease(prior.grant(), prior.revision(), INVALIDATED));
            }
            if (transfer && mode == Mode.REVOKE) {
                emit(boundary(run, OWNERSHIP_REVOKED, ORIGINAL, pending, null));
            }
            var effect = new Reassignment(request, transfer ? TRANSFERRED : NO_EFFECT,
                    transfer ? Optional.of(s.current.grant()) : Optional.empty(), Optional.of(trace));
            if (!replay && (mode == Mode.EXTERNAL_OWNER || mode == Mode.UNCONFIRMED_TRANSFER)) {
                result = running(A, FIRST);
                s.current = BASE;
            }
            if (replay) {
                switch (mode) {
                    case WRONG_ID -> effect = new Reassignment(UUID.randomUUID(), NO_EFFECT, Optional.empty(), Optional.of(delivery));
                    case WRONG_DELIVERY -> effect = new Reassignment(request, NO_EFFECT, Optional.empty(), Optional.of(s.deliveries.getFirst()));
                    case MISSING_DELIVERY -> effect = new Reassignment(request, NO_EFFECT, Optional.empty());
                    case UNCERTAIN -> effect = pending;
                    case REPEATED_TRANSFER -> effect = new Reassignment(request, TRANSFERRED, Optional.of(A), Optional.of(delivery));
                    case NO_SNAPSHOT -> result = null;
                    case COMPETING -> emit(startFor(run, Reassignment.pending(UUID.randomUUID(), UUID.randomUUID()), initial));
                    case UNATTRIBUTED -> emit(ReliabilityEvent.create(run, TASK_REASSIGNED, Instant.EPOCH,
                            Optional.of(TASK), Optional.of(A), "Unattributed ownership change", result));
                    default -> { }
                }
            }
            var finish = boundary(replay && mode == Mode.WRONG_RUN ? ScenarioRun.start(run.scenarioId()) : run,
                    REASSIGNMENT_FINISHED, replay && mode == Mode.WRONG_GRANT ? A : ORIGINAL, effect, result);
            if (!replay || mode != Mode.NO_FINISH && mode != Mode.RESTORED_NO_DECISION) emit(finish);
            if (replay && mode == Mode.REVERSED) emit(start);
            if (replay && mode == Mode.DOUBLE_EXTRA_DECISION) {
                emit(boundary(run, REASSIGNMENT_FINISHED, ORIGINAL, pending, result));
            }
            if (replay && mode == Mode.EXTRA_FINISH) {
                emit(boundary(run, REASSIGNMENT_FINISHED, ORIGINAL, effect, result));
            }
            if (mode == Mode.DISPUTED || mode == Mode.DOUBLE_COLLISION) {
                if (!replay) {
                    s.disputed = mode == Mode.DISPUTED ? finish : startFor(run, pending, initial);
                    if (mode == Mode.DOUBLE_COLLISION) emit(s.disputed);
                } else {
                    emit(new ReliabilityEvent(s.disputed.eventId(), run.scenarioId(), OWNERSHIP_REVOKED, Instant.EPOCH,
                            Optional.of(TASK), Optional.of(ORIGINAL), "Disputed observation", Optional.empty(),
                            Optional.empty(), Optional.empty(), Optional.of(run.executionId())));
                }
            }
        }

        private ReliabilityEvent startFor(ScenarioRun run, Reassignment attempt, TaskSnapshot state) {
            return boundary(run, REASSIGNMENT_STARTED, ORIGINAL, attempt, state);
        }

        private ReliabilityEvent boundary(ScenarioRun run, EventType type, Claim original,
                                          Reassignment attempt, TaskSnapshot state) {
            return ReliabilityEvent.reassignment(run, type, type == REASSIGNMENT_STARTED ? Instant.MAX : Instant.EPOCH,
                    original, attempt, Optional.ofNullable(state), "Target observation");
        }

        private void emit(ReliabilityEvent event) {
            history.record(event);
            if (mode == Mode.ECHO) history.record(event);
        }
    }
}
