package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.events.ReliabilityEvent.ExpiryCheck;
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
import static core.invariants.InvariantStatus.*;
import static core.model.TaskSnapshot.Lease.Status.*;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class ReassignmentLeaseExpiryRaceScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim A = new Claim(TASK, "a", "worker-1", 0);
    private static final Claim B = new Claim(TASK, "b", "worker-2", 0);
    private static final Claim C = new Claim(TASK, "c", "worker-3", 0);
    private static final Lease BASE = new Lease(A, "z", ACTIVE);
    private static final Lease INVALID = new Lease(A, "z", INVALIDATED);
    private static final Lease NEXT = new Lease(B, "a", ACTIVE);
    private static final TaskSnapshot INITIAL = state(RUNNING, A, BASE);
    private static final TaskSnapshot RELEASED = state(PENDING, null, INVALID);
    private static final TaskSnapshot REPLACED = state(RUNNING, B, NEXT);
    private static final Duration WAIT = Duration.ofSeconds(3);
    private static final Scenario SCENARIO = ReassignmentLeaseExpiryRaceScenario.create(TASK, WAIT);

    private static TaskSnapshot state(TaskState status, Claim owner, Lease lease) {
        return new TaskSnapshot(TASK, status, Optional.ofNullable(owner), Map.of(), Optional.empty(),
                Optional.ofNullable(lease));
    }

    private enum Mode {
        TRANSFER, REVOKE, REVOKE_SNAPSHOT, OBSERVED_RELEASE, EXPIRY, RECOVER, CHECK_FIRST, TRANSFER_LOSES_FIRST, NOISE, ECHO,
        DOUBLE, DOUBLE_REVERSED, DOUBLE_NO_READ, RESTORED, RESTORED_EVENT, RECOVERY_RESTORED, ACTIVE_OLD,
        TWO_ACTIVE, INVALID_OWNER, INVALID_REPLACEMENT, OWNERLESS, TERMINAL_OWNER,
        NO_SUBMIT, NO_CLAIM, NO_BASE, NO_TRANSFER_START, NO_CHECK_START, NO_TRANSFER_FINISH, NO_CHECK_FINISH,
        SERIAL, WRONG_REQUEST, WRONG_CHECK, WRONG_GRANT, WRONG_CHECK_GRANT, UNCORRELATED, WRONG_REVISION,
        UNKNOWN_CHECK, UNKNOWN_TRANSFER, NO_RELEASE, NO_RECOVERY_GRANT, NO_ELIGIBILITY, CHANGED_INVALIDATION,
        EARLY_RECOVERY, CHANGED_LEASE, UNEXPLAINED_OWNER, NO_FINAL, MISSING_LEASE, UNKNOWN_FINAL,
        BOTH_NO_EFFECT, DIFFERENT_DELIVERY, EXTRA_BOUNDARY, LATE_RELEASE, UNRELATED_REVOCATION, SAME_GRANT,
        CONFLICTING_FINISH, DOUBLE_CONFLICTING_FINISH, FINAL_AFTER_TARGET_SNAPSHOT,
        EARLY_CLAIM, EARLY_REASSIGNED, EARLY_CHECK, EARLY_CLAIM_NO_FINISH, EARLY_CHECK_NO_FINISH,
        EARLY_WRONG_GRANT, EARLY_CHECK_CHANGED_REVISION,
        COLLISION, DOUBLE_COLLISION, DISPUTED_EXPIRY, INTERRUPT, ERROR, BLOCK_BOTH, SHARED
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"TRANSFER", "REVOKE", "REVOKE_SNAPSHOT", "OBSERVED_RELEASE", "EXPIRY", "RECOVER", "CHECK_FIRST",
            "TRANSFER_LOSES_FIRST", "NOISE", "ECHO"})
    void requiresBothTargetStartsAndAnIndependentFinalRead(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var s = target.runs.get(result.run());
        assertEquals("INV-019", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(2, s.reads);
        assertEquals(2, s.workers.size());
        assertTrue(s.workers.stream().allMatch(Thread::isVirtual));
        assertNotEquals(s.request, s.check);
        var events = result.events();
        assertTrue(events.stream().allMatch(e -> e.belongsTo(result.run()) && e.task().equals(Optional.of(TASK))));
        assertEquals(INITIAL, events.get(1).taskSnapshot().orElseThrow());
        assertEquals(List.of(REASSIGNMENT_SUBMITTED, LEASE_EXPIRY_CHECK_SUBMITTED),
                events.subList(2, 4).stream().map(ReliabilityEvent::type).toList());
        assertEquals(Set.of(REASSIGNMENT_STARTED, LEASE_EXPIRY_CHECK_STARTED),
                Set.of(events.get(4).type(), events.get(5).type()));
        assertTrue(events.get(5).timestamp().isAfter(events.get(6).timestamp()));
        for (var type : List.of(REASSIGNMENT_SUBMITTED, REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED)) {
            var matches = events.stream().filter(e -> e.type() == type).toList();
            assertEquals(1, matches.size());
            assertEquals(s.request, matches.getFirst().reassignment().orElseThrow().requestId());
        }
        for (var type : List.of(LEASE_EXPIRY_CHECK_SUBMITTED, LEASE_EXPIRY_CHECK_STARTED, LEASE_EXPIRY_CHECK_FINISHED)) {
            var matches = events.stream().filter(e -> e.type() == type).toList();
            assertEquals(1, matches.size());
            assertEquals(s.check, matches.getFirst().expiryCheck().orElseThrow().checkId());
        }
        assertEquals(TASK_SNAPSHOT_OBSERVED, events.getLast().type());
        assertEquals(s.finalState(), events.getLast().taskSnapshot().orElseThrow());
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"EARLY_CLAIM", "EARLY_REASSIGNED", "EARLY_CHECK",
            "EARLY_CLAIM_NO_FINISH", "EARLY_CHECK_NO_FINISH", "EARLY_WRONG_GRANT", "EARLY_CHECK_CHANGED_REVISION"})
    void earlyOwnerRequiresMatchingTransferFinish(Mode mode) throws Exception {
        var result = new Target(mode).execute();
        var events = result.events();
        assertEquals(Set.of(REASSIGNMENT_STARTED, LEASE_EXPIRY_CHECK_STARTED),
                Set.of(events.get(4).type(), events.get(5).type()));
        var early = events.get(6);
        switch (mode) {
            case EARLY_CHECK, EARLY_CHECK_NO_FINISH, EARLY_CHECK_CHANGED_REVISION -> {
                assertEquals(LEASE_EXPIRY_CHECK_FINISHED, early.type());
                assertEquals(ExpiryCheck.Effect.NO_EFFECT, early.expiryCheck().orElseThrow().effect());
                assertEquals(B, early.taskSnapshot().orElseThrow().activeClaim().orElseThrow());
            }
            case EARLY_REASSIGNED -> {
                assertEquals(TASK_REASSIGNED, early.type());
                assertEquals(B, early.claim().orElseThrow());
            }
            default -> {
                assertEquals(CLAIM_ACQUIRED, early.type());
                assertEquals(mode == Mode.EARLY_WRONG_GRANT ? C : B, early.claim().orElseThrow());
            }
        }
        assertEquals(REPLACED, events.getLast().taskSnapshot().orElseThrow());
        if (mode == Mode.EARLY_CLAIM_NO_FINISH || mode == Mode.EARLY_CHECK_NO_FINISH) {
            assertTrue(events.stream().noneMatch(e -> e.type() == REASSIGNMENT_FINISHED));
            assertEquals(INCONCLUSIVE, result.invariantResult().status());
        } else {
            assertEquals(REASSIGNMENT_FINISHED, events.get(7).type());
            var finish = events.get(7).reassignment().orElseThrow();
            assertEquals(events.get(2).reassignment().orElseThrow().requestId(), finish.requestId());
            assertEquals(B, finish.replacement().orElseThrow());
            boolean mismatch = mode == Mode.EARLY_WRONG_GRANT || mode == Mode.EARLY_CHECK_CHANGED_REVISION;
            assertEquals(mismatch ? INCONCLUSIVE : PASS, result.invariantResult().status());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"DOUBLE", "DOUBLE_REVERSED", "DOUBLE_NO_READ", "RESTORED",
            "RESTORED_EVENT", "RECOVERY_RESTORED", "ACTIVE_OLD", "TWO_ACTIVE", "INVALID_OWNER",
            "INVALID_REPLACEMENT", "OWNERLESS", "TERMINAL_OWNER", "DOUBLE_CONFLICTING_FINISH"})
    void conflictingEffectsAndInvalidOwnershipFail(Mode mode) throws Exception {
        assertEquals(FAIL, new Target(mode).execute().invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_SUBMIT", "NO_CLAIM", "NO_BASE", "NO_TRANSFER_START",
            "NO_CHECK_START", "NO_TRANSFER_FINISH", "NO_CHECK_FINISH", "SERIAL", "WRONG_REQUEST", "WRONG_CHECK",
            "WRONG_GRANT", "WRONG_CHECK_GRANT", "UNCORRELATED", "WRONG_REVISION", "UNKNOWN_CHECK",
            "UNKNOWN_TRANSFER", "NO_RELEASE", "NO_RECOVERY_GRANT", "NO_ELIGIBILITY", "CHANGED_INVALIDATION",
            "EARLY_RECOVERY", "CHANGED_LEASE", "UNEXPLAINED_OWNER", "NO_FINAL", "MISSING_LEASE", "UNKNOWN_FINAL",
            "BOTH_NO_EFFECT", "DIFFERENT_DELIVERY", "EXTRA_BOUNDARY", "LATE_RELEASE", "UNRELATED_REVOCATION",
            "SAME_GRANT", "CONFLICTING_FINISH", "FINAL_AFTER_TARGET_SNAPSHOT"})
    void incompleteSerialOrUnattributedEvidenceCannotPass(Mode mode) throws Exception {
        assertEquals(INCONCLUSIVE, new Target(mode).execute().invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"COLLISION", "DOUBLE_COLLISION", "DISPUTED_EXPIRY"})
    void excludesBothPayloadsButPreservesIndependentViolations(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var disputed = target.runs.get(result.run()).disputed;
        assertNotNull(disputed);
        assertTrue(result.events().stream().noneMatch(e -> e.eventId().equals(disputed)));
        assertFalse(result.invariantResult().evidenceEventIds().contains(disputed));
        assertTrue(result.events().stream().anyMatch(e -> e.type() == EVENT_ID_COLLISION));
        assertEquals(mode == Mode.DOUBLE_COLLISION ? FAIL : INCONCLUSIVE, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "TASK_OBSERVATION",
            "REASSIGNMENT_EXPIRY_RACE", "EVIDENCE_COLLECTION"})
    void missingOperationSkipsBothCalls(Capability missing) throws Exception {
        var target = new Target(Mode.TRANSFER);
        assertEquals(SCENARIO.requiredCapabilities(), target.operations);
        target.operations.remove(missing);
        target.operations.addAll(Set.of(LEASE_EXPIRY, HEARTBEAT_EXPIRY_RACE, CONCURRENT_REASSIGNMENT, OWNERSHIP_FENCING));
        assertEquals(UNSUPPORTED, target.execute().invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @Test
    void sharedTaskAndGrantsWithAllFourCallsOverlapping() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(target::execute);
            var second = pool.submit(target::execute);
            var ids = new HashSet<UUID>();
            for (var result : List.of(first.get(), second.get())) {
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
                var s = target.runs.get(result.run());
                assertTrue(ids.add(s.request));
                assertTrue(ids.add(s.check));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"ERROR", "INTERRUPT"})
    void originalFailurePropagatesAndBlockedPeerStops(Mode mode) {
        var target = new Target(mode);
        if (mode == Mode.ERROR) assertSame(target.failure, assertThrows(IllegalStateException.class, target::execute));
        else assertSame(target.interruption, assertThrows(InterruptedException.class, target::execute));
        assertEquals(0, target.stopped.getCount());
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
    }

    @Test
    void validatesOperationAndScenarioArguments() {
        var run = ScenarioRun.start(SCENARIO.scenarioId());
        var id = UUID.randomUUID();
        SystemAdapter unsupported = () -> new AdapterCapabilities(Set.of());
        SystemAdapter incomplete = () -> new AdapterCapabilities(Set.of(REASSIGNMENT_EXPIRY_RACE));
        assertThrows(NullPointerException.class, () -> ReassignmentLeaseExpiryRaceScenario.create(null, WAIT));
        assertThrows(IllegalArgumentException.class, () -> ReassignmentLeaseExpiryRaceScenario.create(TASK, Duration.ZERO));
        assertThrows(NullPointerException.class, () -> unsupported.checkLeaseExpiry(null, BASE, id, WAIT));
        assertThrows(NullPointerException.class, () -> unsupported.checkLeaseExpiry(run, null, id, WAIT));
        assertThrows(NullPointerException.class, () -> unsupported.checkLeaseExpiry(run, BASE, null, WAIT));
        assertThrows(NullPointerException.class, () -> unsupported.checkLeaseExpiry(run, BASE, id, null));
        assertThrows(IllegalArgumentException.class, () -> unsupported.checkLeaseExpiry(run, BASE, id, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> unsupported.checkLeaseExpiry(run, INVALID, id, WAIT));
        assertThrows(UnsupportedOperationException.class, () -> unsupported.checkLeaseExpiry(run, BASE, id, WAIT));
        assertThrows(IllegalStateException.class, () -> incomplete.checkLeaseExpiry(run, BASE, id, WAIT));
        assertThrows(IllegalStateException.class, () -> incomplete.attemptReassignment(run, BASE, id, WAIT));
    }

    @Test
    void onlyExpiryFinishesCanReportAnExpiryEffect() {
        var run = ScenarioRun.start(SCENARIO.scenarioId());
        var check = new ExpiryCheck(UUID.randomUUID(), ExpiryCheck.Effect.EXPIRED);
        assertThrows(NullPointerException.class, () -> new ExpiryCheck(null, ExpiryCheck.Effect.UNKNOWN));
        assertThrows(NullPointerException.class, () -> new ExpiryCheck(UUID.randomUUID(), null));
        for (var type : List.of(LEASE_EXPIRY_CHECK_STARTED, LEASE_EXPIRY_CHECK_SUBMITTED, REASSIGNMENT_FINISHED)) {
            assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.expiryCheck(run, type,
                    Instant.EPOCH, A, check, Optional.of(RELEASED), "Bad effect"));
        }
    }

    private static final class State {
        final Mode mode;
        final Set<Thread> workers = ConcurrentHashMap.newKeySet();
        final CountDownLatch started = new CountDownLatch(2);
        final CountDownLatch firstDone = new CountDownLatch(1);
        UUID request, check, disputed;
        int reads;

        State(Mode mode) { this.mode = mode; }

        boolean expiryWins() {
            return switch (mode) {
                case EXPIRY, RECOVER, RECOVERY_RESTORED, TRANSFER_LOSES_FIRST, NO_RECOVERY_GRANT,
                     NO_ELIGIBILITY, EARLY_RECOVERY, CHANGED_INVALIDATION -> true;
                default -> false;
            };
        }

        boolean both() {
            return switch (mode) {
                case DOUBLE, DOUBLE_REVERSED, DOUBLE_COLLISION, DOUBLE_NO_READ, DISPUTED_EXPIRY,
                     DOUBLE_CONFLICTING_FINISH -> true;
                default -> false;
            };
        }

        boolean checkFirst() {
            return mode == Mode.CHECK_FIRST || mode == Mode.DOUBLE_REVERSED
                    || mode == Mode.EARLY_CHECK || mode == Mode.EARLY_CHECK_NO_FINISH || mode == Mode.EARLY_CHECK_CHANGED_REVISION
                    || expiryWins() && mode != Mode.TRANSFER_LOSES_FIRST;
        }

        TaskSnapshot finalState() {
            return switch (mode) {
                case NO_FINAL, DOUBLE_NO_READ, FINAL_AFTER_TARGET_SNAPSHOT -> null;
                case RESTORED, RECOVERY_RESTORED, BOTH_NO_EFFECT, SAME_GRANT -> INITIAL;
                case ACTIVE_OLD -> state(RUNNING, B, BASE);
                case TWO_ACTIVE -> state(RUNNING, C, NEXT);
                case INVALID_OWNER -> state(RUNNING, A, INVALID);
                case INVALID_REPLACEMENT -> state(RUNNING, B, new Lease(B, "a", INVALIDATED));
                case OWNERLESS -> state(RUNNING, null, NEXT);
                case TERMINAL_OWNER -> state(SUCCEEDED, B, NEXT);
                case UNKNOWN_FINAL -> state(UNKNOWN, null, null);
                case MISSING_LEASE -> state(RUNNING, B, null);
                case UNEXPLAINED_OWNER -> state(RUNNING, C, new Lease(C, "c", ACTIVE));
                case CHANGED_LEASE -> state(RUNNING, B, new Lease(B, "changed", ACTIVE));
                case EXPIRY, TRANSFER_LOSES_FIRST, NO_ELIGIBILITY, CHANGED_INVALIDATION -> RELEASED;
                default -> REPLACED;
            };
        }
    }

    private static final class Target implements SystemAdapter {
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                REASSIGNMENT_EXPIRY_RACE, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, State> runs = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final CountDownLatch allCalls = new CountDownLatch(4);
        final CountDownLatch blocked, stopped;
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final InterruptedException interruption = new InterruptedException("Expiry interrupted");
        final IllegalStateException failure = new IllegalStateException("Transfer failed");
        final Mode mode;

        Target(Mode mode) {
            this.mode = mode;
            blocked = new CountDownLatch(mode == Mode.BLOCK_BOTH ? 2 : 1);
            stopped = new CountDownLatch(mode == Mode.BLOCK_BOTH ? 2 : 1);
        }

        ScenarioResult execute() throws InterruptedException { return new DefaultScenarioExecution().execute(SCENARIO, this); }
        public AdapterCapabilities capabilities() { return new AdapterCapabilities(operations); }
        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) { return history.events(); }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            var script = mode == Mode.SHARED ? (broken.compareAndSet(null, run) ? Mode.DOUBLE : Mode.TRANSFER) : mode;
            assertNull(runs.putIfAbsent(run, new State(script)));
            if (mode == Mode.NOISE) history.record(acquired(run, A, INITIAL));
            return new OperationResult(mode == Mode.NO_SUBMIT ? OperationResult.Outcome.INDETERMINATE
                    : OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            assertEquals(WAIT, timeout);
            return mode == Mode.NO_CLAIM ? Optional.empty() : Optional.of(A);
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var s = runs.get(run);
            if (++s.reads == 1) return mode == Mode.NO_BASE ? state(RUNNING, A, null) : INITIAL;
            assertEquals(2, s.reads);
            if (mode == Mode.FINAL_AFTER_TARGET_SNAPSHOT) emit(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED,
                    Instant.EPOCH, Optional.of(TASK), Optional.empty(), "Target snapshot", REPLACED));
            if (mode == Mode.RESTORED_EVENT) history.record(acquired(run, A, INITIAL));
            if (mode == Mode.NOISE) {
                history.record(acquired(ScenarioRun.start(run.scenarioId()), A, INITIAL));
                var other = new Claim(new TaskHandle("other"), "a", "worker-1", 0);
                history.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH,
                        Optional.of(other.task()), Optional.of(other), "Other task"));
            }
            if (mode == Mode.COLLISION || mode == Mode.DOUBLE_COLLISION) {
                collide(s, acquired(run, A, INITIAL));
            }
            return s.finalState();
        }

        public void attemptReassignment(ScenarioRun run, Lease lease, UUID id, Duration timeout) throws InterruptedException {
            runs.get(run).request = id;
            race(run, lease, timeout, false);
        }

        public void checkLeaseExpiry(ScenarioRun run, Lease lease, UUID id, Duration timeout) throws InterruptedException {
            runs.get(run).check = id;
            race(run, lease, timeout, true);
        }

        private void race(ScenarioRun run, Lease lease, Duration timeout, boolean check) throws InterruptedException {
            assertEquals(BASE, lease);
            assertEquals(WAIT, timeout);
            var s = runs.get(run);
            s.workers.add(Thread.currentThread());
            if (mode == Mode.SHARED) {
                allCalls.countDown();
                allCalls.await();
            }
            if (mode == Mode.BLOCK_BOTH || mode == Mode.INTERRUPT || mode == Mode.ERROR) {
                if (mode == Mode.INTERRUPT && check || mode == Mode.ERROR && !check) {
                    blocked.await();
                    if (check) throw interruption;
                    throw failure;
                }
                blocked.countDown();
                try {
                    new CountDownLatch(1).await();
                } finally {
                    stopped.countDown();
                }
            }
            if (mode == Mode.SERIAL && check) s.firstDone.await();
            if (check) {
                var initial = mode == Mode.WRONG_REVISION ? state(RUNNING, A, new Lease(A, "different", ACTIVE)) : INITIAL;
                if (mode != Mode.NO_CHECK_START) emit(ReliabilityEvent.expiryCheck(run, LEASE_EXPIRY_CHECK_STARTED,
                        Instant.MAX, A, new ExpiryCheck(s.check, ExpiryCheck.Effect.UNKNOWN), Optional.of(initial), "Check"));
            } else if (mode != Mode.NO_TRANSFER_START) {
                var start = ReliabilityEvent.reassignment(run, REASSIGNMENT_STARTED, Instant.MAX,
                        A, Reassignment.pending(s.request), Optional.of(INITIAL), "Transfer");
                emit(start);
                if (mode == Mode.EXTRA_BOUNDARY) emit(ReliabilityEvent.reassignment(run, REASSIGNMENT_STARTED,
                        Instant.MAX, A, Reassignment.pending(s.request), Optional.of(INITIAL), "Extra start"));
            }
            s.started.countDown();
            if (mode != Mode.SERIAL) s.started.await();
            if (check != s.checkFirst()) s.firstDone.await();
            if (check) finishCheck(run, s);
            else finishTransfer(run, s);
            s.firstDone.countDown();
        }

        private void finishTransfer(ScenarioRun run, State s) {
            if (mode == Mode.EARLY_CLAIM || mode == Mode.EARLY_CLAIM_NO_FINISH) emit(acquired(run, B, REPLACED));
            if (mode == Mode.EARLY_REASSIGNED || mode == Mode.EARLY_WRONG_GRANT) {
                emit(ReliabilityEvent.create(run, mode == Mode.EARLY_REASSIGNED ? TASK_REASSIGNED : CLAIM_ACQUIRED,
                        Instant.EPOCH, Optional.of(TASK), Optional.of(mode == Mode.EARLY_REASSIGNED ? B : C),
                        "Grant observed before finish"));
            }
            if (mode == Mode.NO_TRANSFER_FINISH || mode == Mode.EARLY_CLAIM_NO_FINISH || mode == Mode.EARLY_CHECK_NO_FINISH) return;
            var effect = s.expiryWins() || mode == Mode.BOTH_NO_EFFECT ? Reassignment.Effect.NO_EFFECT
                    : mode == Mode.UNKNOWN_TRANSFER ? Reassignment.Effect.UNKNOWN : Reassignment.Effect.TRANSFERRED;
            var attempt = new Reassignment(mode == Mode.WRONG_REQUEST ? UUID.randomUUID() : s.request, effect,
                    effect == Reassignment.Effect.TRANSFERRED ? Optional.of(mode == Mode.SAME_GRANT ? A : B) : Optional.empty(),
                    mode == Mode.DIFFERENT_DELIVERY ? Optional.of(UUID.randomUUID()) : Optional.empty());
            var revoked = ReliabilityEvent.reassignment(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                    A, Reassignment.pending(s.request), mode == Mode.REVOKE_SNAPSHOT ? Optional.of(RELEASED) : Optional.empty(),
                    "Released by transfer");
            if (mode == Mode.REVOKE || mode == Mode.REVOKE_SNAPSHOT) emit(revoked);
            if (mode == Mode.UNRELATED_REVOCATION) emit(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                    Optional.of(TASK), Optional.of(A), "Unknown cause"));
            var snapshot = switch (s.mode) {
                case REVOKE, REVOKE_SNAPSHOT, NO_RELEASE, LATE_RELEASE, UNRELATED_REVOCATION, RECOVER, RECOVERY_RESTORED -> REPLACED;
                case TRANSFER_LOSES_FIRST, BOTH_NO_EFFECT, SAME_GRANT -> INITIAL;
                default -> s.expiryWins() ? RELEASED : state(RUNNING, B, INVALID);
            };
            emit(ReliabilityEvent.reassignment(run, REASSIGNMENT_FINISHED, Instant.EPOCH,
                    mode == Mode.WRONG_GRANT ? C : A, attempt, Optional.of(snapshot), "Transfer result"));
            if (mode == Mode.LATE_RELEASE) emit(revoked);
            if (mode == Mode.CONFLICTING_FINISH || mode == Mode.DOUBLE_CONFLICTING_FINISH) {
                emit(ReliabilityEvent.reassignment(run, REASSIGNMENT_FINISHED, Instant.EPOCH, A,
                        new Reassignment(s.request, Reassignment.Effect.NO_EFFECT, Optional.empty()),
                        Optional.of(REPLACED), "Conflicting finish"));
            }
        }

        private void finishCheck(ScenarioRun run, State s) {
            if (mode == Mode.NO_CHECK_FINISH) return;
            if (mode == Mode.EARLY_RECOVERY) emit(acquired(run, B, REPLACED));
            var effect = switch (s.mode) {
                case UNKNOWN_CHECK -> ExpiryCheck.Effect.UNKNOWN;
                case RECOVER, NO_ELIGIBILITY -> ExpiryCheck.Effect.EXPIRED;
                default -> s.expiryWins() || s.both() ? ExpiryCheck.Effect.EXPIRED_RECOVERABLE : ExpiryCheck.Effect.NO_EFFECT;
            };
            var snapshot = switch (s.mode) {
                case CHECK_FIRST, BOTH_NO_EFFECT, SAME_GRANT -> INITIAL;
                case OBSERVED_RELEASE -> state(RUNNING, B, INVALID);
                case EARLY_CHECK_CHANGED_REVISION -> state(RUNNING, B, new Lease(B, "different", ACTIVE));
                case CHANGED_INVALIDATION -> state(PENDING, null, new Lease(A, "other", INVALIDATED));
                default -> s.expiryWins() || s.both() ? RELEASED : REPLACED;
            };
            var finish = mode == Mode.UNCORRELATED
                    ? ReliabilityEvent.create(run, LEASE_EXPIRY_CHECK_FINISHED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(A), "Other check", snapshot)
                    : ReliabilityEvent.expiryCheck(run, LEASE_EXPIRY_CHECK_FINISHED, Instant.EPOCH,
                        mode == Mode.WRONG_CHECK_GRANT ? C : A,
                        new ExpiryCheck(mode == Mode.WRONG_CHECK ? UUID.randomUUID() : s.check, effect),
                        Optional.of(snapshot), "Expiry result");
            if (mode == Mode.DISPUTED_EXPIRY) collide(s, finish);
            else emit(finish);
            if (mode == Mode.RECOVER || mode == Mode.RECOVERY_RESTORED) emit(acquired(run, B, REPLACED));
        }

        private ReliabilityEvent acquired(ScenarioRun run, Claim grant, TaskSnapshot state) {
            return ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH,
                    Optional.of(TASK), Optional.of(grant), "Grant acquired", state);
        }

        private void emit(ReliabilityEvent event) {
            history.record(event);
            if (mode == Mode.ECHO) history.record(event);
        }

        private void collide(State s, ReliabilityEvent e) {
            s.disputed = e.eventId();
            emit(e);
            emit(new ReliabilityEvent(e.eventId(), e.scenarioId(), e.type(), e.timestamp(), e.task(), e.claim(),
                    "Conflicting payload", e.taskSnapshot(), e.completionRequest(), e.dependency(), e.executionId(),
                    e.submission(), e.heartbeatRequestId(), e.reassignment(), e.expiryCheck()));
        }
    }
}
