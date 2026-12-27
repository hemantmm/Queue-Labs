package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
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
import static core.model.TaskState.RUNNING;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class LeaseRenewalReassignmentRaceScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim A = new Claim(TASK, "a", "worker-a", 0);
    private static final Claim B = new Claim(TASK, "b", "worker-b", 0);
    private static final Lease ORIGINAL = new Lease(A, "z", ACTIVE);
    private static final Lease INVALID = new Lease(A, "z", INVALIDATED);
    private static final TaskSnapshot INITIAL = state(A, ORIGINAL);
    private static final TaskSnapshot RENEWED = state(A, new Lease(A, "a", ACTIVE));
    private static final TaskSnapshot TRANSFERRED = state(B, new Lease(B, "q", ACTIVE));
    private static final Duration WAIT = Duration.ofSeconds(3);
    private static final Scenario SCENARIO = LeaseRenewalReassignmentRaceScenario.create(TASK, WAIT);

    private static TaskSnapshot state(Claim owner, Lease lease) {
        return new TaskSnapshot(owner.task(), RUNNING, Optional.of(owner), Map.of(),
                Optional.empty(), Optional.ofNullable(lease));
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"RENEW", "TRANSFER", "REVOCATION", "ECHO", "NOISE"})
    void bothStartsPrecedeEitherOutcomeAndTheFinalReadConfirmsTheWinner(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var s = target.runs.get(result.run());
        assertEquals("INV-013", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(2, s.threads.size());
        assertEquals(2, s.reads);
        var events = result.events();
        assertEquals(INITIAL, events.get(1).taskSnapshot().orElseThrow());
        assertEquals(HEARTBEAT_SUBMITTED, events.get(2).type());
        assertEquals(Set.of(HEARTBEAT_RECEIVED, REASSIGNMENT_STARTED),
                Set.of(events.get(3).type(), events.get(4).type()));
        var related = events.stream().filter(e -> e.heartbeatRequestId().isPresent()).toList();
        assertEquals(5, related.size());
        for (var e : related) {
            assertEquals(A, e.claim().orElseThrow());
            assertEquals(s.id.get(), e.heartbeatRequestId().orElseThrow());
        }
        boolean transfer = mode == Mode.TRANSFER || mode == Mode.REVOCATION;
        assertEquals(transfer ? REASSIGNMENT_FINISHED : HEARTBEAT_ACCEPTED, related.get(3).type());
        assertEquals(transfer ? HEARTBEAT_REJECTED : REASSIGNMENT_FINISHED, related.get(4).type());
        assertEquals(TASK_SNAPSHOT_OBSERVED, events.getLast().type());
        assertEquals(transfer ? TRANSFERRED : RENEWED, events.getLast().taskSnapshot().orElseThrow());
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"REVOKED_BEFORE_START", "REVOKED_AFTER_FINISH", "INVALIDATED_AFTER_FINISH"})
    void releaseOutsideTheAttemptCannotEstablishTransfer(Mode mode) throws Exception {
        var result = new Target(mode).execute();
        var events = result.events();
        var types = events.stream().map(ReliabilityEvent::type).toList();
        int start = types.indexOf(REASSIGNMENT_STARTED);
        int finish = types.indexOf(REASSIGNMENT_FINISHED);
        int release = types.indexOf(mode == Mode.INVALIDATED_AFTER_FINISH ? TASK_SNAPSHOT_OBSERVED : OWNERSHIP_REVOKED);
        assertTrue(start >= 0 && finish > start && release >= 0);
        assertTrue(mode == Mode.REVOKED_BEFORE_START ? release < start : release > finish);
        assertEquals(A, events.get(release).claim().orElseThrow());
        assertEquals(TRANSFERRED, events.get(finish).taskSnapshot().orElseThrow());
        assertTrue(types.indexOf(HEARTBEAT_REJECTED) > finish);
        assertEquals(TRANSFERRED, events.getLast().taskSnapshot().orElseThrow());
        assertEquals(INCONCLUSIVE, result.invariantResult().status(), mode.name());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"COMPETING_START", "COMPETING_START_WITH_INVALIDATION"})
    void overlappingAttemptsRequireReleaseOnTheCorrelatedFinish(Mode mode) throws Exception {
        var result = new Target(mode).execute();
        assertEquals(mode == Mode.COMPETING_START ? INCONCLUSIVE : PASS, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"DOUBLE", "DOUBLE_NO_READ", "LATE_RENEWAL", "BOTH_ACTIVE",
            "OLD_LEASE_STILL_ACTIVE", "RESTORED", "RESTORED_EVENT", "TRANSIENT_RESTORE", "INVALID_FINAL"})
    void detectsConflictingOwnershipOrRenewal(Mode mode) throws Exception {
        assertEquals(FAIL, new Target(mode).execute().invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_SUBMIT", "NO_CLAIM", "NO_LEASE", "NO_RECEIPT", "NO_DECISION",
            "NO_START", "NO_FINISH", "WRONG_START", "WRONG_FINISH", "WRONG_GRANT", "WRONG_REQUEST",
            "WRONG_RUN", "WRONG_BASELINE", "NO_RELEASE", "SERIAL", "EARLY_REJECTION", "NO_RENEWAL",
            "EXTRA_DECISION", "COMPETING", "NO_FINAL", "FINAL_CHANGED", "WRONG_FINAL", "GAP", "LATER_TRANSFER",
            "SAME_WORKER", "REUSED_GRANT", "MISSING_B_LEASE", "CHANGED_B_LEASE"})
    void ambiguityDoesNotEstablishAWinner(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        if (mode == Mode.NO_LEASE || mode == Mode.NO_SUBMIT || mode == Mode.NO_CLAIM) {
            assertTrue(target.runs.get(result.run()).threads.isEmpty());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"COLLISION", "DISPUTED_FINISH", "DOUBLE_COLLISION"})
    void excludesDisputedPayloadsButPreservesOtherProof(Mode mode) throws Exception {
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
            "HEARTBEAT_SUBMISSION", "HEARTBEAT_REASSIGNMENT_RACE", "EVIDENCE_COLLECTION"})
    void missingOperationSkipsTheExperiment(Capability missing) throws Exception {
        var target = new Target(Mode.RENEW);
        assertEquals(target.operations, SCENARIO.requiredCapabilities());
        target.operations.remove(missing);
        assertEquals(UNSUPPORTED, target.execute().invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"INTERRUPT", "ERROR"})
    void failureInterruptsBlockedPeer(Mode mode) {
        var target = new Target(mode);
        if (mode == Mode.INTERRUPT) assertThrows(InterruptedException.class, target::execute);
        else assertThrows(IllegalStateException.class, target::execute);
        var s = target.runs.values().iterator().next();
        assertTrue(s.cancelled);
        assertEquals(1, s.reads);
    }

    @Test
    void concurrentRunsShareTaskAndGrantsButHaveOppositeResults() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(target::execute);
            var second = pool.submit(target::execute);
            var a = first.get();
            var b = second.get();
            assertNotEquals(a.run(), b.run());
            assertNotEquals(target.runs.get(a.run()).id.get(), target.runs.get(b.run()).id.get());
            for (var result : List.of(a, b)) {
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
    }

    @Test
    void validatesConfigurationAndOptionalOperation() {
        var run = ScenarioRun.start(SCENARIO.scenarioId());
        var id = UUID.randomUUID();
        SystemAdapter absent = () -> new AdapterCapabilities(Set.of());
        SystemAdapter inconsistent = () -> new AdapterCapabilities(Set.of(HEARTBEAT_REASSIGNMENT_RACE));
        assertThrows(UnsupportedOperationException.class, () -> absent.attemptReassignment(run, ORIGINAL, id, WAIT));
        assertThrows(IllegalStateException.class, () -> inconsistent.attemptReassignment(run, ORIGINAL, id, WAIT));
        assertThrows(NullPointerException.class, () -> absent.attemptReassignment(null, ORIGINAL, id, WAIT));
        assertThrows(NullPointerException.class, () -> absent.attemptReassignment(run, null, id, WAIT));
        assertThrows(NullPointerException.class, () -> absent.attemptReassignment(run, ORIGINAL, null, WAIT));
        assertThrows(NullPointerException.class, () -> absent.attemptReassignment(run, ORIGINAL, id, null));
        assertThrows(IllegalArgumentException.class, () -> absent.attemptReassignment(run, ORIGINAL, id, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> absent.attemptReassignment(run, INVALID, id, WAIT));
        assertThrows(IllegalArgumentException.class, () -> LeaseRenewalReassignmentRaceScenario.create(TASK, Duration.ZERO));
        assertThrows(NullPointerException.class, () -> LeaseRenewalReassignmentRaceScenario.create(null, WAIT));
    }

    private enum Mode {
        RENEW, TRANSFER, REVOCATION, ECHO, NOISE, DOUBLE, DOUBLE_NO_READ, LATE_RENEWAL, BOTH_ACTIVE,
        REVOKED_BEFORE_START, REVOKED_AFTER_FINISH, INVALIDATED_AFTER_FINISH,
        COMPETING_START, COMPETING_START_WITH_INVALIDATION,
        OLD_LEASE_STILL_ACTIVE, RESTORED, RESTORED_EVENT, TRANSIENT_RESTORE, INVALID_FINAL,
        NO_SUBMIT, NO_CLAIM, NO_LEASE, NO_RECEIPT, NO_DECISION, NO_START, NO_FINISH,
        WRONG_START, WRONG_FINISH, WRONG_GRANT, WRONG_REQUEST, WRONG_RUN, WRONG_BASELINE,
        NO_RELEASE, SERIAL, EARLY_REJECTION, NO_RENEWAL, EXTRA_DECISION, COMPETING, NO_FINAL,
        FINAL_CHANGED, WRONG_FINAL, GAP, LATER_TRANSFER, SAME_WORKER, REUSED_GRANT, MISSING_B_LEASE,
        CHANGED_B_LEASE, COLLISION, DISPUTED_FINISH, DOUBLE_COLLISION, INTERRUPT, ERROR, SHARED
    }

    private static final class State {
        final CountDownLatch entered = new CountDownLatch(2);
        final CountDownLatch started = new CountDownLatch(2);
        final CountDownLatch outcome = new CountDownLatch(1);
        final CountDownLatch siblingReady = new CountDownLatch(1);
        final Set<Thread> threads = ConcurrentHashMap.newKeySet();
        final AtomicReference<UUID> id = new AtomicReference<>();
        volatile TaskSnapshot stored = INITIAL;
        volatile boolean cancelled;
        UUID disputed;
        int reads;
    }

    private static final class Target implements SystemAdapter {
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                HEARTBEAT_SUBMISSION, HEARTBEAT_REASSIGNMENT_RACE, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, State> runs = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final CountDownLatch allCalls = new CountDownLatch(4);
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final Mode mode;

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
            return mode == Mode.NO_CLAIM ? Optional.empty() : Optional.of(A);
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var s = runs.get(run);
            if (++s.reads == 1) return mode == Mode.NO_LEASE ? state(A, null) : INITIAL;
            return switch (mode) {
                case NO_FINAL, DOUBLE_NO_READ -> null;
                case RESTORED -> INITIAL;
                case OLD_LEASE_STILL_ACTIVE -> state(B, ORIGINAL);
                case INVALID_FINAL -> state(B, new Lease(B, "q", INVALIDATED));
                case MISSING_B_LEASE -> state(B, null);
                case CHANGED_B_LEASE -> state(B, new Lease(B, "other", ACTIVE));
                case FINAL_CHANGED -> state(A, new Lease(A, "other", ACTIVE));
                case WRONG_FINAL -> TRANSFERRED;
                default -> s.stored;
            };
        }

        private State enter(ScenarioRun run, UUID id, Duration timeout, boolean heartbeat) throws InterruptedException {
            assertEquals(WAIT, timeout);
            var s = runs.get(run);
            s.id.compareAndSet(null, id);
            assertEquals(s.id.get(), id);
            s.threads.add(Thread.currentThread());
            if (!heartbeat && mode == Mode.REVOKED_BEFORE_START) revoke(run);
            s.entered.countDown();
            s.entered.await();
            if (mode == Mode.SHARED) {
                allCalls.countDown();
                allCalls.await();
            }
            if (mode == Mode.ERROR || mode == Mode.INTERRUPT) {
                if (heartbeat == (mode == Mode.INTERRUPT)) {
                    s.siblingReady.await();
                    if (heartbeat) throw new InterruptedException();
                    throw new IllegalStateException("Transfer failed");
                }
                s.siblingReady.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException cancelled) {
                    s.cancelled = true;
                    throw cancelled;
                }
            }
            return s;
        }

        private boolean transferFirst() {
            return switch (mode) {
                case TRANSFER, REVOCATION, LATE_RENEWAL, BOTH_ACTIVE, RESTORED, RESTORED_EVENT,
                     REVOKED_BEFORE_START, REVOKED_AFTER_FINISH, INVALIDATED_AFTER_FINISH,
                     COMPETING_START, COMPETING_START_WITH_INVALIDATION,
                     OLD_LEASE_STILL_ACTIVE, TRANSIENT_RESTORE, INVALID_FINAL, NO_RELEASE, SAME_WORKER,
                     REUSED_GRANT, MISSING_B_LEASE, CHANGED_B_LEASE -> true;
                default -> false;
            };
        }

        public void submitHeartbeat(ScenarioRun run, Claim grant, UUID id, Duration timeout) throws InterruptedException {
            assertEquals(A, grant);
            var s = enter(run, id, timeout, true);
            if (mode != Mode.NO_RECEIPT) record(boundary(run, HEARTBEAT_RECEIVED, grant, id, INITIAL));
            s.started.countDown();
            if (mode != Mode.SERIAL) s.started.await();
            if (transferFirst()) s.outcome.await();
            if (mode == Mode.NOISE) {
                record(boundary(ScenarioRun.start(run.scenarioId()), HEARTBEAT_ACCEPTED, A, id, RENEWED));
                record(boundary(run, HEARTBEAT_ACCEPTED, B, id, TRANSFERRED));
                var other = new Claim(new TaskHandle("other"), "a", "worker-a", 0);
                record(boundary(run, HEARTBEAT_ACCEPTED, other, id, state(other, null)));
            }
            if (mode == Mode.COMPETING) record(boundary(run, HEARTBEAT_ACCEPTED, grant, UUID.randomUUID(), RENEWED));
            boolean reject = transferFirst() && mode != Mode.LATE_RENEWAL || mode == Mode.EARLY_REJECTION;
            if (!reject && mode != Mode.NO_RENEWAL) s.stored = RENEWED;
            if (mode != Mode.NO_DECISION) record(boundary(mode == Mode.WRONG_RUN ? ScenarioRun.start(run.scenarioId()) : run,
                    reject ? HEARTBEAT_REJECTED : HEARTBEAT_ACCEPTED, mode == Mode.WRONG_GRANT ? B : grant,
                    mode == Mode.WRONG_REQUEST ? UUID.randomUUID() : id, s.stored));
            if (mode == Mode.EXTRA_DECISION) record(boundary(run, HEARTBEAT_REJECTED, grant, id, s.stored));
            if (mode == Mode.RESTORED_EVENT) record(observation(run, CLAIM_ACQUIRED, A, INITIAL));
            if (mode == Mode.TRANSIENT_RESTORE) record(observation(run, TASK_SNAPSHOT_OBSERVED, A, INITIAL));
            s.outcome.countDown();
        }

        public void attemptReassignment(ScenarioRun run, Lease lease, UUID id, Duration timeout) throws InterruptedException {
            assertEquals(ORIGINAL, lease);
            var s = enter(run, id, timeout, false);
            if (mode == Mode.SERIAL) s.outcome.await();
            if (mode != Mode.NO_START) record(boundary(run, REASSIGNMENT_STARTED, A,
                    mode == Mode.WRONG_START ? UUID.randomUUID() : id, mode == Mode.WRONG_BASELINE ? RENEWED : INITIAL));
            s.started.countDown();
            s.started.await();
            if (!transferFirst()) s.outcome.await();

            boolean transfer = transferFirst() || mode == Mode.DOUBLE || mode == Mode.DOUBLE_NO_READ
                    || mode == Mode.DOUBLE_COLLISION || mode == Mode.EARLY_REJECTION || run.equals(broken.get());
            if (transfer) s.stored = TRANSFERRED;
            if (mode == Mode.REUSED_GRANT) s.stored = state(new Claim(TASK, "a", B.workerId(), 0), INVALID);
            if (mode == Mode.SAME_WORKER) {
                var next = new Claim(TASK, "b", A.workerId(), 0);
                s.stored = state(next, new Lease(next, "q", ACTIVE));
            }
            var owner = s.stored.activeClaim().orElseThrow();
            var finish = transfer ? state(owner, INVALID) : s.stored;
            if (mode == Mode.BOTH_ACTIVE) finish = state(owner, ORIGINAL);
            switch (mode) {
                case NO_RELEASE, REVOCATION, REVOKED_BEFORE_START, REVOKED_AFTER_FINISH, INVALIDATED_AFTER_FINISH,
                     COMPETING_START -> finish = s.stored;
                default -> { }
            }
            if (mode == Mode.COMPETING_START || mode == Mode.COMPETING_START_WITH_INVALIDATION) {
                record(boundary(run, REASSIGNMENT_STARTED, A, UUID.randomUUID(), INITIAL));
                revoke(run);
            }
            if (mode == Mode.REVOCATION) {
                revoke(run);
                record(observation(run, TASK_REASSIGNED, B, TRANSFERRED));
            }
            if (mode == Mode.GAP) record(observation(run, TASK_SNAPSHOT_OBSERVED, B, TRANSFERRED));
            var end = boundary(run, REASSIGNMENT_FINISHED, A, mode == Mode.WRONG_FINISH ? UUID.randomUUID() : id, finish);
            if (mode != Mode.NO_FINISH) record(end);
            if (mode == Mode.REVOKED_AFTER_FINISH) revoke(run);
            if (mode == Mode.INVALIDATED_AFTER_FINISH) record(observation(run, TASK_SNAPSHOT_OBSERVED, A, state(B, INVALID)));
            if (mode == Mode.LATER_TRANSFER) {
                record(observation(run, TASK_REASSIGNED, B, TRANSFERRED));
                s.stored = TRANSFERRED;
            }
            if (mode == Mode.COLLISION || mode == Mode.DOUBLE_COLLISION || mode == Mode.DISPUTED_FINISH) {
                var extra = mode == Mode.DISPUTED_FINISH ? end : observation(run, CLAIM_ACQUIRED, A, INITIAL);
                if (extra != end) record(extra);
                s.disputed = extra.eventId();
                record(new ReliabilityEvent(s.disputed, run.scenarioId(), OWNERSHIP_REVOKED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(A), "Disputed", Optional.empty(), Optional.empty(),
                        Optional.empty(), Optional.of(run.executionId())));
            }
            s.outcome.countDown();
        }

        private void revoke(ScenarioRun run) {
            record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                    Optional.of(TASK), Optional.of(A), "Old grant released"));
        }

        private ReliabilityEvent boundary(ScenarioRun run, EventType type, Claim grant, UUID id, TaskSnapshot state) {
            return ReliabilityEvent.heartbeat(run, type, type == HEARTBEAT_RECEIVED || type == REASSIGNMENT_STARTED
                    ? Instant.MAX : Instant.EPOCH, grant, id, Optional.of(state), "Target evidence");
        }

        private ReliabilityEvent observation(ScenarioRun run, EventType type, Claim grant, TaskSnapshot state) {
            return ReliabilityEvent.create(run, type, Instant.EPOCH, Optional.of(TASK), Optional.of(grant),
                    "Target observation", state);
        }

        private void record(ReliabilityEvent event) {
            history.record(event);
            if (mode == Mode.ECHO) history.record(event);
        }
    }
}
