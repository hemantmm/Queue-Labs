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
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class HeartbeatLeaseExpiryRaceScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("same-task");
    private static final Claim A = new Claim(TASK, "grant-a", "worker", 0);
    private static final Claim B = new Claim(TASK, "grant-b", A.workerId(), A.attempt());
    private static final TaskSnapshot INITIAL = lease(A, "z", ACTIVE);
    private static final TaskSnapshot RENEWED = lease(A, "a", ACTIVE);
    private static final TaskSnapshot EXPIRED = lease(A, "z", INVALIDATED);
    private static final TaskSnapshot REPLACED = lease(B, "k", ACTIVE);
    private static final Duration WAIT = Duration.ofSeconds(3);
    private static final Scenario SCENARIO = HeartbeatLeaseExpiryRaceScenario.create(TASK, WAIT);

    private static TaskSnapshot lease(Claim claim, String revision, Lease.Status status) {
        return new TaskSnapshot(claim.task(), status == ACTIVE ? RUNNING : PENDING,
                status == ACTIVE ? Optional.of(claim) : Optional.empty(), Map.of(), Optional.empty(),
                Optional.of(new Lease(claim, revision, status)));
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"RENEW", "EXPIRE", "REPLACE", "EARLY_REPLACEMENT", "REPEATED_IDS", "NOISE"})
    void consistentWinnersRequireTargetOverlapAndIndependentRead(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var state = target.runs.get(result.run());
        assertEquals("INV-012", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(2, state.threads.size());
        assertEquals(2, state.reads);
        var events = result.events();
        var types = events.stream().map(ReliabilityEvent::type).toList();
        boolean expired = mode == Mode.EXPIRE || mode == Mode.REPLACE || mode == Mode.EARLY_REPLACEMENT;
        assertEquals(INITIAL, events.get(1).taskSnapshot().orElseThrow());
        assertEquals(TASK_SNAPSHOT_OBSERVED, types.getLast());
        assertEquals(state.stored, events.getLast().taskSnapshot().orElseThrow());
        assertEquals(2, new HashSet<>(types.subList(3, 5)).size());
        assertTrue(types.subList(3, 5).containsAll(List.of(HEARTBEAT_RECEIVED, LEASE_EXPIRY_CHECK_STARTED)));
        assertEquals(expired ? LEASE_EXPIRY_CHECK_FINISHED : HEARTBEAT_ACCEPTED, types.get(5));
        assertEquals(expired ? HEARTBEAT_REJECTED : LEASE_EXPIRY_CHECK_FINISHED,
                types.get(mode == Mode.EARLY_REPLACEMENT ? 7 : 6));
        assertEquals(expired, types.contains(OWNERSHIP_REVOKED));
        assertEquals(3, events.stream().filter(e -> e.heartbeatRequestId().isPresent()).count());
        for (var event : events) {
            if (event.heartbeatRequestId().isPresent()) {
                assertEquals(state.request, event.heartbeatRequestId().get());
                assertEquals(A, event.claim().orElseThrow());
            }
        }
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"DOUBLE", "EXPIRED_THEN_RENEWED", "RESTORED", "RESTORED_EVENT",
            "RESTORED_AFTER_REPLACEMENT", "DOUBLE_NO_FINAL", "DOUBLE_COLLISION", "TRANSIENT_INVALIDATION"})
    void confirmedConflictsOrRestorationFail(Mode mode) throws Exception {
        assertEquals(FAIL, new Target(mode).execute().invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_START", "NO_FINISH", "NO_RECEIPT", "NO_DECISION", "NO_FINAL",
            "NO_INITIAL_LEASE", "WRONG_REQUEST", "WRONG_GRANT", "WRONG_CHECK", "DIFFERENT_BASELINE", "SERIAL",
            "REJECT_FIRST", "NO_RENEWAL", "NO_CONFIRMATION", "FINAL_CHANGED", "FINAL_OTHER", "OTHER_RENEWAL",
            "LATER_EXPIRY", "DISPUTED", "COLLISION", "MISSING_CLAIM", "UNCONFIRMED_SUBMISSION", "EXTRA_DECISION"})
    void incompleteOrAmbiguousEvidenceCannotPass(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        if (mode == Mode.DISPUTED || mode == Mode.COLLISION) {
            UUID disputed = target.runs.get(result.run()).disputed;
            assertNotNull(disputed);
            assertTrue(result.events().stream().noneMatch(e -> e.eventId().equals(disputed)));
            assertFalse(result.invariantResult().evidenceEventIds().contains(disputed));
            assertTrue(result.events().stream().anyMatch(e -> e.type() == EVENT_ID_COLLISION));
        }
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "TASK_OBSERVATION",
            "HEARTBEAT_SUBMISSION", "LEASE_EXPIRY", "HEARTBEAT_EXPIRY_RACE", "EVIDENCE_COLLECTION"})
    void missingOperationSkipsTaskSubmission(Capability missing) throws Exception {
        var target = new Target(Mode.RENEW);
        assertEquals(target.operations, SCENARIO.requiredCapabilities());
        target.operations.remove(missing);
        assertEquals(UNSUPPORTED, target.execute().invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"INTERRUPT", "ERROR"})
    void abortCancelsTheBlockedPeer(Mode mode) {
        var target = new Target(mode);
        if (mode == Mode.INTERRUPT) assertThrows(InterruptedException.class, target::execute);
        else assertThrows(IllegalStateException.class, target::execute);
        var state = target.runs.values().iterator().next();
        assertTrue(state.cancelled);
        assertEquals(1, state.reads);
    }

    @Test
    void sharedTaskAndGrantStayIsolatedAcrossConcurrentRuns() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(target::execute);
            var second = pool.submit(target::execute);
            var a = first.get();
            var b = second.get();
            assertNotEquals(a.run(), b.run());
            assertNotEquals(target.runs.get(a.run()).request, target.runs.get(b.run()).request);
            for (var result : List.of(a, b)) {
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
    }

    @Test
    void validatesInputs() {
        assertThrows(NullPointerException.class, () -> HeartbeatLeaseExpiryRaceScenario.create(null, WAIT));
        assertThrows(NullPointerException.class, () -> HeartbeatLeaseExpiryRaceScenario.create(TASK, null));
        assertThrows(IllegalArgumentException.class, () -> HeartbeatLeaseExpiryRaceScenario.create(TASK, Duration.ZERO));
    }

    private enum Mode {
        RENEW, EXPIRE, REPLACE, EARLY_REPLACEMENT, TRANSIENT_INVALIDATION, REPEATED_IDS, NOISE,
        DOUBLE, EXPIRED_THEN_RENEWED, RESTORED, RESTORED_EVENT,
        RESTORED_AFTER_REPLACEMENT, DOUBLE_NO_FINAL, DOUBLE_COLLISION, NO_START, NO_FINISH, NO_RECEIPT, NO_DECISION,
        NO_FINAL, NO_INITIAL_LEASE, WRONG_REQUEST, WRONG_GRANT, WRONG_CHECK, DIFFERENT_BASELINE, SERIAL, REJECT_FIRST,
        NO_RENEWAL, NO_CONFIRMATION, FINAL_CHANGED, FINAL_OTHER, OTHER_RENEWAL, LATER_EXPIRY, DISPUTED, COLLISION,
        MISSING_CLAIM, UNCONFIRMED_SUBMISSION, EXTRA_DECISION, INTERRUPT, ERROR, SHARED
    }

    private static final class State {
        final Set<Thread> threads = ConcurrentHashMap.newKeySet();
        final CountDownLatch entered = new CountDownLatch(2);
        final CountDownLatch started = new CountDownLatch(2);
        final CountDownLatch firstOutcome = new CountDownLatch(1);
        final CountDownLatch blocked = new CountDownLatch(1);
        volatile boolean cancelled;
        volatile TaskSnapshot stored = INITIAL;
        UUID request;
        UUID disputed;
        int reads;
    }

    private static final class Target implements SystemAdapter {
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                HEARTBEAT_SUBMISSION, LEASE_EXPIRY, HEARTBEAT_EXPIRY_RACE, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, State> runs = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final CountDownLatch bothRuns = new CountDownLatch(4);
        final Mode mode;

        Target(Mode mode) { this.mode = mode; }
        ScenarioResult execute() throws InterruptedException { return new DefaultScenarioExecution().execute(SCENARIO, this); }
        public AdapterCapabilities capabilities() { return new AdapterCapabilities(operations); }
        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) { return history.events(); }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            assertNull(runs.putIfAbsent(run, new State()));
            if (mode == Mode.SHARED) broken.compareAndSet(null, run);
            return new OperationResult(mode == Mode.UNCONFIRMED_SUBMISSION ? OperationResult.Outcome.INDETERMINATE
                    : OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            assertEquals(WAIT, timeout);
            return mode == Mode.MISSING_CLAIM ? Optional.empty() : Optional.of(A);
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var s = runs.get(run);
            if (++s.reads == 1) {
                if (mode == Mode.NO_INITIAL_LEASE) {
                    return new TaskSnapshot(task, RUNNING, Optional.of(A), Map.of(), Optional.empty());
                }
                return INITIAL;
            }
            return switch (mode) {
                case NO_FINAL, DOUBLE_NO_FINAL -> null;
                case FINAL_CHANGED -> activeOtherRevision();
                case FINAL_OTHER -> REPLACED;
                default -> s.stored;
            };
        }

        private State enter(ScenarioRun run, Claim claim, Duration timeout, boolean heartbeat) throws InterruptedException {
            assertEquals(A, claim);
            assertEquals(WAIT, timeout);
            var s = runs.get(run);
            s.threads.add(Thread.currentThread());
            s.entered.countDown();
            s.entered.await();
            if (mode == Mode.SHARED) {
                bothRuns.countDown();
                bothRuns.await();
            }
            if (mode == Mode.INTERRUPT || mode == Mode.ERROR) {
                if (heartbeat == (mode == Mode.INTERRUPT)) {
                    s.blocked.await();
                    if (heartbeat) throw new InterruptedException();
                    throw new IllegalStateException("Expiry failed");
                }
                s.blocked.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException cancelled) {
                    s.cancelled = true;
                    throw cancelled;
                }
            }
            return s;
        }

        private boolean expiryFirst() {
            return switch (mode) {
                case EXPIRE, EXPIRED_THEN_RENEWED, RESTORED, RESTORED_EVENT, REPLACE, EARLY_REPLACEMENT,
                     RESTORED_AFTER_REPLACEMENT, NO_CONFIRMATION -> true;
                default -> false;
            };
        }

        public void submitHeartbeat(ScenarioRun run, Claim claim, UUID id, Duration timeout) throws InterruptedException {
            var s = enter(run, claim, timeout, true);
            s.request = id;
            if (mode != Mode.NO_RECEIPT) record(heartbeat(run, HEARTBEAT_RECEIVED, claim, id, INITIAL));
            s.started.countDown();
            if (mode != Mode.SERIAL) s.started.await();
            if (expiryFirst()) s.firstOutcome.await();
            if (mode == Mode.NOISE) {
                record(heartbeat(ScenarioRun.start(run.scenarioId()), HEARTBEAT_ACCEPTED, A, id, RENEWED));
                record(heartbeat(run, HEARTBEAT_ACCEPTED, B, id, REPLACED));
                record(check(run, LEASE_EXPIRY_CHECK_FINISHED, new Claim(new TaskHandle("other"), "a", "a", 1)));
            }
            if (mode == Mode.OTHER_RENEWAL) record(heartbeat(run, HEARTBEAT_ACCEPTED, A, UUID.randomUUID(), RENEWED));
            if (mode == Mode.EARLY_REPLACEMENT) {
                s.stored = REPLACED;
                record(check(run, CLAIM_ACQUIRED, B));
            }
            boolean rejected = expiryFirst() && mode != Mode.EXPIRED_THEN_RENEWED || mode == Mode.REJECT_FIRST;
            if (!rejected && mode != Mode.NO_RENEWAL) s.stored = RENEWED;
            var decision = heartbeat(run, rejected ? HEARTBEAT_REJECTED : HEARTBEAT_ACCEPTED,
                    mode == Mode.WRONG_GRANT ? B : claim, mode == Mode.WRONG_REQUEST ? UUID.randomUUID() : id, s.stored);
            if (mode != Mode.NO_DECISION) record(decision);
            if (mode == Mode.EXTRA_DECISION) record(heartbeat(run, HEARTBEAT_REJECTED, A, id, s.stored));
            if (mode == Mode.DISPUTED || mode == Mode.COLLISION || mode == Mode.DOUBLE_COLLISION) {
                var event = mode == Mode.DISPUTED ? decision : check(run, CLAIM_ACQUIRED, A);
                if (event != decision) record(event);
                s.disputed = event.eventId();
                record(new ReliabilityEvent(s.disputed, run.scenarioId(), OWNERSHIP_REVOKED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(A), "Disputed payload", Optional.empty(), Optional.empty(),
                        Optional.empty(), Optional.of(run.executionId())));
            }
            if (mode == Mode.REPLACE || mode == Mode.RESTORED_AFTER_REPLACEMENT) {
                s.stored = REPLACED;
                record(check(run, CLAIM_ACQUIRED, B));
            }
            if (mode == Mode.RESTORED_EVENT) record(check(run, CLAIM_ACQUIRED, A));
            if (mode == Mode.RESTORED || mode == Mode.RESTORED_AFTER_REPLACEMENT) s.stored = INITIAL;
            s.firstOutcome.countDown();
        }

        public boolean awaitLeaseExpiry(ScenarioRun run, Claim claim, Duration timeout) throws InterruptedException {
            var s = enter(run, claim, timeout, false);
            if (mode == Mode.SERIAL) s.firstOutcome.await();
            if (mode != Mode.NO_START) record(ReliabilityEvent.create(run, LEASE_EXPIRY_CHECK_STARTED, Instant.MAX,
                    Optional.of(TASK), Optional.of(mode == Mode.WRONG_CHECK ? B : A), "Target check",
                    mode == Mode.DIFFERENT_BASELINE ? activeOtherRevision() : INITIAL));
            s.started.countDown();
            s.started.await();
            if (!expiryFirst()) s.firstOutcome.await();
            boolean expired = expiryFirst() || mode == Mode.DOUBLE || mode == Mode.DOUBLE_NO_FINAL
                    || mode == Mode.DOUBLE_COLLISION || mode == Mode.REJECT_FIRST || run.equals(broken.get());
            if (expired) s.stored = EXPIRED;
            if (mode == Mode.LATER_EXPIRY) s.stored = lease(A, "a", INVALIDATED);
            if (mode != Mode.NO_FINISH) record(ReliabilityEvent.create(run, LEASE_EXPIRY_CHECK_FINISHED, Instant.EPOCH,
                    Optional.of(TASK), Optional.of(A), "Target outcome", s.stored));
            if (mode == Mode.TRANSIENT_INVALIDATION) {
                record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.EPOCH, Optional.of(TASK),
                        Optional.empty(), "Renewed grant briefly invalidated", lease(A, "a", INVALIDATED)));
            }
            s.firstOutcome.countDown();
            return expired && mode != Mode.NO_CONFIRMATION || mode == Mode.LATER_EXPIRY;
        }

        private TaskSnapshot activeOtherRevision() { return lease(A, "other", ACTIVE); }

        private ReliabilityEvent check(ScenarioRun run, EventType type, Claim claim) {
            return ReliabilityEvent.create(run, type, Instant.EPOCH,
                    Optional.of(claim.task()), Optional.of(claim), "Target observation");
        }

        private ReliabilityEvent heartbeat(ScenarioRun run, EventType type, Claim grant, UUID id, TaskSnapshot snapshot) {
            return ReliabilityEvent.heartbeat(run, type, type == HEARTBEAT_RECEIVED ? Instant.MAX : Instant.EPOCH,
                    grant, id, Optional.of(snapshot), "Target heartbeat");
        }

        private void record(ReliabilityEvent event) {
            history.record(event);
            if (mode == Mode.REPEATED_IDS) history.record(event);
        }
    }
}
