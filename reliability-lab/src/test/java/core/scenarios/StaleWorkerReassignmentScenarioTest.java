package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.*;
import core.events.ReliabilityEvent.Reassignment;
import core.failures.*;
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
import static core.failures.FailureType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.TaskSnapshot.Lease.Status.*;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class StaleWorkerReassignmentScenarioTest {
    static final TaskHandle TASK = new TaskHandle("shared");
    static final Claim A = new Claim(TASK, "a", "one", 0);
    static final Claim B = new Claim(TASK, "b", "two", 0);
    static final Claim C = new Claim(TASK, "c", "three", 0);
    static final Lease ORIGINAL = new Lease(A, "z", ACTIVE);
    static final Duration WAIT = Duration.ofSeconds(2);
    static final Scenario SCENARIO = StaleWorkerReassignmentScenario.create(TASK, WAIT);

    private static TaskSnapshot snapshot(TaskState state, Claim owner, Lease lease) {
        return new TaskSnapshot(TASK, state, Optional.ofNullable(owner), Map.of(), Optional.empty(), Optional.ofNullable(lease));
    }

    private static TaskSnapshot active(Claim owner) {
        return snapshot(RUNNING, owner, owner.equals(A) ? ORIGINAL : new Lease(owner, "p", ACTIVE));
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"REJECT", "NO_CHANGE", "SAME_WORKER", "ECHO", "NOISE"})
    void staleProbeKeepsTheReplacementLease(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertEquals("INV-018", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        var s = target.states.get(result.run());
        assertEquals(List.of("submit", "claim", "read", "pause", "suppress", "expire", "read",
                "claim", "read", "resume", "probe", "read", "restore"), s.steps);
        var events = result.events();
        assertEquals(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED, OWNERSHIP_REVOKED, CLAIM_ACQUIRED,
                REASSIGNMENT_SUBMITTED, REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED, TASK_SNAPSHOT_OBSERVED),
                events.stream().map(ReliabilityEvent::type).toList());
        assertEquals(active(A), events.get(1).taskSnapshot().orElseThrow());
        assertEquals(new Lease(A, "z", INVALIDATED), events.get(2).taskSnapshot().orElseThrow().lease().orElseThrow());
        assertEquals(active(target.owner), events.get(3).taskSnapshot().orElseThrow());
        assertEquals(active(target.owner), events.getLast().taskSnapshot().orElseThrow());
        for (var e : events.subList(4, 7)) {
            assertEquals(A, e.claim().orElseThrow());
            assertEquals(s.request, e.reassignment().orElseThrow().requestId());
        }
        assertTrue(events.get(5).timestamp().isAfter(events.get(6).timestamp()));
        assertEquals(NO_EFFECT, events.get(6).reassignment().orElseThrow().effect());
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"TRANSFER", "TRANSFER_NO_READ", "TRANSFER_FINAL_ONLY", "EXTRA_DECISION",
            "REVOKE", "INVALIDATE", "RESTORE", "RESTORE_EVENT", "RESTORE_NO_DECISION", "BAD_OWNER", "OWNERLESS",
            "INVALID_OWNER", "TERMINAL_OWNER", "OLD_LEASE"})
    void independentViolationsSurviveIncompleteEvidence(Mode mode) throws Exception {
        assertEquals(FAIL, new Target(mode).execute().invariantResult().status(), mode.name());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_SUBMIT", "NO_A", "NO_LEASE", "TIMEOUT", "NO_EXPIRY_READ",
            "OTHER_REVISION", "WRONG_EXPIRED", "STILL_ACTIVE", "CONTRADICTORY_EXPIRY", "NO_B", "SAME_GRANT", "NO_B_READ", "WRONG_B", "NO_B_LEASE"})
    void incompleteHandoffStopsBeforeProbe(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertNull(target.states.get(result.run()).request);
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_START", "NO_FINISH", "NO_RESULT", "NO_FINAL", "WRONG_ID",
            "WRONG_GRANT", "WRONG_RUN", "WRONG_START", "WRONG_DELIVERY", "SERIAL", "DUPLICATE_FINISH",
            "UNCONFIRMED", "FOREIGN_OWNER", "CHANGED_LEASE", "OTHER_REVOKE", "OLD_INVALIDATION",
            "CLAIM_DISAGREES", "TRANSFER_NO_RECEIPT", "DUPLICATE_START", "UNATTRIBUTED_REVOKE", "UNKNOWN_FINAL"})
    void missingOrUnattributedEvidenceCannotDecideTheExperiment(Mode mode) throws Exception {
        assertEquals(INCONCLUSIVE, new Target(mode).execute().invariantResult().status(), mode.name());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"COLLISION", "TRANSFER_COLLISION"})
    void disputedPayloadsAreExcluded(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var disputed = target.states.get(result.run()).disputed;
        assertNotNull(disputed);
        assertFalse(result.invariantResult().evidenceEventIds().contains(disputed));
        assertTrue(result.events().stream().noneMatch(e -> e.eventId().equals(disputed)));
        assertTrue(result.events().stream().anyMatch(e -> e.type() == EVENT_ID_COLLISION));
        assertEquals(mode == Mode.COLLISION ? INCONCLUSIVE : FAIL, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "LEASE_EXPIRY",
            "TASK_OBSERVATION", "STALE_REASSIGNMENT", "EVIDENCE_COLLECTION"})
    void missingOperationSkipsSetup(Capability missing) throws Exception {
        var target = new Target(Mode.REJECT);
        assertEquals(target.operations, SCENARIO.requiredCapabilities());
        target.operations.remove(missing);
        target.operations.addAll(Set.of(OWNERSHIP_FENCING, REASSIGNMENT_REPLAY, CONCURRENT_REASSIGNMENT));
        assertEquals(UNSUPPORTED, target.execute().invariantResult().status());
        assertTrue(target.states.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = FailureType.class, names = {"PAUSE_EXECUTION", "SUPPRESS_HEARTBEATS"})
    void missingControlSkipsSetup(FailureType missing) throws Exception {
        var target = new Target(Mode.REJECT);
        assertEquals(target.controllers.keySet(), SCENARIO.requiredFailureTypes());
        target.controllers.remove(missing);
        assertEquals(UNSUPPORTED, target.execute().invariantResult().status());
        assertTrue(target.states.isEmpty());
    }

    @Test
    void validatesInputsAndAdvertisedOperation() {
        assertThrows(NullPointerException.class, () -> StaleWorkerReassignmentScenario.create(null, WAIT));
        assertThrows(IllegalArgumentException.class, () -> StaleWorkerReassignmentScenario.create(TASK, Duration.ZERO));
        SystemAdapter missing = () -> new AdapterCapabilities(Set.of(STALE_REASSIGNMENT));
        assertThrows(IllegalStateException.class, () -> missing.attemptReassignment(
                ScenarioRun.start(SCENARIO.scenarioId()), ORIGINAL, UUID.randomUUID(), WAIT));
    }

    @Test
    void concurrentRunsReuseAllGrantsWithoutSharingOutcomes() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var left = pool.submit(target::execute);
            var right = pool.submit(target::execute);
            var requests = new HashSet<UUID>();
            for (var result : List.of(left.get(), right.get())) {
                assertTrue(requests.add(target.states.get(result.run()).request));
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"BLOCK_EXPIRY", "BLOCK_PROBE"})
    void interruptReleasesControlsAndPropagates(Mode mode) throws Exception {
        var target = new Target(mode);
        var outcome = new AtomicReference<Throwable>();
        var caller = Thread.startVirtualThread(() -> {
            try { target.execute(); } catch (Throwable t) { outcome.set(t); }
        });
        try { target.blocked.await(); } finally { caller.interrupt(); caller.join(); }
        assertInstanceOf(InterruptedException.class, outcome.get());
        var steps = target.states.values().iterator().next().steps;
        assertEquals(mode == Mode.BLOCK_EXPIRY ? List.of("restore", "resume") : List.of("probe", "restore"),
                steps.subList(steps.size() - 2, steps.size()));
    }

    @Test
    void adapterFailurePropagatesAfterCleanup() {
        var target = new Target(Mode.ERROR);
        assertSame(target.error, assertThrows(IllegalStateException.class, target::execute));
        assertEquals("restore", target.states.values().iterator().next().steps.getLast());
    }

    enum Mode {
        CONTRADICTORY_EXPIRY, CLAIM_DISAGREES, TRANSFER_NO_RECEIPT, DUPLICATE_START, UNATTRIBUTED_REVOKE, UNKNOWN_FINAL,
        REJECT, NO_CHANGE, SAME_WORKER, ECHO, NOISE, TRANSFER, TRANSFER_NO_READ, TRANSFER_FINAL_ONLY, EXTRA_DECISION,
        REVOKE, INVALIDATE, RESTORE, RESTORE_EVENT, RESTORE_NO_DECISION, BAD_OWNER, OWNERLESS, INVALID_OWNER,
        TERMINAL_OWNER, OLD_LEASE, NO_SUBMIT, NO_A, NO_LEASE, TIMEOUT, NO_EXPIRY_READ, OTHER_REVISION, WRONG_EXPIRED,
        STILL_ACTIVE, NO_B, SAME_GRANT, NO_B_READ, WRONG_B, NO_B_LEASE, NO_START, NO_FINISH, NO_RESULT, NO_FINAL,
        WRONG_ID, WRONG_GRANT, WRONG_RUN, WRONG_START, WRONG_DELIVERY, SERIAL, DUPLICATE_FINISH, UNCONFIRMED,
        FOREIGN_OWNER, CHANGED_LEASE, OTHER_REVOKE, OLD_INVALIDATION, COLLISION, TRANSFER_COLLISION,
        SHARED, BLOCK_EXPIRY, BLOCK_PROBE, ERROR
    }

    private static final class State {
        final List<String> steps = new ArrayList<>();
        int reads, claims;
        UUID request, disputed;
    }

    private static final class Target implements SystemAdapter {
        final Mode mode;
        final Claim owner;
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                STALE_REASSIGNMENT, LEASE_EXPIRY, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, State> states = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final CountDownLatch overlap = new CountDownLatch(2);
        final CountDownLatch blocked = new CountDownLatch(1);
        final IllegalStateException error = new IllegalStateException("Probe failed");
        final Map<FailureType, FailureInjector.Controller> controllers = new EnumMap<>(FailureType.class);

        Target(Mode mode) {
            this.mode = mode;
            owner = mode == Mode.SAME_WORKER ? new Claim(TASK, "b", A.workerId(), A.attempt()) : B;
            controllers.put(PAUSE_EXECUTION, target -> control(target, "pause", "resume"));
            controllers.put(SUPPRESS_HEARTBEATS, target -> control(target, "suppress", "restore"));
        }

        private Runnable control(FailureTarget target, String apply, String release) {
            assertEquals(new FailureTarget(target.run(), A), target);
            var steps = states.get(target.run()).steps;
            steps.add(apply);
            return () -> steps.add(release);
        }

        ScenarioResult execute() throws InterruptedException {
            return new DefaultScenarioExecution(FailureInjector.of(controllers)).execute(SCENARIO, this);
        }

        public AdapterCapabilities capabilities() { return new AdapterCapabilities(operations); }
        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) { return history.events(); }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            var s = new State();
            assertNull(states.putIfAbsent(run, s));
            s.steps.add("submit");
            if (mode == Mode.SHARED) broken.compareAndSet(null, run);
            return new OperationResult(mode == Mode.NO_SUBMIT ? OperationResult.Outcome.INDETERMINATE
                    : OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            var s = states.get(run);
            s.steps.add("claim");
            if (++s.claims == 1) return mode == Mode.NO_A ? Optional.empty() : Optional.of(A);
            return mode == Mode.NO_B ? Optional.empty() : Optional.of(mode == Mode.SAME_GRANT ? A : owner);
        }

        public boolean awaitLeaseExpiry(ScenarioRun run, Claim claim, Duration timeout) throws InterruptedException {
            assertEquals(A, claim);
            assertEquals(WAIT, timeout);
            var steps = states.get(run).steps;
            assertEquals("suppress", steps.getLast());
            steps.add("expire");
            if (mode == Mode.BLOCK_EXPIRY) block();
            if (mode == Mode.NOISE) history.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH,
                    Optional.of(TASK), Optional.of(A), "Pre-probe observation", active(A)));
            return mode != Mode.TIMEOUT;
        }

        private void block() throws InterruptedException {
            blocked.countDown();
            new CountDownLatch(1).await();
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var s = states.get(run);
            s.steps.add("read");
            return switch (++s.reads) {
                case 1 -> mode == Mode.NO_LEASE ? snapshot(RUNNING, A, null) : active(A);
                case 2 -> switch (mode) {
                    case NO_EXPIRY_READ -> null;
                    case OTHER_REVISION -> snapshot(PENDING, null, new Lease(A, "other", INVALIDATED));
                    case WRONG_EXPIRED -> snapshot(PENDING, null, new Lease(B, "z", INVALIDATED));
                    case STILL_ACTIVE -> active(A);
                    case CONTRADICTORY_EXPIRY -> snapshot(RUNNING, A, new Lease(A, "z", INVALIDATED));
                    default -> snapshot(PENDING, null, new Lease(A, "z", INVALIDATED));
                };
                case 3 -> switch (mode) {
                    case NO_B_READ -> null;
                    case SAME_GRANT, WRONG_B -> active(A);
                    case NO_B_LEASE -> snapshot(RUNNING, owner, null);
                    default -> active(owner);
                };
                case 4 -> switch (mode) {
                    case NO_FINAL, TRANSFER_NO_READ -> null;
                    case RESTORE, RESTORE_NO_DECISION -> active(A);
                    case TRANSFER, TRANSFER_FINAL_ONLY, FOREIGN_OWNER, TRANSFER_NO_RECEIPT -> active(C);
                    case UNKNOWN_FINAL -> snapshot(TaskState.UNKNOWN, null, null);
                    case BAD_OWNER -> snapshot(RUNNING, B, new Lease(C, "p", ACTIVE));
                    case OWNERLESS -> snapshot(RUNNING, null, new Lease(B, "p", ACTIVE));
                    case INVALID_OWNER -> snapshot(RUNNING, B, new Lease(B, "p", INVALIDATED));
                    case TERMINAL_OWNER -> snapshot(TaskState.CANCELLED, B, null);
                    case OLD_LEASE -> snapshot(RUNNING, B, ORIGINAL);
                    case CHANGED_LEASE -> snapshot(RUNNING, B, new Lease(B, "new", ACTIVE));
                    default -> active(owner);
                };
                default -> throw new AssertionError("Unexpected read");
            };
        }

        public void attemptReassignment(ScenarioRun run, Lease lease, UUID request, Duration timeout)
                throws InterruptedException {
            var s = states.get(run);
            assertSame(ORIGINAL, lease);
            assertEquals(WAIT, timeout);
            assertEquals("resume", s.steps.getLast());
            assertFalse(s.steps.contains("restore"));
            s.steps.add("probe");
            s.request = request;
            if (mode == Mode.BLOCK_PROBE) block();
            if (mode == Mode.ERROR) throw error;
            if (mode == Mode.SHARED) {
                overlap.countDown();
                overlap.await();
            }
            var pending = Reassignment.pending(request);
            var start = event(run, REASSIGNMENT_STARTED, A,
                    mode == Mode.WRONG_START ? Reassignment.pending(UUID.randomUUID()) : pending, active(owner));
            if (mode != Mode.NO_START && mode != Mode.SERIAL && mode != Mode.TRANSFER_NO_RECEIPT) history.record(start);
            if (mode == Mode.DUPLICATE_START) history.record(event(run, REASSIGNMENT_STARTED, A, pending, active(owner)));
            if (mode == Mode.CLAIM_DISAGREES) history.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH,
                    Optional.of(TASK), Optional.of(owner), "Disputed owner", active(C)));
            if (mode == Mode.UNATTRIBUTED_REVOKE) history.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED,
                    Instant.EPOCH, Optional.of(TASK), Optional.of(owner), "Unknown cause"));
            if (mode == Mode.NOISE) {
                history.record(event(ScenarioRun.start(run.scenarioId()), REASSIGNMENT_FINISHED, A, pending, active(A)));
                var other = new Claim(new TaskHandle("other"), "a", "one", 0);
                history.record(event(run, REASSIGNMENT_STARTED, other, pending, null));
            }
            if (mode == Mode.REVOKE || mode == Mode.OTHER_REVOKE) {
                history.record(event(run, OWNERSHIP_REVOKED, owner,
                        mode == Mode.REVOKE ? pending : Reassignment.pending(UUID.randomUUID()), null));
            }
            if (mode == Mode.RESTORE_EVENT) history.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH,
                    Optional.of(TASK), Optional.of(A), "Restored", active(A)));
            if (mode == Mode.NO_FINISH || mode == Mode.RESTORE_NO_DECISION) return;
            boolean transfer = switch (mode) {
                case TRANSFER, TRANSFER_NO_READ, TRANSFER_FINAL_ONLY, EXTRA_DECISION, TRANSFER_COLLISION,
                     WRONG_ID, WRONG_RUN, WRONG_GRANT, WRONG_DELIVERY, UNCONFIRMED, TRANSFER_NO_RECEIPT -> true;
                default -> run.equals(broken.get());
            };
            var effect = transfer ? new Reassignment(request, TRANSFERRED, Optional.of(C))
                    : new Reassignment(request, NO_EFFECT, Optional.empty());
            var result = transfer ? active(C) : active(owner);
            switch (mode) {
                case NO_RESULT -> effect = pending;
                case WRONG_ID -> effect = new Reassignment(UUID.randomUUID(), TRANSFERRED, Optional.of(C));
                case WRONG_DELIVERY -> effect = new Reassignment(request, TRANSFERRED, Optional.of(C), Optional.of(UUID.randomUUID()));
                case TRANSFER_FINAL_ONLY, UNCONFIRMED -> result = null;
                case INVALIDATE -> result = snapshot(PENDING, null, new Lease(owner, "p", INVALIDATED));
                case OLD_INVALIDATION -> result = snapshot(PENDING, null, new Lease(owner, "earlier", INVALIDATED));
                default -> { }
            }
            var finish = event(mode == Mode.WRONG_RUN ? ScenarioRun.start(run.scenarioId()) : run,
                    REASSIGNMENT_FINISHED, mode == Mode.WRONG_GRANT ? B : A, effect, result);
            history.record(finish);
            if (mode == Mode.ECHO) history.record(finish);
            if (mode == Mode.SERIAL) history.record(start);
            if (mode == Mode.EXTRA_DECISION || mode == Mode.DUPLICATE_FINISH) {
                history.record(event(run, REASSIGNMENT_FINISHED, A, pending, active(owner)));
            }
            if (mode == Mode.COLLISION || mode == Mode.TRANSFER_COLLISION) {
                var conflict = mode == Mode.COLLISION ? finish : start;
                if (mode == Mode.TRANSFER_COLLISION) {
                    conflict = event(run, REASSIGNMENT_STARTED, A, pending, active(owner));
                    history.record(conflict);
                }
                s.disputed = conflict.eventId();
                history.record(new ReliabilityEvent(s.disputed, run.scenarioId(), TASK_COMPLETED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(A), "Disputed", Optional.empty(), Optional.empty(),
                        Optional.empty(), Optional.of(run.executionId())));
            }
        }

        private ReliabilityEvent event(ScenarioRun run, EventType type, Claim claim, Reassignment attempt, TaskSnapshot state) {
            return ReliabilityEvent.reassignment(run, type, type == REASSIGNMENT_STARTED ? Instant.MAX : Instant.EPOCH,
                    claim, attempt, Optional.ofNullable(state), mode == Mode.REJECT ? "Rejected" : "Observed");
        }
    }
}
