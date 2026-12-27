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
class WorkerReassignmentCancellationRaceScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim A = new Claim(TASK, "a", "worker-a", 0);
    private static final Claim B = new Claim(TASK, "b", "worker-b", 0);
    private static final Lease ORIGINAL = new Lease(A, "z", ACTIVE);
    private static final Lease INVALID = new Lease(A, "z", INVALIDATED);
    private static final TaskSnapshot INITIAL = running(A, ORIGINAL);
    private static final TaskSnapshot TRANSFERRED = running(B, new Lease(B, "q", ACTIVE));
    private static final TaskSnapshot RELEASED = running(B, INVALID);
    private static final TaskSnapshot CANCELLED_TASK = new TaskSnapshot(TASK, CANCELLED, Optional.empty(), Map.of(), Optional.empty());
    private static final TaskSnapshot SUCCESS = new TaskSnapshot(TASK, SUCCEEDED, Optional.empty(), Map.of(), Optional.empty());
    private static final Duration WAIT = Duration.ofSeconds(3);
    private static final Scenario SCENARIO = WorkerReassignmentCancellationRaceScenario.create(TASK, WAIT);

    private static TaskSnapshot running(Claim owner, Lease lease) {
        return new TaskSnapshot(owner.task(), RUNNING, Optional.of(owner), Map.of(),
                Optional.empty(), Optional.ofNullable(lease));
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"CANCEL", "TRANSFER", "REVOCATION", "ECHO", "NOISE",
            "UNCHANGED_FINISH", "NO_RECEIPT_SNAPSHOT", "NO_DECISION_SNAPSHOT"})
    void targetOverlapAndIndependentReadEstablishOneWinner(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var s = target.runs.get(result.run());
        assertEquals("INV-015", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(2, s.threads.size());
        assertTrue(s.threads.stream().allMatch(Thread::isVirtual));
        assertEquals(2, s.reads);
        var events = result.events();
        assertEquals(INITIAL, events.get(1).taskSnapshot().orElseThrow());
        var correlated = events.stream().filter(e -> e.completionRequest().isPresent()).toList();
        assertEquals(5, correlated.size());
        assertEquals(COMPLETION_SUBMITTED, correlated.getFirst().type());
        assertEquals(Set.of(COMPLETION_RECEIVED, REASSIGNMENT_STARTED),
                Set.of(correlated.get(1).type(), correlated.get(2).type()));
        assertTrue(correlated.get(2).timestamp().isAfter(correlated.get(3).timestamp()));
        for (var event : correlated) {
            assertEquals(A, event.claim().orElseThrow());
            assertEquals(s.request, event.completionRequest().orElseThrow());
        }
        boolean transfer = mode == Mode.TRANSFER || mode == Mode.REVOCATION;
        assertTrue(correlated.stream().anyMatch(e -> e.type() == REASSIGNMENT_FINISHED));
        assertTrue(correlated.stream().anyMatch(e -> e.type() == (transfer ? COMPLETION_REJECTED : COMPLETION_ACCEPTED)));
        assertEquals(TASK_SNAPSHOT_OBSERVED, events.getLast().type());
        assertEquals(transfer ? TRANSFERRED : CANCELLED_TASK, events.getLast().taskSnapshot().orElseThrow());
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"CANCEL_THEN_TRANSFER", "TRANSFER_THEN_ACCEPT", "BOTH_NO_READ",
            "STALE_NO_READ", "TERMINAL_EVENT_ONLY", "TERMINAL_SNAPSHOT_ONLY", "TERMINAL_THEN_ORIGINAL", "REJECT_AND_RESTORE",
            "LATE_TRANSFER", "TWO_ACTIVE", "RESTORED", "RESTORED_EVENT", "RESTORED_LEASE_ONLY",
            "TRANSIENT_RESTORE", "OWNER_ON_TERMINAL", "LEASE_ON_TERMINAL", "INVALID_WINNER", "ACCEPT_AND_REJECT"})
    void detectsIndependentlyEstablishedConflicts(Mode mode) throws Exception {
        var result = new Target(mode).execute();
        assertEquals(FAIL, result.invariantResult().status(), mode.name());
        var order = result.events().stream().map(ReliabilityEvent::type).toList();
        if (mode == Mode.CANCEL_THEN_TRANSFER || mode == Mode.BOTH_NO_READ) {
            assertTrue(order.indexOf(TASK_COMPLETED) < order.indexOf(REASSIGNMENT_FINISHED));
        }
        if (mode == Mode.TRANSFER_THEN_ACCEPT || mode == Mode.STALE_NO_READ) {
            assertTrue(order.indexOf(REASSIGNMENT_FINISHED) < order.indexOf(COMPLETION_ACCEPTED));
        }
        if (mode == Mode.BOTH_NO_READ || mode == Mode.STALE_NO_READ) {
            assertEquals(UNKNOWN, result.events().getLast().taskSnapshot().orElseThrow().state());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_SUBMIT", "NO_CLAIM", "NO_LEASE", "NO_RECEIPT", "NO_DECISION",
            "NO_START", "NO_FINISH", "NO_FINAL", "TRANSFER_NO_FINAL", "NO_FINISH_STATE", "WRONG_RECEIPT",
            "WRONG_GRANT", "WRONG_PROPOSAL", "WRONG_START", "WRONG_FINISH", "WRONG_RUN", "WRONG_BASELINE",
            "EARLY_DECISION", "SERIAL", "EXTRA_DECISION", "EXTRA_RECEIPT", "DUPLICATE_START", "NO_RELEASE",
            "EARLY_REVOCATION", "LATE_REVOCATION", "COMPETING_START", "MISSING_B_LEASE", "CHANGED_B_LEASE",
            "SAME_WORKER", "REUSED_GRANT", "OTHER_RESULT", "UNKNOWN_FINAL", "UNCORRELATED_ACCEPTANCE"})
    void ambiguityDoesNotProveAWinner(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertEquals(INCONCLUSIVE, result.invariantResult().status(), mode.name());
        if (mode == Mode.NO_SUBMIT || mode == Mode.NO_CLAIM || mode == Mode.NO_LEASE) {
            assertTrue(target.runs.get(result.run()).threads.isEmpty());
        }
    }

    @ParameterizedTest
    @EnumSource(value = EventType.class, names = {"COMPLETION_SUBMITTED", "COMPLETION_RECEIVED", "COMPLETION_ACCEPTED",
            "REASSIGNMENT_STARTED", "REASSIGNMENT_FINISHED"})
    void successWithTheSameUuidCannotStandInForCancellation(EventType stage) throws Exception {
        var target = new Target(Mode.CANCEL);
        var result = target.execute();
        var history = result.events().stream().map(e -> {
            if (e.type() != stage) return e;
            var changed = new CompletionRequest(e.completionRequest().orElseThrow().requestId(), SUCCESS);
            return ReliabilityEvent.completion(result.run(), stage, e.timestamp(), A, changed,
                    e.taskSnapshot(), "Same UUID, different terminal proposal");
        }).toList();
        assertEquals(INCONCLUSIVE, SCENARIO.evaluate(result.run(), target.capabilities(), history).invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = EventType.class, names = {"COMPLETION_RECEIVED", "COMPLETION_REJECTED",
            "REASSIGNMENT_STARTED", "REASSIGNMENT_FINISHED"})
    void transferRequiresTheOriginalGrantEvenWhenTheCancellationIdMatches(EventType stage) throws Exception {
        var target = new Target(Mode.TRANSFER);
        var result = target.execute();
        var history = result.events().stream().map(e -> e.type() == stage
                ? ReliabilityEvent.completion(result.run(), stage, e.timestamp(), B,
                        e.completionRequest().orElseThrow(), e.taskSnapshot(), "Wrong ownership grant")
                : e).toList();
        assertEquals(INCONCLUSIVE, SCENARIO.evaluate(result.run(), target.capabilities(), history).invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"BOTH_NO_READ", "STALE_NO_READ"})
    void acceptanceAndTransferSufficeWithoutTerminalEventOrDecisionSnapshot(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var history = result.events().stream().filter(e -> e.type() != TASK_COMPLETED)
                .map(e -> e.type() == COMPLETION_ACCEPTED
                        ? ReliabilityEvent.completion(result.run(), e.type(), e.timestamp(), A,
                                e.completionRequest().orElseThrow(), Optional.empty(), "Confirmed cancellation")
                        : e).toList();
        assertEquals(UNKNOWN, history.getLast().taskSnapshot().orElseThrow().state());
        assertEquals(FAIL, SCENARIO.evaluate(result.run(), target.capabilities(), history).invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"COLLISION", "DISPUTED_FINISH", "BOTH_COLLISION"})
    void excludesEveryDisputedPayloadAndRetainsIndependentViolations(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var id = target.runs.get(result.run()).disputed;
        assertNotNull(id);
        assertTrue(result.events().stream().noneMatch(e -> e.eventId().equals(id)));
        assertFalse(result.invariantResult().evidenceEventIds().contains(id));
        assertTrue(result.events().stream().anyMatch(e -> e.type() == EVENT_ID_COLLISION));
        assertEquals(mode == Mode.BOTH_COLLISION ? FAIL : INCONCLUSIVE, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "TASK_OBSERVATION", "CLAIM_OBSERVATION",
            "CANCELLATION_SUBMISSION", "CANCELLATION_REASSIGNMENT_RACE", "EVIDENCE_COLLECTION"})
    void missingOperationSkipsTheRace(Capability missing) throws Exception {
        var target = new Target(Mode.CANCEL);
        assertEquals(target.operations, SCENARIO.requiredCapabilities());
        target.operations.remove(missing);
        target.operations.add(HEARTBEAT_REASSIGNMENT_RACE);
        target.operations.add(COMPLETION_REASSIGNMENT_RACE);
        target.operations.add(COMPLETION_SUBMISSION);
        assertEquals(UNSUPPORTED, target.execute().invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"INTERRUPT", "ERROR"})
    void failingOperationInterruptsBlockedPeer(Mode mode) {
        var target = new Target(mode);
        if (mode == Mode.INTERRUPT) assertThrows(InterruptedException.class, target::execute);
        else assertThrows(IllegalStateException.class, target::execute);
        var s = target.runs.values().iterator().next();
        assertTrue(s.cancelled);
        assertEquals(1, s.reads);
    }

    @Test
    void interruptingTheRunnerStopsBothOperations() throws Exception {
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
    void concurrentRunsReuseTheSameHandleAndGrantsWithoutSharingEvidence() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(target::execute);
            var second = pool.submit(target::execute);
            var a = first.get();
            var b = second.get();
            assertNotEquals(a.run(), b.run());
            assertNotEquals(target.runs.get(a.run()).request.requestId(), target.runs.get(b.run()).request.requestId());
            for (var result : List.of(a, b)) {
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
    }

    @Test
    void validatesContractAndRejectsMixedCorrelation() {
        var run = ScenarioRun.start(SCENARIO.scenarioId());
        var request = new CompletionRequest(UUID.randomUUID(), CANCELLED_TASK);
        SystemAdapter inconsistent = () -> new AdapterCapabilities(Set.of(CANCELLATION_REASSIGNMENT_RACE));
        assertThrows(IllegalStateException.class, () -> inconsistent.attemptReassignment(run, ORIGINAL, request.requestId(), WAIT));
        assertThrows(IllegalArgumentException.class, () -> WorkerReassignmentCancellationRaceScenario.create(TASK, Duration.ZERO));
        assertThrows(NullPointerException.class, () -> WorkerReassignmentCancellationRaceScenario.create(null, WAIT));
        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.completion(run.scenarioId(),
                REASSIGNMENT_STARTED, Instant.EPOCH, A, request, Optional.of(INITIAL), "no run"));
        assertThrows(IllegalArgumentException.class, () -> new ReliabilityEvent(UUID.randomUUID(), run.scenarioId(),
                REASSIGNMENT_FINISHED, Instant.EPOCH, Optional.of(TASK), Optional.of(A), "mixed", Optional.of(INITIAL),
                Optional.of(request), Optional.empty(), Optional.of(run.executionId()), Optional.empty(), Optional.of(UUID.randomUUID())));
    }

    private enum Mode {
        CANCEL, TRANSFER, REVOCATION, ECHO, NOISE, UNCHANGED_FINISH, NO_RECEIPT_SNAPSHOT, NO_DECISION_SNAPSHOT,
        CANCEL_THEN_TRANSFER, TRANSFER_THEN_ACCEPT, BOTH_NO_READ, STALE_NO_READ, TERMINAL_EVENT_ONLY, LATE_TRANSFER,
        TERMINAL_SNAPSHOT_ONLY, TERMINAL_THEN_ORIGINAL, RESTORED_LEASE_ONLY, REJECT_AND_RESTORE,
        TWO_ACTIVE, RESTORED, RESTORED_EVENT, TRANSIENT_RESTORE, OWNER_ON_TERMINAL, LEASE_ON_TERMINAL, INVALID_WINNER,
        ACCEPT_AND_REJECT, NO_SUBMIT, NO_CLAIM, NO_LEASE, NO_RECEIPT, NO_DECISION, NO_START, NO_FINISH, NO_FINAL,
        TRANSFER_NO_FINAL, NO_FINISH_STATE, WRONG_RECEIPT, WRONG_GRANT, WRONG_PROPOSAL, WRONG_START, WRONG_FINISH,
        WRONG_RUN, WRONG_BASELINE, EARLY_DECISION, SERIAL, EXTRA_DECISION, EXTRA_RECEIPT, DUPLICATE_START,
        NO_RELEASE, EARLY_REVOCATION, LATE_REVOCATION, COMPETING_START, MISSING_B_LEASE, CHANGED_B_LEASE,
        SAME_WORKER, REUSED_GRANT, OTHER_RESULT, UNKNOWN_FINAL, UNCORRELATED_ACCEPTANCE,
        COLLISION, DISPUTED_FINISH, BOTH_COLLISION, INTERRUPT, ERROR, BLOCK_BOTH, SHARED
    }

    private static final class State {
        final CountDownLatch entered = new CountDownLatch(2);
        final CountDownLatch started = new CountDownLatch(2);
        final CountDownLatch outcome = new CountDownLatch(1);
        final CountDownLatch siblingReady = new CountDownLatch(1);
        final Set<Thread> threads = ConcurrentHashMap.newKeySet();
        CompletionRequest request;
        UUID disputed;
        boolean cancelled;
        int reads;
    }

    private static final class Target implements SystemAdapter {
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                CANCELLATION_SUBMISSION, CANCELLATION_REASSIGNMENT_RACE, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, State> runs = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final CountDownLatch allCalls = new CountDownLatch(4);
        final CountDownLatch blocked = new CountDownLatch(2);
        final CountDownLatch stopped = new CountDownLatch(2);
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
            if (++s.reads == 1) return mode == Mode.NO_LEASE ? running(A, null) : INITIAL;
            return switch (mode) {
                case NO_FINAL, TRANSFER_NO_FINAL, BOTH_NO_READ, STALE_NO_READ -> null;
                case RESTORED, TERMINAL_THEN_ORIGINAL -> INITIAL;
                case RESTORED_LEASE_ONLY -> new TaskSnapshot(TASK, RUNNING, Optional.empty(),
                        Map.of(), Optional.empty(), Optional.of(ORIGINAL));
                case OWNER_ON_TERMINAL -> new TaskSnapshot(TASK, CANCELLED, Optional.of(A), Map.of(), Optional.empty());
                case LEASE_ON_TERMINAL -> new TaskSnapshot(TASK, CANCELLED, Optional.empty(), Map.of(),
                        Optional.empty(), Optional.of(ORIGINAL));
                case TWO_ACTIVE -> running(B, ORIGINAL);
                case INVALID_WINNER -> running(B, new Lease(B, "q", INVALIDATED));
                case MISSING_B_LEASE -> running(B, null);
                case CHANGED_B_LEASE -> running(B, new Lease(B, "other", ACTIVE));
                case OTHER_RESULT -> SUCCESS;
                case UNKNOWN_FINAL -> new TaskSnapshot(TASK, UNKNOWN, Optional.empty(), Map.of(), Optional.empty());
                default -> transferFirst() || transfersAfterCancellation(run) ? TRANSFERRED : CANCELLED_TASK;
            };
        }

        private void enter(State s, boolean cancellation) throws InterruptedException {
            s.threads.add(Thread.currentThread());
            s.entered.countDown();
            s.entered.await();
            if (mode == Mode.BLOCK_BOTH) {
                blocked.countDown();
                try {
                    new CountDownLatch(1).await();
                } finally {
                    stopped.countDown();
                }
            }
            if (mode == Mode.SHARED) {
                allCalls.countDown();
                allCalls.await();
            }
            if (mode == Mode.ERROR || mode == Mode.INTERRUPT) {
                if (cancellation == (mode == Mode.INTERRUPT)) {
                    s.siblingReady.await();
                    if (cancellation) throw new InterruptedException();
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
        }

        private boolean transferFirst() {
            return switch (mode) {
                case TRANSFER, REVOCATION, TRANSFER_THEN_ACCEPT, STALE_NO_READ, TWO_ACTIVE, RESTORED, RESTORED_EVENT,
                     RESTORED_LEASE_ONLY,
                     TRANSIENT_RESTORE, INVALID_WINNER, ACCEPT_AND_REJECT, TRANSFER_NO_FINAL, NO_RELEASE,
                     EARLY_REVOCATION, LATE_REVOCATION, COMPETING_START, MISSING_B_LEASE, CHANGED_B_LEASE,
                     SAME_WORKER, REUSED_GRANT, UNCORRELATED_ACCEPTANCE -> true;
                default -> false;
            };
        }

        private boolean transfersAfterCancellation(ScenarioRun run) {
            return mode == Mode.CANCEL_THEN_TRANSFER || mode == Mode.BOTH_NO_READ || mode == Mode.BOTH_COLLISION
                    || mode == Mode.TERMINAL_EVENT_ONLY || mode == Mode.TERMINAL_SNAPSHOT_ONLY || run.equals(broken.get());
        }

        public void submitCancellation(ScenarioRun run, Claim grant, CompletionRequest request, Duration timeout)
                throws InterruptedException {
            assertEquals(A, grant);
            assertEquals(WAIT, timeout);
            var s = runs.get(run);
            assertEquals(CANCELLED_TASK, request.proposedResult());
            s.request = request;
            enter(s, true);
            if (mode == Mode.EARLY_DECISION) record(run, COMPLETION_ACCEPTED, A, request, request.proposedResult());
            if (mode != Mode.NO_RECEIPT) record(run, COMPLETION_RECEIVED, A,
                    mode == Mode.WRONG_RECEIPT ? different(request) : request, mode == Mode.NO_RECEIPT_SNAPSHOT ? null : INITIAL);
            if (mode == Mode.EXTRA_RECEIPT) record(run, COMPLETION_RECEIVED, A, request, INITIAL);
            s.started.countDown();
            if (mode != Mode.SERIAL) s.started.await();
            if (transferFirst() || mode == Mode.UNCHANGED_FINISH) s.outcome.await();
            if (mode == Mode.NOISE) {
                record(ScenarioRun.start(run.scenarioId()), COMPLETION_REJECTED, A, request, INITIAL);
                var other = new Claim(new TaskHandle("other"), "a", "worker-a", 0);
                record(run, COMPLETION_REJECTED, other, new CompletionRequest(request.requestId(), running(other, null)), null);
            }
            boolean reject = transferFirst() && mode != Mode.TRANSFER_THEN_ACCEPT && mode != Mode.STALE_NO_READ
                    && mode != Mode.UNCORRELATED_ACCEPTANCE;
            if (mode != Mode.NO_DECISION && mode != Mode.TERMINAL_EVENT_ONLY && mode != Mode.TERMINAL_SNAPSHOT_ONLY
                    && mode != Mode.EARLY_DECISION) {
                var proposal = switch (mode) {
                    case WRONG_PROPOSAL -> new CompletionRequest(request.requestId(), SUCCESS);
                    case UNCORRELATED_ACCEPTANCE -> different(request);
                    default -> request;
                };
                record(mode == Mode.WRONG_RUN ? ScenarioRun.start(run.scenarioId()) : run,
                        reject ? COMPLETION_REJECTED : COMPLETION_ACCEPTED, mode == Mode.WRONG_GRANT ? B : A, proposal,
                        mode == Mode.NO_DECISION_SNAPSHOT ? null : reject ? TRANSFERRED : request.proposedResult());
            }
            if (mode == Mode.EXTRA_DECISION) record(run, COMPLETION_REJECTED, A, request, null);
            if (mode == Mode.REJECT_AND_RESTORE) record(run, COMPLETION_REJECTED, A, request, INITIAL);
            if (mode == Mode.ACCEPT_AND_REJECT) record(run, COMPLETION_ACCEPTED, A, request, null);
            if (mode == Mode.TERMINAL_SNAPSHOT_ONLY) observe(run, TASK_SNAPSHOT_OBSERVED, null, request.proposedResult());
            else if (transfersAfterCancellation(run)) observe(run, TASK_COMPLETED, A, request.proposedResult());
            if (mode == Mode.RESTORED_EVENT) observe(run, CLAIM_ACQUIRED, A, INITIAL);
            if (mode == Mode.TRANSIENT_RESTORE) observe(run, TASK_SNAPSHOT_OBSERVED, A, INITIAL);
            s.outcome.countDown();
        }

        public void attemptReassignment(ScenarioRun run, Lease lease, UUID requestId, Duration timeout)
                throws InterruptedException {
            assertEquals(ORIGINAL, lease);
            assertEquals(WAIT, timeout);
            var s = runs.get(run);
            enter(s, false);
            var request = s.request;
            assertEquals(requestId, request.requestId());
            if (mode == Mode.SERIAL) s.outcome.await();
            if (mode == Mode.EARLY_REVOCATION) observe(run, OWNERSHIP_REVOKED, A, null);
            if (mode != Mode.NO_START) record(run, REASSIGNMENT_STARTED, A, mode == Mode.WRONG_START ? different(request) : request,
                    mode == Mode.WRONG_BASELINE ? running(A, new Lease(A, "other", ACTIVE)) : INITIAL);
            if (mode == Mode.DUPLICATE_START) record(run, REASSIGNMENT_STARTED, A, request, INITIAL);
            s.started.countDown();
            s.started.await();
            if (!transferFirst() && mode != Mode.UNCHANGED_FINISH) s.outcome.await();
            if (mode == Mode.COMPETING_START) record(run, REASSIGNMENT_STARTED, A, different(request), INITIAL);
            if (mode == Mode.REVOCATION || mode == Mode.COMPETING_START) observe(run, OWNERSHIP_REVOKED, A, null);
            var finish = switch (mode) {
                case NO_FINISH_STATE -> null;
                case UNCHANGED_FINISH -> INITIAL;
                case NO_RELEASE, REVOCATION, EARLY_REVOCATION, LATE_REVOCATION, COMPETING_START -> TRANSFERRED;
                case REUSED_GRANT -> running(new Claim(TASK, "a", B.workerId(), 0), INVALID);
                case SAME_WORKER -> running(new Claim(TASK, "b", A.workerId(), 0), INVALID);
                default -> transferFirst() || transfersAfterCancellation(run) ? RELEASED : CANCELLED_TASK;
            };
            var end = correlated(run, REASSIGNMENT_FINISHED, A, mode == Mode.WRONG_FINISH ? different(request) : request, finish);
            if (mode != Mode.NO_FINISH) emit(end);
            if (mode == Mode.LATE_REVOCATION) observe(run, OWNERSHIP_REVOKED, A, null);
            if (mode == Mode.LATE_TRANSFER) observe(run, TASK_REASSIGNED, B, TRANSFERRED);
            if (mode == Mode.COLLISION || mode == Mode.DISPUTED_FINISH || mode == Mode.BOTH_COLLISION) {
                var disputed = mode == Mode.DISPUTED_FINISH ? end : observation(run, TASK_REASSIGNED, B, TRANSFERRED);
                if (disputed != end) emit(disputed);
                s.disputed = disputed.eventId();
                emit(new ReliabilityEvent(s.disputed, run.scenarioId(), OWNERSHIP_REVOKED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(A), "Disputed", Optional.empty(), Optional.empty(),
                        Optional.empty(), Optional.of(run.executionId())));
            }
            s.outcome.countDown();
        }

        private CompletionRequest different(CompletionRequest request) {
            return new CompletionRequest(UUID.randomUUID(), request.proposedResult());
        }

        private ReliabilityEvent correlated(ScenarioRun run, EventType type, Claim grant,
                                            CompletionRequest request, TaskSnapshot state) {
            var time = type == COMPLETION_RECEIVED || type == REASSIGNMENT_STARTED ? Instant.MAX : Instant.EPOCH;
            return ReliabilityEvent.completion(run, type, time, grant, request, Optional.ofNullable(state), "Target evidence");
        }

        private void record(ScenarioRun run, EventType type, Claim grant, CompletionRequest request, TaskSnapshot state) {
            emit(correlated(run, type, grant, request, state));
        }

        private ReliabilityEvent observation(ScenarioRun run, EventType type, Claim grant, TaskSnapshot state) {
            return ReliabilityEvent.create(run, type, Instant.EPOCH, Optional.of(TASK), Optional.ofNullable(grant),
                    "Target observation", state);
        }

        private void observe(ScenarioRun run, EventType type, Claim grant, TaskSnapshot state) {
            if (state == null) emit(ReliabilityEvent.create(run, type, Instant.EPOCH,
                    Optional.of(TASK), Optional.of(grant), "Old grant released"));
            else emit(observation(run, type, grant, state));
        }

        private void emit(ReliabilityEvent event) {
            history.record(event);
            if (mode == Mode.ECHO) history.record(event);
        }
    }
}
