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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.TaskSnapshot.Lease.Status.ACTIVE;
import static core.model.TaskState.RUNNING;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class ConcurrentDuplicateHeartbeatScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim GRANT = new Claim(TASK, "grant", "worker", 1);
    private static final Claim OTHER = new Claim(TASK, "replacement", GRANT.workerId(), GRANT.attempt());
    private static final Duration WAIT = Duration.ofSeconds(3);
    private static final Scenario SCENARIO = ConcurrentDuplicateHeartbeatScenario.create(TASK, WAIT);
    private static final DefaultScenarioExecution RUNNER = new DefaultScenarioExecution();
    private static final TaskSnapshot INITIAL = active(GRANT, "z");
    private static final TaskSnapshot ONCE = active(GRANT, "a");
    private static final TaskSnapshot TWICE = active(GRANT, "k");

    private static TaskSnapshot active(Claim claim, String revision) {
        return new TaskSnapshot(claim.task(), RUNNING, Optional.of(claim), Map.of(), Optional.empty(),
                Optional.of(new Lease(claim, revision, ACTIVE)));
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"CACHED", "REJECT_FIRST", "REJECT_LAST", "REPEATED_IDS"})
    void bothCallsOverlapAndResolveToOneRenewal(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertSame(DuplicateHeartbeatScenario.INVARIANT, result.invariantResult().invariant());
        assertEquals(PASS, result.invariantResult().status());
        var state = target.runs.get(result.run());
        assertEquals(2, state.threads.size());
        assertEquals(2, state.calls.get());
        assertEquals(2, state.reads);
        var events = result.events();
        assertEquals(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED, HEARTBEAT_SUBMITTED, HEARTBEAT_SUBMITTED,
                HEARTBEAT_RECEIVED, HEARTBEAT_RECEIVED,
                mode == Mode.REJECT_FIRST ? HEARTBEAT_REJECTED : HEARTBEAT_ACCEPTED,
                mode == Mode.REJECT_LAST ? HEARTBEAT_REJECTED : HEARTBEAT_ACCEPTED,
                TASK_SNAPSHOT_OBSERVED), events.stream().map(ReliabilityEvent::type).toList());
        assertEquals(INITIAL, events.get(1).taskSnapshot().orElseThrow());
        assertEquals(ONCE, events.getLast().taskSnapshot().orElseThrow());
        for (var event : events.subList(2, 8)) {
            assertTrue(event.belongsTo(result.run()));
            assertEquals(GRANT, event.claim().orElseThrow());
            assertEquals(state.request.get(), event.heartbeatRequestId().orElseThrow());
        }
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"DOUBLE", "DOUBLE_NO_FINAL", "DOUBLE_EXTRA_REJECTION"})
    void distinctAcceptedRevisionsProveTwoRenewals(Mode mode) throws Exception {
        var result = new Target(mode).execute();
        assertEquals(FAIL, result.invariantResult().status());
        assertEquals(List.of(ONCE, TWICE), result.events().stream().filter(e -> e.type() == HEARTBEAT_ACCEPTED)
                .map(e -> e.taskSnapshot().orElseThrow()).toList());
    }

    @Test
    void concurrentCallsWithSerializedTargetProcessingCannotPass() throws Exception {
        var result = new Target(Mode.SERIAL).execute();
        assertEquals(List.of(HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED, HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED),
                result.events().subList(4, 8).stream().map(ReliabilityEvent::type).toList());
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"MISSING_RECEIPT", "MISSING_DECISION", "NO_RECEIPT_STATE",
            "NO_DECISION_STATE", "WRONG_GRANT", "WRONG_TASK", "WRONG_RUN", "WRONG_REQUEST", "COMPETING",
            "NO_FINAL", "FINAL_CHANGED", "FINAL_WRONG_OWNER", "NO_CHANGE", "REVOKED", "BOTH_REJECTED",
            "EXTRA_DECISION", "SAME_RECEIPT_ID", "DIFFERENT_BASELINES", "REJECTION_CHANGED",
            "REJECTION_REGRESSED", "NO_LEASE"})
    void incompleteOrUnattributableEvidenceIsInconclusive(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        if (mode == Mode.NO_LEASE) assertEquals(0, target.runs.get(result.run()).calls.get());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"COLLISION", "DISPUTED_DECISION", "DOUBLE_COLLISION"})
    void disputedIdsAreExcludedWithoutHidingIndependentRenewals(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        var disputed = target.runs.get(result.run()).disputed;
        assertNotNull(disputed);
        assertTrue(result.events().stream().noneMatch(e -> e.eventId().equals(disputed)));
        assertFalse(result.invariantResult().evidenceEventIds().contains(disputed));
        assertEquals(1, result.events().stream().filter(e -> e.type() == EVENT_ID_COLLISION).count());
        assertEquals(mode == Mode.DOUBLE_COLLISION ? FAIL : INCONCLUSIVE, result.invariantResult().status());
    }

    @Test
    void concurrentRunsShareHandlesAndGrantsWithoutSharingEvidence() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(target::execute);
            var second = pool.submit(target::execute);
            var a = first.get();
            var b = second.get();
            assertNotEquals(a.run(), b.run());
            assertNotEquals(target.runs.get(a.run()).request.get(), target.runs.get(b.run()).request.get());
            for (var result : List.of(a, b)) {
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"INTERRUPT", "ERROR"})
    void failedCallCancelsItsBlockedSibling(Mode mode) {
        var target = new Target(mode);
        if (mode == Mode.INTERRUPT) assertThrows(InterruptedException.class, target::execute);
        else assertThrows(IllegalStateException.class, target::execute);
        var state = target.runs.values().iterator().next();
        assertTrue(state.cancelled);
        assertEquals(1, state.reads);
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "TASK_OBSERVATION",
            "HEARTBEAT_SUBMISSION", "CONCURRENT_HEARTBEAT", "EVIDENCE_COLLECTION"})
    void missingOperationSkipsTheEntireExperiment(Capability missing) throws Exception {
        var target = new Target(Mode.CACHED);
        assertEquals(target.operations, SCENARIO.requiredCapabilities());
        target.operations.remove(missing);
        assertEquals(UNSUPPORTED, target.execute().invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @Test
    void validatesInputs() {
        assertThrows(NullPointerException.class, () -> ConcurrentDuplicateHeartbeatScenario.create(null, WAIT));
        assertThrows(NullPointerException.class, () -> ConcurrentDuplicateHeartbeatScenario.create(TASK, null));
        assertThrows(IllegalArgumentException.class, () -> ConcurrentDuplicateHeartbeatScenario.create(TASK, Duration.ZERO));
    }

    private enum Mode {
        CACHED, REJECT_FIRST, REJECT_LAST, REPEATED_IDS, DOUBLE, DOUBLE_NO_FINAL, DOUBLE_EXTRA_REJECTION, SERIAL,
        MISSING_RECEIPT, MISSING_DECISION, NO_RECEIPT_STATE, NO_DECISION_STATE, WRONG_GRANT, WRONG_TASK,
        WRONG_RUN, WRONG_REQUEST, COMPETING, NO_FINAL, FINAL_CHANGED, FINAL_WRONG_OWNER, NO_CHANGE, REVOKED,
        BOTH_REJECTED, EXTRA_DECISION, SAME_RECEIPT_ID, DIFFERENT_BASELINES, REJECTION_CHANGED, NO_LEASE,
        COLLISION, DISPUTED_DECISION, DOUBLE_COLLISION, SHARED, INTERRUPT, ERROR, REJECTION_REGRESSED
    }

    private static final class State {
        final AtomicInteger calls = new AtomicInteger();
        final Set<Thread> threads = ConcurrentHashMap.newKeySet();
        final AtomicReference<UUID> request = new AtomicReference<>();
        final CountDownLatch entered = new CountDownLatch(2);
        final CountDownLatch received = new CountDownLatch(2);
        final CountDownLatch firstDecision = new CountDownLatch(1);
        final CountDownLatch siblingReady = new CountDownLatch(1);
        volatile TaskSnapshot stored = INITIAL;
        volatile boolean cancelled;
        UUID disputed;
        int reads;
    }

    private static final class Target implements SystemAdapter {
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                HEARTBEAT_SUBMISSION, CONCURRENT_HEARTBEAT, EVIDENCE_COLLECTION);
        final Mode mode;
        final Map<ScenarioRun, State> runs = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final CountDownLatch bothRuns = new CountDownLatch(4);

        Target(Mode mode) { this.mode = mode; }

        ScenarioResult execute() throws InterruptedException { return RUNNER.execute(SCENARIO, this); }

        public AdapterCapabilities capabilities() { return new AdapterCapabilities(operations); }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            assertNull(runs.putIfAbsent(run, new State()));
            if (mode == Mode.SHARED) broken.compareAndSet(null, run);
            return new OperationResult(OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            assertEquals(WAIT, timeout);
            return Optional.of(GRANT);
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var state = runs.get(run);
            if (++state.reads == 1) {
                assertEquals(0, state.calls.get());
                if (mode == Mode.NO_LEASE) {
                    return new TaskSnapshot(task, RUNNING, Optional.of(GRANT), Map.of(), Optional.empty());
                }
                return INITIAL;
            }
            assertEquals(2, state.calls.get());
            return switch (mode) {
                case DOUBLE_NO_FINAL, NO_FINAL -> null;
                case FINAL_CHANGED -> TWICE;
                case FINAL_WRONG_OWNER -> active(OTHER, "a");
                default -> state.stored;
            };
        }

        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) { return history.events(); }

        public void submitHeartbeat(ScenarioRun run, Claim grant, UUID id, Duration timeout) throws InterruptedException {
            var state = runs.get(run);
            assertEquals(WAIT, timeout);
            assertEquals(GRANT, grant);
            state.request.compareAndSet(null, id);
            assertEquals(state.request.get(), id);
            state.threads.add(Thread.currentThread());
            boolean first = state.calls.incrementAndGet() == 1;
            // Neither adapter invocation can process the heartbeat until its peer has entered.
            state.entered.countDown();
            state.entered.await();
            if (mode == Mode.SHARED) {
                bothRuns.countDown();
                bothRuns.await();
            }
            if (mode == Mode.INTERRUPT || mode == Mode.ERROR) {
                if (first) {
                    state.siblingReady.await();
                    if (mode == Mode.INTERRUPT) throw new InterruptedException();
                    throw new IllegalStateException("Adapter error");
                }
                state.siblingReady.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException cancelled) {
                    state.cancelled = true;
                    throw cancelled;
                }
            }
            if (mode == Mode.SERIAL && !first) state.firstDecision.await();
            if (first || (mode != Mode.MISSING_RECEIPT && mode != Mode.SAME_RECEIPT_ID)) {
                var before = !first && mode == Mode.NO_RECEIPT_STATE ? null
                        : !first && mode == Mode.DIFFERENT_BASELINES ? ONCE : state.stored;
                var receipt = heartbeat(run, HEARTBEAT_RECEIVED, grant, id, before);
                history.record(receipt);
                if (mode == Mode.REPEATED_IDS || mode == Mode.SAME_RECEIPT_ID) history.record(receipt);
            }
            state.received.countDown();
            if (mode != Mode.SERIAL) state.received.await();
            if (first) {
                if (mode == Mode.COLLISION || mode == Mode.DOUBLE_COLLISION) {
                    var repeated = ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH,
                            Optional.of(TASK), Optional.of(grant), "Repeated grant");
                    history.record(repeated);
                    state.disputed = repeated.eventId();
                }
                if (mode == Mode.REVOKED) history.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED,
                        Instant.EPOCH, Optional.of(TASK), Optional.of(grant), "Revoked"));
                boolean rejected = mode == Mode.REJECT_FIRST || mode == Mode.BOTH_REJECTED;
                if (!rejected && mode != Mode.NO_CHANGE) state.stored = ONCE;
                var decision = heartbeat(run, rejected ? HEARTBEAT_REJECTED : HEARTBEAT_ACCEPTED, grant, id, state.stored);
                history.record(decision);
                if (mode == Mode.DISPUTED_DECISION) state.disputed = decision.eventId();
                if (mode == Mode.REPEATED_IDS) history.record(decision);
                state.firstDecision.countDown();
                return;
            }
            state.firstDecision.await();
            if (state.disputed != null) {
                history.record(new ReliabilityEvent(state.disputed, run.scenarioId(), OWNERSHIP_REVOKED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(grant), "Disputed payload", Optional.empty(),
                        Optional.empty(), Optional.empty(), Optional.of(run.executionId())));
            }
            if (mode == Mode.MISSING_DECISION) return;
            if (mode == Mode.REJECTION_REGRESSED) {
                // The decision contradicts the renewed lease even though the final read agrees with it.
                history.record(heartbeat(run, HEARTBEAT_REJECTED, grant, id, INITIAL));
                return;
            }
            if (mode == Mode.COMPETING) history.record(heartbeat(run, HEARTBEAT_ACCEPTED, grant, UUID.randomUUID(), TWICE));
            if (mode == Mode.DOUBLE_EXTRA_REJECTION) history.record(heartbeat(run, HEARTBEAT_REJECTED, grant, id, ONCE));
            if (mode == Mode.EXTRA_DECISION) history.record(heartbeat(run, HEARTBEAT_ACCEPTED, grant, id, ONCE));
            if (mode == Mode.WRONG_GRANT) grant = OTHER;
            if (mode == Mode.WRONG_REQUEST) id = UUID.randomUUID();
            if (mode == Mode.WRONG_RUN) run = ScenarioRun.start(run.scenarioId());
            if (mode == Mode.WRONG_TASK) grant = new Claim(new TaskHandle("other"), "grant", "worker", 1);
            boolean rejected = mode == Mode.REJECT_LAST || mode == Mode.BOTH_REJECTED || mode == Mode.REJECTION_CHANGED;
            state.stored = switch (mode) {
                case DOUBLE, DOUBLE_COLLISION, DOUBLE_NO_FINAL, DOUBLE_EXTRA_REJECTION, DISPUTED_DECISION,
                     COMPETING, REJECTION_CHANGED -> TWICE;
                case WRONG_GRANT, WRONG_TASK -> active(grant, "k");
                case SHARED -> run.equals(broken.get()) ? TWICE : ONCE;
                case REJECT_FIRST -> ONCE;
                default -> state.stored;
            };
            history.record(heartbeat(run, rejected ? HEARTBEAT_REJECTED : HEARTBEAT_ACCEPTED,
                    grant, id, mode == Mode.NO_DECISION_STATE ? null : state.stored));
        }

        private ReliabilityEvent heartbeat(ScenarioRun run, EventType type, Claim grant, UUID id, TaskSnapshot state) {
            return ReliabilityEvent.heartbeat(run, type, type == HEARTBEAT_RECEIVED ? Instant.MAX : Instant.EPOCH,
                    grant, id, Optional.ofNullable(state), "Target observation");
        }
    }
}
