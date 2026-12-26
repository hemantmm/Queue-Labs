package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.failures.FailureType;
import core.model.*;
import core.model.TaskSnapshot.Lease;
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
import static core.failures.FailureType.PAUSE_EXECUTION;
import static core.failures.FailureType.SUPPRESS_HEARTBEATS;
import static core.invariants.InvariantStatus.*;
import static core.model.TaskSnapshot.Lease.Status.ACTIVE;
import static core.model.TaskSnapshot.Lease.Status.INVALIDATED;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

class StaleHeartbeatScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim A = new Claim(TASK, "grant-a", "worker-a", 0);
    private static final Claim B = new Claim(TASK, "grant-b", "worker-b", 0);
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Scenario SCENARIO = StaleHeartbeatScenario.create(TASK, WAIT);

    private static TaskSnapshot running(Claim owner, Lease lease) {
        return new TaskSnapshot(TASK, RUNNING, Optional.of(owner), Map.of(), Optional.empty(), Optional.ofNullable(lease));
    }

    private static TaskSnapshot active(Claim owner) {
        return running(owner, new Lease(owner, "revision-1", ACTIVE));
    }

    @Test
    void rejectionRequiresTheOriginalRequestAndIndependentLeaseReads() throws Exception {
        var target = new Target(Mode.REJECT);
        assertEquals(target.capabilities().supported(), SCENARIO.requiredCapabilities());
        assertEquals(Set.of(PAUSE_EXECUTION, SUPPRESS_HEARTBEATS), SCENARIO.requiredFailureTypes());
        var result = target.execute();
        assertEquals("INV-010", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        var state = target.runs.get(result.run());
        assertEquals(List.of("submit", "claim", "read", "pause", "suppress", "expiry", "claim", "read",
                "resume", "heartbeat", "read", "restore"), state.steps);
        var events = result.events();
        assertEquals(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED, OWNERSHIP_REVOKED, CLAIM_ACQUIRED,
                        HEARTBEAT_SUBMITTED, HEARTBEAT_RECEIVED, HEARTBEAT_REJECTED, TASK_SNAPSHOT_OBSERVED),
                events.stream().map(ReliabilityEvent::type).toList());
        assertEquals(active(A), events.get(1).taskSnapshot().orElseThrow());
        assertEquals(A, events.get(2).claim().orElseThrow());
        assertEquals(active(B), events.get(3).taskSnapshot().orElseThrow());
        for (var event : events.subList(4, 7)) {
            assertEquals(A, event.claim().orElseThrow());
            assertEquals(state.request, event.heartbeatRequestId().orElseThrow());
        }
        assertEquals(active(B), events.getLast().taskSnapshot().orElseThrow());
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"ACCEPT", "ACCEPT_NO_FINAL", "RESTORE", "RESTORE_EVENT",
            "OLD_LEASE", "REVOKE", "INVALIDATE", "TRANSIENT", "ACCEPT_COLLISION"})
    void detectsRenewalRestorationAndInterference(Mode mode) throws Exception {
        assertEquals(FAIL, new Target(mode).execute().invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"TWO_ACCEPTANCES", "ACCEPT_THEN_REJECT", "CONTRADICTORY", "TWO_RECEIPTS"})
    void correlatedAcceptanceAfterReceiptSurvivesAdditionalEvidence(Mode mode) throws Exception {
        var result = new Target(mode).execute();
        var expected = switch (mode) {
            case TWO_ACCEPTANCES -> List.of(HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED, HEARTBEAT_ACCEPTED);
            case ACCEPT_THEN_REJECT -> List.of(HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED, HEARTBEAT_REJECTED);
            case CONTRADICTORY -> List.of(HEARTBEAT_RECEIVED, HEARTBEAT_REJECTED, HEARTBEAT_ACCEPTED);
            case TWO_RECEIPTS -> List.of(HEARTBEAT_RECEIVED, HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED);
            default -> throw new AssertionError(mode);
        };
        var probe = result.events().stream().filter(e -> e.type() == HEARTBEAT_SUBMITTED).findFirst().orElseThrow();
        var observations = result.events().stream()
                .filter(e -> e.type() != HEARTBEAT_SUBMITTED && e.heartbeatRequestId().isPresent()).toList();
        assertEquals(expected, observations.stream().map(ReliabilityEvent::type).toList());
        for (var event : observations) {
            assertEquals(Optional.of(A), event.claim());
            assertEquals(probe.heartbeatRequestId(), event.heartbeatRequestId());
        }
        assertEquals(FAIL, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_RECEIPT", "ACCEPT_NO_RECEIPT", "NO_DECISION", "RETURN_ONLY",
            "EARLY_ACCEPTANCE", "EARLY_DECISION", "WRONG_REQUEST", "WRONG_GRANT", "UNCORRELATED",
            "NO_BASELINE_LEASE", "NO_FINAL_LEASE", "NO_FINAL", "CHANGED_REVISION", "OTHER_LEASE",
            "OTHER_OWNER", "COLLISION", "EARLY_REVOCATION", "COMPLETED", "ALREADY_INVALID", "ALREADY_RESTORED"})
    void incompleteOrAmbiguousEvidenceCannotEstablishAVerdict(Mode mode) throws Exception {
        assertEquals(INCONCLUSIVE, new Target(mode).execute().invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_A", "BAD_A", "NO_EXPIRY", "NO_B", "BAD_B", "REUSED_ID"})
    void incompleteHandoffSkipsManualDelivery(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = target.execute();
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertNull(target.runs.get(result.run()).request);
        if (mode == Mode.NO_EXPIRY) {
            assertTrue(result.events().stream().noneMatch(e -> e.type() == OWNERSHIP_REVOKED));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void sameWorkerAndAttemptWithDifferentGrant(boolean accepts) throws Exception {
        var target = new Target(accepts ? Mode.ACCEPT : Mode.REJECT);
        target.replacement = new Claim(TASK, "new", A.workerId(), A.attempt());
        var result = target.execute();
        assertEquals(accepts ? FAIL : PASS, result.invariantResult().status());
        assertEquals(active(target.replacement), result.events().getLast().taskSnapshot().orElseThrow());
    }

    @Test
    void filtersPriorHistoryOtherTasksRunsRequestsAndGrants() throws Exception {
        var result = new Target(Mode.NOISE).execute();
        assertEquals(PASS, result.invariantResult().status());
        assertTrue(result.events().stream().noneMatch(e -> e.type() == HEARTBEAT_ACCEPTED));
        assertEquals(1, result.events().stream().filter(e -> e.type() == OWNERSHIP_REVOKED).count());
    }

    @Test
    void concurrentRunsKeepIdenticalHandlesAndGrantsIsolated() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(target::execute);
            var second = pool.submit(target::execute);
            var a = first.get(5, TimeUnit.SECONDS);
            var b = second.get(5, TimeUnit.SECONDS);
            assertNotEquals(a.run(), b.run());
            assertNotEquals(target.runs.get(a.run()).request, target.runs.get(b.run()).request);
            for (var result : List.of(a, b)) {
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "LEASE_EXPIRY",
            "TASK_OBSERVATION", "HEARTBEAT_SUBMISSION", "EVIDENCE_COLLECTION"})
    void missingOperationSkipsSubmission(Capability missing) throws Exception {
        var target = new Target(Mode.REJECT);
        target.operations.remove(missing);
        assertEquals(UNSUPPORTED, target.execute().invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = FailureType.class, names = {"PAUSE_EXECUTION", "SUPPRESS_HEARTBEATS"})
    void eitherControlAloneIsInsufficient(FailureType only) throws Exception {
        var target = new Target(Mode.REJECT);
        var controls = FailureInjector.of(Map.of(only, t -> fail("Unexpected injection")));
        var result = new DefaultScenarioExecution(controls).execute(SCENARIO, target);
        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"INTERRUPT_EXPIRY", "INTERRUPT_HEARTBEAT", "ERROR"})
    void restoresControlsOnAbortedRuns(Mode mode) {
        var target = new Target(mode);
        if (mode == Mode.ERROR) assertThrows(IllegalStateException.class, target::execute);
        else assertThrows(InterruptedException.class, target::execute);
        var state = target.runs.values().iterator().next();
        assertTrue(state.controls.isEmpty());
        assertEquals(mode == Mode.INTERRUPT_EXPIRY ? "resume" : "restore", state.steps.getLast());
    }

    @Test
    void validatesConfigurationAndManualSubmissionContract() {
        var run = ScenarioRun.start(SCENARIO.scenarioId());
        var id = UUID.randomUUID();
        SystemAdapter unsupported = () -> new AdapterCapabilities(Set.of(HEARTBEAT));
        SystemAdapter inconsistent = () -> new AdapterCapabilities(Set.of(HEARTBEAT_SUBMISSION));
        assertThrows(UnsupportedOperationException.class, () -> unsupported.submitHeartbeat(run, A, id, WAIT));
        assertThrows(IllegalStateException.class, () -> inconsistent.submitHeartbeat(run, A, id, WAIT));
        assertThrows(NullPointerException.class, () -> unsupported.submitHeartbeat(null, A, id, WAIT));
        assertThrows(NullPointerException.class, () -> unsupported.submitHeartbeat(run, null, id, WAIT));
        assertThrows(NullPointerException.class, () -> unsupported.submitHeartbeat(run, A, null, WAIT));
        assertThrows(NullPointerException.class, () -> unsupported.submitHeartbeat(run, A, id, null));
        assertThrows(IllegalArgumentException.class, () -> unsupported.submitHeartbeat(run, A, id, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> StaleHeartbeatScenario.create(TASK, Duration.ZERO));
        assertThrows(NullPointerException.class, () -> StaleHeartbeatScenario.create(null, WAIT));
    }

    @Test
    void validatesLeaseAndHeartbeatEvidence() {
        var run = ScenarioRun.start(SCENARIO.scenarioId());
        assertThrows(IllegalArgumentException.class, () -> new Lease(B, " ", ACTIVE));
        var other = new Claim(new TaskHandle("other"), "b", "worker", 0);
        assertThrows(IllegalArgumentException.class, () -> running(B, new Lease(other, "v", ACTIVE)));
        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.heartbeat(run, COMPLETION_ACCEPTED,
                Instant.EPOCH, A, UUID.randomUUID(), Optional.empty(), "Wrong type"));
    }

    private enum Mode {
        REJECT, ACCEPT, ACCEPT_NO_FINAL, RESTORE, RESTORE_EVENT, OLD_LEASE, REVOKE, INVALIDATE, TRANSIENT,
        ACCEPT_COLLISION, NO_RECEIPT, ACCEPT_NO_RECEIPT, NO_DECISION, RETURN_ONLY, CONTRADICTORY, EARLY_DECISION,
        TWO_ACCEPTANCES, ACCEPT_THEN_REJECT, TWO_RECEIPTS, EARLY_ACCEPTANCE,
        WRONG_REQUEST, WRONG_GRANT, UNCORRELATED, NO_BASELINE_LEASE, NO_FINAL_LEASE, NO_FINAL, CHANGED_REVISION,
        OTHER_LEASE, OTHER_OWNER, COLLISION, EARLY_REVOCATION, COMPLETED, NO_A, BAD_A, NO_EXPIRY, NO_B, BAD_B,
        REUSED_ID, NOISE, SHARED, INTERRUPT_EXPIRY, INTERRUPT_HEARTBEAT, ERROR, ALREADY_INVALID, ALREADY_RESTORED
    }

    private static final class State {
        final List<String> steps = new ArrayList<>();
        final Set<FailureType> controls = EnumSet.noneOf(FailureType.class);
        boolean expired;
        UUID request;
    }

    private static final class Target implements SystemAdapter {
        final Mode mode;
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, LEASE_EXPIRY,
                TASK_OBSERVATION, HEARTBEAT_SUBMISSION, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, State> runs = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final CountDownLatch both = new CountDownLatch(2);
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final DefaultScenarioExecution runner = new DefaultScenarioExecution(FailureInjector.of(Map.of(
                PAUSE_EXECUTION, t -> apply(t, PAUSE_EXECUTION, "pause", "resume"),
                SUPPRESS_HEARTBEATS, t -> apply(t, SUPPRESS_HEARTBEATS, "suppress", "restore"))));
        Claim replacement = B;

        Target(Mode mode) {
            this.mode = mode;
            if (mode == Mode.REUSED_ID) replacement = new Claim(TASK, A.ownershipId(), B.workerId(), 1);
        }

        ScenarioResult execute() throws InterruptedException {
            var result = runner.execute(SCENARIO, this);
            if (runs.containsKey(result.run())) assertTrue(runs.get(result.run()).controls.isEmpty());
            return result;
        }

        Runnable apply(FailureTarget target, FailureType type, String start, String stop) {
            assertEquals(new FailureTarget(target.run(), A), target);
            var state = runs.get(target.run());
            assertTrue(state.controls.add(type));
            state.steps.add(start);
            return () -> {
                assertTrue(state.controls.remove(type));
                state.steps.add(stop);
            };
        }

        public AdapterCapabilities capabilities() { return new AdapterCapabilities(operations); }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            var state = new State();
            assertNull(runs.putIfAbsent(run, state));
            state.steps.add("submit");
            if (mode == Mode.SHARED) broken.compareAndSet(null, run);
            return new OperationResult(OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            assertEquals(WAIT, timeout);
            var state = runs.get(run);
            state.steps.add("claim");
            if (state.expired ? mode == Mode.NO_B : mode == Mode.NO_A) return Optional.empty();
            return Optional.of(state.expired ? replacement : A);
        }

        public boolean awaitLeaseExpiry(ScenarioRun run, Claim claim, Duration timeout) throws InterruptedException {
            var state = runs.get(run);
            assertEquals(A, claim);
            assertEquals(WAIT, timeout);
            assertEquals(Set.of(PAUSE_EXECUTION, SUPPRESS_HEARTBEATS), state.controls);
            state.steps.add("expiry");
            if (mode == Mode.INTERRUPT_EXPIRY) throw new InterruptedException();
            state.expired = mode != Mode.NO_EXPIRY;
            return state.expired;
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var state = runs.get(run);
            state.steps.add("read");
            if (!state.expired) return active(mode == Mode.BAD_A ? B : A);
            if (state.request == null) {
                if (mode == Mode.NO_BASELINE_LEASE) return running(B, null);
                return active(mode == Mode.BAD_B ? A : replacement);
            }
            return switch (mode) {
                case NO_FINAL, ACCEPT_NO_FINAL -> null;
                case NO_FINAL_LEASE -> running(B, null);
                case CHANGED_REVISION -> running(B, new Lease(B, "revision-2", ACTIVE));
                case INVALIDATE, ALREADY_INVALID -> running(B, new Lease(B, "revision-1", INVALIDATED));
                case OTHER_OWNER -> active(new Claim(TASK, "third", "third", 0));
                case OTHER_LEASE -> running(B, new Lease(new Claim(TASK, "third", "third", 0), "v", ACTIVE));
                case RESTORE -> active(A);
                case OLD_LEASE, ALREADY_RESTORED -> running(B, new Lease(A, "restored", ACTIVE));
                default -> active(replacement);
            };
        }

        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            if (mode == Mode.NOISE && runs.get(run).request == null) {
                history.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(B), "Historical revocation"));
            }
            return history.events();
        }

        public void submitHeartbeat(ScenarioRun run, Claim claim, UUID id, Duration timeout) throws InterruptedException {
            var state = runs.get(run);
            assertTrue(state.expired);
            assertEquals(A, claim);
            assertEquals(WAIT, timeout);
            assertEquals(Set.of(SUPPRESS_HEARTBEATS), state.controls);
            state.steps.add("heartbeat");
            state.request = id;
            if (mode == Mode.INTERRUPT_HEARTBEAT) throw new InterruptedException();
            if (mode == Mode.ERROR) throw new IllegalStateException("Adapter failure");
            if (mode == Mode.RETURN_ONLY) return;
            if (mode == Mode.EARLY_REVOCATION) revoke(run);
            if (mode == Mode.EARLY_DECISION) decision(run, claim, id, false);
            if (mode == Mode.EARLY_ACCEPTANCE) decision(run, claim, id, true);
            if (mode != Mode.NO_RECEIPT && mode != Mode.ACCEPT_NO_RECEIPT) {
                var before = switch (mode) {
                    case ALREADY_INVALID -> running(B, new Lease(B, "revision-1", INVALIDATED));
                    case ALREADY_RESTORED -> running(B, new Lease(A, "restored", ACTIVE));
                    default -> active(replacement);
                };
                var receipt = ReliabilityEvent.heartbeat(run, HEARTBEAT_RECEIVED, Instant.MAX, claim, id,
                        Optional.of(before), "Received");
                history.record(receipt);
                history.record(receipt);
                if (mode == Mode.TWO_RECEIPTS) {
                    history.record(ReliabilityEvent.heartbeat(run, HEARTBEAT_RECEIVED, Instant.MAX, claim, id,
                            Optional.of(before), "Second receipt"));
                }
            }
            if (mode == Mode.NOISE) {
                history.record(ReliabilityEvent.heartbeat(ScenarioRun.start(run.scenarioId()), HEARTBEAT_ACCEPTED,
                        Instant.EPOCH, A, id, Optional.empty(), "Other run"));
                history.record(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                        Optional.of(new TaskHandle("other")), Optional.empty(), "Other task"));
                history.record(ReliabilityEvent.heartbeat(run, HEARTBEAT_ACCEPTED,
                        Instant.EPOCH, B, id, Optional.empty(), "Other grant"));
                history.record(ReliabilityEvent.heartbeat(run, HEARTBEAT_ACCEPTED,
                        Instant.EPOCH, A, UUID.randomUUID(), Optional.empty(), "Other request"));
            }
            if (mode == Mode.REVOKE) revoke(run);
            if (mode == Mode.RESTORE_EVENT) {
                history.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(A), "Expired grant reactivated"));
            }
            if (mode == Mode.COMPLETED) {
                history.record(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(B), "Replacement completed"));
            }
            if (mode == Mode.COLLISION || mode == Mode.ACCEPT_COLLISION) {
                var disputed = UUID.randomUUID();
                for (var snapshot : List.of(active(A), active(B))) {
                    history.record(new ReliabilityEvent(disputed, run.scenarioId(), TASK_SNAPSHOT_OBSERVED, Instant.EPOCH,
                            Optional.of(TASK), Optional.empty(), "Disputed", Optional.of(snapshot), Optional.empty(),
                            Optional.empty(), Optional.of(run.executionId())));
                }
            }
            if (mode == Mode.UNCORRELATED) {
                history.record(ReliabilityEvent.create(run, HEARTBEAT_REJECTED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(A), "No request ID"));
            } else if (mode != Mode.NO_DECISION && mode != Mode.EARLY_DECISION && mode != Mode.EARLY_ACCEPTANCE) {
                boolean accepted = switch (mode) {
                    case ACCEPT, ACCEPT_NO_FINAL, ACCEPT_COLLISION, ACCEPT_NO_RECEIPT,
                         TWO_ACCEPTANCES, ACCEPT_THEN_REJECT, TWO_RECEIPTS -> true;
                    default -> run.equals(broken.get());
                };
                decision(run, mode == Mode.WRONG_GRANT ? B : claim, mode == Mode.WRONG_REQUEST ? UUID.randomUUID() : id, accepted);
                if (mode == Mode.CONTRADICTORY || mode == Mode.TWO_ACCEPTANCES) decision(run, claim, id, true);
                if (mode == Mode.ACCEPT_THEN_REJECT) decision(run, claim, id, false);
            }
            if (mode == Mode.SHARED) {
                both.countDown();
                assertTrue(both.await(3, TimeUnit.SECONDS));
            }
        }

        private void decision(ScenarioRun run, Claim claim, UUID id, boolean accepted) {
            history.record(ReliabilityEvent.heartbeat(run, accepted ? HEARTBEAT_ACCEPTED : HEARTBEAT_REJECTED,
                    Instant.EPOCH, claim, id, mode == Mode.TRANSIENT ? Optional.of(active(A)) : Optional.empty(), "Decision"));
        }

        private void revoke(ScenarioRun run) {
            history.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                    Optional.of(TASK), Optional.of(B), "Lease revoked"));
        }
    }
}
