package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.failures.FailureType;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.OperationResult;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.failures.FailureType.PAUSE_EXECUTION;
import static core.failures.FailureType.SUPPRESS_HEARTBEATS;
import static core.invariants.InvariantStatus.*;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

class StaleCancellationScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim A = new Claim(TASK, "grant-a", "worker-a", 0);
    private static final Claim B = new Claim(TASK, "grant-b", "worker-b", 0);
    private static final TaskSnapshot CANCEL = new TaskSnapshot(TASK, CANCELLED, Optional.empty(), Map.of(), Optional.empty());
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Scenario SCENARIO = StaleCancellationScenario.create(TASK, WAIT);

    private static TaskSnapshot running(Claim owner) {
        return new TaskSnapshot(TASK, RUNNING, Optional.of(owner), Map.of(), Optional.empty());
    }

    @Test
    void rejectsOriginalGrantAndIndependentlyConfirmsTheReplacement() throws Exception {
        var target = new Target(Mode.REJECT);
        assertEquals(target.capabilities().supported(), SCENARIO.requiredCapabilities());
        assertEquals(Set.of(PAUSE_EXECUTION, SUPPRESS_HEARTBEATS), SCENARIO.requiredFailureTypes());
        var result = target.execute();
        assertEquals("INV-009", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        var state = target.runs.get(result.run());
        assertEquals(List.of("submit", "claim", "read", "pause", "suppress", "expire", "claim", "read",
                "resume", "cancel", "read", "restore"), state.steps);
        var events = result.events();
        assertEquals(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED, OWNERSHIP_REVOKED, CLAIM_ACQUIRED,
                        COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_REJECTED, TASK_SNAPSHOT_OBSERVED),
                events.stream().map(ReliabilityEvent::type).toList());
        assertEquals(running(A), events.get(1).taskSnapshot().orElseThrow());
        assertEquals(A, events.get(2).claim().orElseThrow());
        assertEquals(running(B), events.get(3).taskSnapshot().orElseThrow());
        for (var event : events.subList(4, 7)) {
            assertEquals(A, event.claim().orElseThrow());
            assertEquals(state.request, event.completionRequest().orElseThrow());
        }
        assertEquals(running(B), events.getLast().taskSnapshot().orElseThrow());
        assertEquals(events.stream().map(ReliabilityEvent::eventId).toList(), result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"ACCEPT", "ACCEPT_NO_FINAL", "CANCEL_AFTER_REJECTION",
            "CANCEL_NO_DECISION", "TRANSIENT", "ACCEPT_COLLISION", "CANCEL_CONFLICT", "MUTATE", "STALE_TRANSITION",
            "ACCEPT_NO_RECEIPT"})
    void preservesProvenViolations(Mode mode) throws Exception {
        assertEquals(FAIL, new Target(mode).execute().invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_DECISION", "NO_RECEIPT", "CONFLICT", "WRONG_GRANT", "WRONG_REQUEST",
            "NO_FINAL", "UNKNOWN_FINAL", "WRONG_FINAL", "OTHER_FINAL", "FINISHED", "REVOKED", "COLLISION",
            "ALREADY_CANCELLED", "OTHER_CANCELLATION", "CONTRADICTORY_FINAL", "COMPETING_REQUEST", "EARLY_CANCELLATION"})
    void incompleteOrUnattributableEvidenceCannotDecide(Mode mode) throws Exception {
        assertEquals(INCONCLUSIVE, new Target(mode).execute().invariantResult().status());
    }

    @Test
    void unrelatedRunsTasksAndEarlierObservationsDoNotSupplyEvidence() throws Exception {
        var result = new Target(Mode.NOISE).execute();
        assertEquals(PASS, result.invariantResult().status());
        assertTrue(result.events().stream().noneMatch(e -> e.type() == COMPLETION_ACCEPTED || e.type() == TASK_COMPLETED));
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_A", "BAD_A", "NO_EXPIRY", "NO_B", "BAD_B", "REUSED_ID"})
    void incompleteSetupNeverSendsCancellation(Mode mode) throws Exception {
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
    void sameWorkerAndAttemptCanReceiveANewGrant(boolean accepted) throws Exception {
        var target = new Target(accepted ? Mode.ACCEPT : Mode.REJECT);
        target.replacement = new Claim(TASK, "fresh", A.workerId(), A.attempt());
        var result = target.execute();
        assertEquals(accepted ? FAIL : PASS, result.invariantResult().status());
        assertEquals(target.replacement, result.events().get(3).claim().orElseThrow());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "LEASE_EXPIRY",
            "TASK_OBSERVATION", "CANCELLATION_SUBMISSION", "EVIDENCE_COLLECTION"})
    void missingOperationSkipsSubmission(Capability missing) throws Exception {
        var target = new Target(Mode.REJECT);
        target.operations.remove(missing);
        assertEquals(UNSUPPORTED, target.execute().invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = FailureType.class, names = {"PAUSE_EXECUTION", "SUPPRESS_HEARTBEATS"})
    void bothControlsAreRequired(FailureType only) throws Exception {
        var target = new Target(Mode.REJECT);
        var injector = FailureInjector.of(Map.of(only, t -> fail("Unexpected injection")));
        var result = new DefaultScenarioExecution(injector).execute(SCENARIO, target);
        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"INTERRUPT_EXPIRY", "INTERRUPT_CANCEL", "ADAPTER_ERROR"})
    void restoresControlsOnAbortedRuns(Mode mode) {
        var target = new Target(mode);
        if (mode == Mode.ADAPTER_ERROR) assertThrows(IllegalStateException.class, target::execute);
        else assertThrows(InterruptedException.class, target::execute);
        var state = target.runs.values().iterator().next();
        assertTrue(state.active.isEmpty());
        assertEquals(mode == Mode.INTERRUPT_EXPIRY ? "resume" : "restore", state.steps.getLast());
    }

    @Test
    void concurrentRunsShareHandlesAndGrantsButHaveOppositeVerdicts() throws Exception {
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

    @Test
    void validatesConfiguration() {
        assertThrows(NullPointerException.class, () -> StaleCancellationScenario.create(null, WAIT));
        assertThrows(NullPointerException.class, () -> StaleCancellationScenario.create(TASK, null));
        assertThrows(IllegalArgumentException.class, () -> StaleCancellationScenario.create(TASK, Duration.ZERO));
    }

    private enum Mode {
        REJECT, ACCEPT, ACCEPT_NO_FINAL, CANCEL_AFTER_REJECTION, CANCEL_NO_DECISION, TRANSIENT, ACCEPT_COLLISION,
        CANCEL_CONFLICT, MUTATE, NO_DECISION, NO_RECEIPT, CONFLICT, WRONG_GRANT, WRONG_REQUEST, NO_FINAL,
        UNKNOWN_FINAL, WRONG_FINAL, OTHER_FINAL, FINISHED, REVOKED, COLLISION, ALREADY_CANCELLED, OTHER_CANCELLATION,
        CONTRADICTORY_FINAL, NO_A, BAD_A, NO_EXPIRY, NO_B, BAD_B, REUSED_ID, INTERRUPT_EXPIRY, INTERRUPT_CANCEL,
        ADAPTER_ERROR, SHARED, NOISE, STALE_TRANSITION, COMPETING_REQUEST, EARLY_CANCELLATION, ACCEPT_NO_RECEIPT
    }

    private static final class State {
        final List<String> steps = new ArrayList<>();
        final Set<FailureType> active = EnumSet.noneOf(FailureType.class);
        boolean expired;
        CompletionRequest request;
    }

    private static final class Target implements SystemAdapter {
        final Mode mode;
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, LEASE_EXPIRY,
                TASK_OBSERVATION, CANCELLATION_SUBMISSION, EVIDENCE_COLLECTION);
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
            if (runs.containsKey(result.run())) assertTrue(runs.get(result.run()).active.isEmpty());
            return result;
        }

        Runnable apply(FailureTarget target, FailureType type, String start, String stop) {
            assertEquals(new FailureTarget(target.run(), A), target);
            var state = runs.get(target.run());
            assertTrue(state.active.add(type));
            state.steps.add(start);
            return () -> {
                assertTrue(state.active.remove(type));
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
            assertEquals(A, claim);
            assertEquals(WAIT, timeout);
            var state = runs.get(run);
            assertEquals(Set.of(PAUSE_EXECUTION, SUPPRESS_HEARTBEATS), state.active);
            state.steps.add("expire");
            if (mode == Mode.INTERRUPT_EXPIRY) throw new InterruptedException();
            state.expired = mode != Mode.NO_EXPIRY;
            return state.expired;
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var state = runs.get(run);
            state.steps.add("read");
            if (!state.expired) return running(mode == Mode.BAD_A ? B : A);
            if (state.request == null) return running(mode == Mode.BAD_B ? A : replacement);
            return switch (mode) {
                case NO_FINAL, ACCEPT_NO_FINAL -> null;
                case UNKNOWN_FINAL -> new TaskSnapshot(task, UNKNOWN, Optional.empty(), Map.of(), Optional.empty());
                case WRONG_FINAL -> running(A);
                case OTHER_FINAL -> running(new Claim(task, "c", "worker-c", 0));
                case FINISHED -> new TaskSnapshot(task, SUCCEEDED, Optional.empty(), Map.of(), Optional.empty());
                case CONTRADICTORY_FINAL -> new TaskSnapshot(task, CANCELLED, Optional.of(B), Map.of(), Optional.empty());
                case CANCEL_AFTER_REJECTION, CANCEL_NO_DECISION, CANCEL_CONFLICT, ALREADY_CANCELLED,
                     OTHER_CANCELLATION, COMPETING_REQUEST, EARLY_CANCELLATION -> CANCEL;
                default -> running(replacement);
            };
        }

        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            if (mode == Mode.NOISE && runs.get(run).request == null) {
                history.record(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(A), "Before this request", CANCEL));
            }
            return history.events();
        }

        public void submitCancellation(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout)
                throws InterruptedException {
            var state = runs.get(run);
            assertTrue(state.expired);
            assertEquals(A, claim);
            assertEquals(CANCEL, request.proposedResult());
            assertEquals(WAIT, timeout);
            assertEquals(Set.of(SUPPRESS_HEARTBEATS), state.active);
            state.steps.add("cancel");
            state.request = request;
            if (mode == Mode.INTERRUPT_CANCEL) throw new InterruptedException();
            if (mode == Mode.ADAPTER_ERROR) throw new IllegalStateException("Delivery failed");
            if (mode == Mode.NOISE) {
                history.record(ReliabilityEvent.completion(ScenarioRun.start(run.scenarioId()), COMPLETION_ACCEPTED,
                        Instant.EPOCH, A, request, Optional.of(CANCEL), "Other run"));
                history.record(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                        Optional.of(new TaskHandle("other")), Optional.empty(), "Other task"));
            }
            if (mode == Mode.EARLY_CANCELLATION) {
                history.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.EPOCH,
                        Optional.of(TASK), Optional.empty(), "Before receipt", CANCEL));
            }
            var before = mode == Mode.ALREADY_CANCELLED ? CANCEL : running(replacement);
            var receipt = ReliabilityEvent.completion(run, COMPLETION_RECEIVED, Instant.MAX, claim, request,
                    mode == Mode.EARLY_CANCELLATION ? Optional.empty() : Optional.of(before), "Receipt");
            if (mode != Mode.NO_RECEIPT && mode != Mode.ACCEPT_NO_RECEIPT) {
                history.record(receipt);
                history.record(receipt);
            }
            if (mode == Mode.REVOKED) {
                history.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(B), "Replacement revoked"));
            }
            if (mode == Mode.OTHER_CANCELLATION) {
                history.record(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(B), "Replacement completed", CANCEL));
            }
            if (mode == Mode.COMPETING_REQUEST) {
                history.record(ReliabilityEvent.completion(run, COMPLETION_ACCEPTED, Instant.EPOCH,
                        B, new CompletionRequest(UUID.randomUUID(), CANCEL), Optional.of(CANCEL), "Other cancellation"));
            }
            if (mode == Mode.STALE_TRANSITION) {
                history.record(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                        Optional.of(TASK), Optional.of(A), "Cancelled under expired grant", CANCEL));
            }
            if (mode == Mode.COLLISION || mode == Mode.ACCEPT_COLLISION) {
                var id = UUID.randomUUID();
                for (var snapshot : List.of(CANCEL, running(B))) {
                    history.record(new ReliabilityEvent(id, run.scenarioId(), TASK_SNAPSHOT_OBSERVED, Instant.EPOCH,
                            Optional.of(TASK), Optional.empty(), "Disputed", Optional.of(snapshot), Optional.empty(),
                            Optional.empty(), Optional.of(run.executionId())));
                }
            }
            if (mode != Mode.NO_DECISION && mode != Mode.CANCEL_NO_DECISION) {
                boolean accepted = mode == Mode.ACCEPT || mode == Mode.ACCEPT_NO_FINAL
                        || mode == Mode.ACCEPT_COLLISION || mode == Mode.ACCEPT_NO_RECEIPT || run.equals(broken.get());
                var response = mode == Mode.WRONG_REQUEST ? new CompletionRequest(UUID.randomUUID(), CANCEL) : request;
                TaskSnapshot after = switch (mode) {
                    case TRANSIENT -> CANCEL;
                    case MUTATE -> new TaskSnapshot(TASK, RUNNING, Optional.of(B), Map.of("changed", "yes"), Optional.empty());
                    default -> null;
                };
                history.record(ReliabilityEvent.completion(run, accepted ? COMPLETION_ACCEPTED : COMPLETION_REJECTED,
                        Instant.EPOCH, mode == Mode.WRONG_GRANT ? B : A, response, Optional.ofNullable(after), "Decision"));
                if (mode == Mode.CONFLICT || mode == Mode.CANCEL_CONFLICT) {
                    history.record(ReliabilityEvent.completion(run, COMPLETION_ACCEPTED, Instant.EPOCH,
                            A, request, Optional.empty(), "Conflicting decision"));
                }
            }
            if (mode == Mode.SHARED) {
                both.countDown();
                assertTrue(both.await(3, TimeUnit.SECONDS));
            }
        }
    }
}
