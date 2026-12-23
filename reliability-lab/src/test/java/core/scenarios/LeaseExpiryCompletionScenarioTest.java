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
import core.model.TaskState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static core.events.EventType.*;
import static core.failures.FailureType.PAUSE_EXECUTION;
import static core.failures.FailureType.SUPPRESS_HEARTBEATS;
import static core.invariants.InvariantStatus.*;
import static org.junit.jupiter.api.Assertions.*;

class LeaseExpiryCompletionScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("work");
    private static final Claim A = new Claim(TASK, "grant-a", "worker-a", 0);
    private static final Claim B = new Claim(TASK, "grant-b", "worker-b", 0);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Scenario SCENARIO = LeaseExpiryCompletionScenario.create(TASK, TIMEOUT);

    private final Target target = new Target();
    private final ScenarioExecution runner = new DefaultScenarioExecution(target.controls());

    @Test
    void rejectsExpiredGrantWhileReplacementIsActive() throws InterruptedException {
        ScenarioResult result = runner.execute(SCENARIO, target);

        assertEquals("INV-001", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(List.of("submit", "claim A", "pause", "suppress", "expire", "claim B",
                "resume", "complete A", "observe", "restore"), target.steps);
        var events = result.events();
        assertEquals(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED, OWNERSHIP_REVOKED, CLAIM_ACQUIRED,
                COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_REJECTED, TASK_SNAPSHOT_OBSERVED),
                events.stream().map(ReliabilityEvent::type).toList());
        assertEquals(A, events.get(1).claim().orElseThrow());
        assertEquals(A, events.get(2).claim().orElseThrow());
        assertEquals(B, events.get(3).claim().orElseThrow());
        for (var event : events.subList(4, 7)) {
            assertEquals(A, event.claim().orElseThrow());
            assertEquals(target.request, event.completionRequest().orElseThrow());
        }
        assertEquals(Optional.of(B), events.getLast().taskSnapshot().orElseThrow().activeClaim());
        assertEquals(events.subList(1, events.size()).stream().map(ReliabilityEvent::eventId).toList(),
                result.invariantResult().evidenceEventIds());
        assertTrue(events.stream().allMatch(event -> event.belongsTo(result.run())));
        assertTrue(target.active.isEmpty());
    }

    @Test
    void acceptingTheExpiredGrantFailsEvenAfterTheTaskBecomesTerminal() throws InterruptedException {
        target.fenced = false;
        var result = runner.execute(SCENARIO, target);

        assertEquals(FAIL, result.invariantResult().status());
        var snapshot = result.events().getLast().taskSnapshot().orElseThrow();
        assertEquals(target.request.proposedResult(), snapshot);
        assertEquals(TaskState.SUCCEEDED, snapshot.state());
        assertTrue(target.active.isEmpty());
    }

    @Test
    void staleAcceptanceFailsWithoutAdvertisedOwnershipFencing() throws InterruptedException {
        target.fenced = false;
        assertFalse(target.capabilities().supports(Capability.OWNERSHIP_FENCING));

        ScenarioResult result = runner.execute(SCENARIO, target);

        assertEquals(FAIL, result.invariantResult().status());
        assertTrue(result.events().stream().anyMatch(event -> event.type() == COMPLETION_ACCEPTED
                && event.claim().equals(Optional.of(A))));
    }

    @Test
    void missingReceiptCannotBeSuppliedByAnotherRequestGrantOrRun() throws InterruptedException {
        target.receipt = false;
        var result = runner.execute(SCENARIO, target);
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertTrue(result.events().stream().noneMatch(event -> event.type() == COMPLETION_RECEIVED));
    }

    @Test
    void receiptWithoutDecisionIsInconclusive() throws InterruptedException {
        target.decision = false;
        assertEquals(INCONCLUSIVE, runner.execute(SCENARIO, target).invariantResult().status());
    }

    @Test
    void rejectionWithoutConfirmationOfTheReplacementIsInconclusive() throws InterruptedException {
        target.unknownSnapshot = true;
        assertEquals(INCONCLUSIVE, runner.execute(SCENARIO, target).invariantResult().status());
    }

    @Test
    void replacementLostBetweenReceiptAndRejectionCannotPass() throws InterruptedException {
        target.revokeDuringCompletion = true;
        var result = runner.execute(SCENARIO, target);
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertEquals(OWNERSHIP_REVOKED, result.events().get(6).type());
        assertEquals(Optional.of(B), result.events().get(6).claim());
    }

    @Test
    void missingInitialClaimSkipsBothControls() throws InterruptedException {
        target.initial = null;
        var result = runner.execute(SCENARIO, target);
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertEquals(List.of("submit", "observe"), target.steps);
        assertTrue(target.active.isEmpty());
    }

    @Test
    void indeterminateSubmissionStopsBeforeAcquisition() throws InterruptedException {
        target.submission = OperationResult.Outcome.INDETERMINATE;
        var result = runner.execute(SCENARIO, target);
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertEquals(List.of("submit"), target.steps);
        assertTrue(result.events().isEmpty());
    }

    @Test
    void expiryTimeoutDoesNotInventRevocationOrAttemptCompletion() throws InterruptedException {
        var shortWait = LeaseExpiryCompletionScenario.create(TASK, Duration.ofMillis(1));
        var result = runner.execute(shortWait, target);
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertTrue(result.events().stream().noneMatch(e -> e.type() == OWNERSHIP_REVOKED));
        assertNull(target.request);
        assertTrue(target.active.isEmpty());
    }

    @Test
    void requiresADifferentWorkerAndANewOwnershipId() throws InterruptedException {
        for (Claim invalid : List.of(new Claim(TASK, A.ownershipId(), B.workerId(), 1),
                new Claim(TASK, B.ownershipId(), A.workerId(), 1))) {
            Target system = new Target();
            system.replacement = invalid;
            var result = new DefaultScenarioExecution(system.controls()).execute(SCENARIO, system);
            assertEquals(INCONCLUSIVE, result.invariantResult().status());
            assertNull(system.request);
            assertTrue(system.active.isEmpty());
        }
    }

    @Test
    void noReplacementLeavesTheExperimentInconclusive() throws InterruptedException {
        target.replacement = null;
        assertEquals(INCONCLUSIVE, runner.execute(SCENARIO, target).invariantResult().status());
        assertNull(target.request);
        assertTrue(target.active.isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "LEASE_EXPIRY",
            "COMPLETION_SUBMISSION", "EVIDENCE_COLLECTION", "TASK_OBSERVATION"})
    void missingAdapterCapabilityPreventsSubmission(Capability missing) throws InterruptedException {
        target.supported.remove(missing);
        var result = runner.execute(SCENARIO, target);
        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(target.steps.isEmpty());
        assertTrue(result.events().isEmpty());
    }

    @ParameterizedTest
    @EnumSource(value = FailureType.class, names = {"PAUSE_EXECUTION", "SUPPRESS_HEARTBEATS"})
    void eitherControlAloneIsInsufficient(FailureType only) throws InterruptedException {
        var partial = FailureInjector.of(Map.of(only, t -> fail("Unexpected injection")));
        var result = new DefaultScenarioExecution(partial).execute(SCENARIO, target);
        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(target.steps.isEmpty());
    }

    @Test
    void requiresATaskAndPositiveTimeout() {
        assertThrows(NullPointerException.class, () -> LeaseExpiryCompletionScenario.create(null, TIMEOUT));
        assertThrows(NullPointerException.class, () -> LeaseExpiryCompletionScenario.create(TASK, null));
        assertThrows(IllegalArgumentException.class, () -> LeaseExpiryCompletionScenario.create(TASK, Duration.ZERO));
    }

    @Test
    void interruptionDuringExpiryReleasesBothControls() {
        target.interrupt = true;
        assertThrows(InterruptedException.class, () -> runner.execute(SCENARIO, target));
        assertEquals(List.of("submit", "claim A", "pause", "suppress", "restore", "resume"), target.steps);
        assertTrue(target.active.isEmpty());
    }

    @Test
    void failureAfterResumeRestoresHeartbeats() {
        target.failCompletion = true;
        assertThrows(IllegalStateException.class, () -> runner.execute(SCENARIO, target));
        assertEquals("restore", target.steps.getLast());
        assertTrue(target.active.isEmpty());
    }

    /** Simulate a five-second lease without sleeping or relying on wall-clock ordering. */
    private static final class Target implements SystemAdapter {
        final EnumSet<Capability> supported = EnumSet.of(Capability.TASK_SUBMISSION, Capability.CLAIM_OBSERVATION,
                Capability.LEASE_EXPIRY, Capability.COMPLETION_SUBMISSION, Capability.EVIDENCE_COLLECTION,
                Capability.TASK_OBSERVATION);
        final EnumSet<FailureType> active = EnumSet.noneOf(FailureType.class);
        final List<String> steps = new ArrayList<>();
        final EventRecorder evidence = new EventRecorder();
        OperationResult.Outcome submission = OperationResult.Outcome.ACCEPTED;
        ScenarioRun submitted;
        Claim initial = A;
        Claim owner;
        Claim replacement = B;
        CompletionRequest request;
        TaskSnapshot completed;
        boolean fenced = true, receipt = true, decision = true;
        boolean expired, interrupt, failCompletion, unknownSnapshot, revokeDuringCompletion;

        FailureInjector controls() {
            return FailureInjector.of(Map.of(
                    PAUSE_EXECUTION, t -> apply(t, PAUSE_EXECUTION, "pause", "resume"),
                    SUPPRESS_HEARTBEATS, t -> apply(t, SUPPRESS_HEARTBEATS, "suppress", "restore")));
        }

        Runnable apply(FailureTarget target, FailureType type, String start, String stop) {
            assertEquals(new FailureTarget(submitted, A), target);
            assertEquals(A, owner);
            assertTrue(active.add(type));
            steps.add(start);
            return () -> {
                assertTrue(active.remove(type));
                steps.add(stop);
            };
        }

        @Override
        public AdapterCapabilities capabilities() {
            return new AdapterCapabilities(supported);
        }

        @Override
        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            submitted = run;
            steps.add("submit");
            return new OperationResult(submission, Optional.empty());
        }

        @Override
        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            assertEquals(submitted, run);
            assertEquals(TASK, task);
            if (owner == null) {
                owner = expired ? replacement : initial;
            }
            if (owner != null) steps.add(expired ? "claim B" : "claim A");
            return Optional.ofNullable(owner);
        }

        @Override
        public boolean awaitLeaseExpiry(ScenarioRun run, Claim claim, Duration timeout) throws InterruptedException {
            assertEquals(submitted, run);
            assertEquals(owner, claim);
            assertTrue(active.contains(PAUSE_EXECUTION));
            if (interrupt) throw new InterruptedException();
            if (!active.contains(SUPPRESS_HEARTBEATS) || timeout.compareTo(Duration.ofSeconds(5)) < 0) return false;
            steps.add("expire");
            expired = true;
            owner = null;
            return true;
        }

        @Override
        public void submitCompletion(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout) {
            assertEquals(submitted, run);
            assertEquals(A, claim);
            assertEquals(B, owner);
            assertEquals(Set.of(SUPPRESS_HEARTBEATS), active);
            assertEquals(TIMEOUT, timeout);
            assertEquals(TASK, request.proposedResult().task());
            steps.add("complete A");
            if (failCompletion) throw new IllegalStateException("Delivery failed");
            this.request = request;
            var other = new CompletionRequest(UUID.randomUUID(), request.proposedResult());
            for (var event : List.of(
                    ReliabilityEvent.completion(run, COMPLETION_RECEIVED, Instant.EPOCH, A, other, Optional.empty(), "Other request"),
                    ReliabilityEvent.completion(run, COMPLETION_RECEIVED, Instant.EPOCH, B, request, Optional.empty(), "Other grant"),
                    ReliabilityEvent.completion(ScenarioRun.start(run.scenarioId()), COMPLETION_RECEIVED,
                            Instant.EPOCH, A, request, Optional.empty(), "Other run"))) {
                evidence.record(event);
            }
            if (receipt) {
                evidence.record(ReliabilityEvent.completion(run, COMPLETION_RECEIVED, Instant.MAX,
                        claim, request, Optional.empty(), "Received"));
            }
            boolean accepted = !fenced || owner.ownershipId().equals(claim.ownershipId());
            if (revokeDuringCompletion) {
                evidence.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                        Optional.empty(), Optional.of(B), "Replacement revoked"));
                owner = null;
            }
            if (accepted) {
                completed = request.proposedResult();
                owner = null;
            }
            if (decision) {
                evidence.record(ReliabilityEvent.completion(run, accepted ? COMPLETION_ACCEPTED : COMPLETION_REJECTED,
                        Instant.EPOCH, claim, request, Optional.empty(), "Decision"));
            }
        }

        @Override
        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            assertEquals(submitted, run);
            return evidence.events();
        }

        @Override
        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            assertEquals(submitted, run);
            assertEquals(TASK, task);
            steps.add("observe");
            if (completed != null) return completed;
            if (unknownSnapshot) return new TaskSnapshot(task, TaskState.UNKNOWN, Optional.empty(), Map.of(), Optional.empty());
            return new TaskSnapshot(task, owner == null ? TaskState.PENDING : TaskState.RUNNING,
                    Optional.ofNullable(owner), Map.of(), Optional.empty());
        }
    }
}
