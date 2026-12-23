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
import core.model.OperationResult;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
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
import static org.junit.jupiter.api.Assertions.*;

class WorkerCrashRecoveryScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("work");
    private static final Claim A = new Claim(TASK, "grant-a", "worker-a", 0);
    private static final Claim B = new Claim(TASK, "grant-b", "worker-b", 0);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Instant NOW = Instant.EPOCH;
    private static final Scenario SCENARIO = WorkerCrashRecoveryScenario.create(
            TASK, TIMEOUT, Clock.fixed(NOW, ZoneOffset.UTC));

    private final Target target = new Target();
    private final ScenarioExecution runner = new DefaultScenarioExecution(target.controls());

    @Test
    void confirmsRecoveryWithoutRequiringAnAdvertisedGuarantee() throws InterruptedException {
        assertEquals(target.operations, SCENARIO.requiredCapabilities());
        assertEquals(Set.of(PAUSE_EXECUTION, SUPPRESS_HEARTBEATS), SCENARIO.requiredFailureTypes());
        var result = runner.execute(SCENARIO, target);
        assertEquals("INV-004", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        var events = result.events();
        assertEquals(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED, WORKER_FAILED, OWNERSHIP_REVOKED,
                CLAIM_ACQUIRED, TASK_SNAPSHOT_OBSERVED), events.stream().map(ReliabilityEvent::type).toList());
        for (var event : events.subList(1, 4)) {
            assertEquals(A, event.claim().orElseThrow());
        }
        assertEquals(B, events.get(4).claim().orElseThrow());
        assertEquals(B, events.getLast().taskSnapshot().orElseThrow().activeClaim().orElseThrow());
        assertEquals(events.subList(1, events.size()).stream().map(ReliabilityEvent::eventId).toList(),
                result.invariantResult().evidenceEventIds());
        target.assertReleased();
    }

    @Test
    void onlyConfirmedUnavailabilityAfterTheDeadlineFails() throws InterruptedException {
        target.next = null;
        target.unavailable = NOW.plus(TIMEOUT).plusNanos(1);
        var result = runner.execute(SCENARIO, target);
        assertEquals(FAIL, result.invariantResult().status());
        var observation = target.history.events().getLast();
        assertEquals(TASK_UNAVAILABLE, observation.type());
        assertTrue(result.invariantResult().evidenceEventIds().contains(observation.eventId()));
        target.assertReleased();
    }

    @Test
    void finalObservationCanConfirmUnavailabilityAfterTheWait() throws InterruptedException {
        target.next = null;
        target.unavailableOnRead = true;
        assertEquals(FAIL, runner.execute(SCENARIO, target).invariantResult().status());
        target.assertReleased();
    }

    @Test
    void aLaterGrantCannotEraseAMissedDeadline() throws InterruptedException {
        target.unavailable = NOW.plusSeconds(11);
        assertEquals(FAIL, runner.execute(SCENARIO, target).invariantResult().status());
        target.assertReleased();
    }

    @Test
    void timeoutAloneIsInconclusive() throws InterruptedException {
        target.next = null;
        assertInconclusive();
    }

    @Test
    void unavailabilityAtTheDeadlineIsInsufficient() throws InterruptedException {
        target.next = null;
        target.unavailable = NOW.plus(TIMEOUT);
        assertInconclusive();
    }

    @Test
    void unconfirmedExpiryStopsTheReplacementWait() throws InterruptedException {
        target.expired = false;
        assertInconclusive();
        assertTrue(target.recoveryWaits.isEmpty());
    }

    @Test
    void sameWorkerWithANewGrantIsInsufficient() throws InterruptedException {
        target.next = new Claim(TASK, "new", A.workerId(), A.attempt());
        assertInconclusive();
    }

    @Test
    void anotherTaskCannotEstablishRecovery() throws InterruptedException {
        target.next = new Claim(new TaskHandle("other"), B.ownershipId(), B.workerId(), 0);
        assertInconclusive();
    }

    @Test
    void anotherWorkerCannotReuseTheAbandonedGrant() throws InterruptedException {
        target.next = new Claim(TASK, A.ownershipId(), B.workerId(), 0);
        assertInconclusive();
    }

    @Test
    void missingSnapshotCannotConfirmTheReplacement() throws InterruptedException {
        target.missingSnapshot = true;
        assertInconclusive();
    }

    @Test
    void storedOwnerDisagreesWithTheReplacement() throws InterruptedException {
        target.stored = A;
        assertInconclusive();
    }

    @Test
    void foreignRunCannotCorroborateTheWaitEvenWithIdenticalClaims() throws InterruptedException {
        target.foreignGrant = true;
        assertInconclusive();
    }

    @Test
    void conflictingGrantHistoryIsAmbiguous() throws InterruptedException {
        target.extraGrant = new Claim(TASK, "third", "worker-c", 0);
        assertInconclusive();
    }

    @Test
    void renewedEvidenceOfTheExpiredGrantConflictsWithRecovery() throws InterruptedException {
        target.extraGrant = A;
        assertInconclusive();
    }

    private void assertInconclusive() throws InterruptedException {
        assertEquals(INCONCLUSIVE, runner.execute(SCENARIO, target).invariantResult().status());
        target.assertReleased();
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION",
            "LEASE_EXPIRY", "TASK_OBSERVATION", "EVIDENCE_COLLECTION"})
    void missingOperationSkipsSubmission(Capability missing) throws InterruptedException {
        target.operations.remove(missing);
        assertUnsupported(runner);
    }

    @ParameterizedTest
    @EnumSource(value = FailureType.class, names = {"PAUSE_EXECUTION", "SUPPRESS_HEARTBEATS"})
    void partialInjectionSupportSkipsSubmission(FailureType available) throws InterruptedException {
        assertUnsupported(new DefaultScenarioExecution(FailureInjector.of(Map.of(available, t -> () -> {}))));
    }

    private void assertUnsupported(ScenarioExecution execution) throws InterruptedException {
        var result = execution.execute(SCENARIO, target);
        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(result.events().isEmpty());
        assertTrue(target.submitted.isEmpty());
    }

    @Test
    void interruptionReleasesBothControls() {
        target.interrupt = true;
        assertThrows(InterruptedException.class, () -> runner.execute(SCENARIO, target));
        target.assertReleased();
    }

    @Test
    void observationFailureReleasesBothControls() {
        target.error = new IllegalStateException("Observation failed");
        assertSame(target.error, assertThrows(IllegalStateException.class, () -> runner.execute(SCENARIO, target)));
        target.assertReleased();
    }

    @Test
    void concurrentRunsShareHandlesAndGrantsButNeverEvidence() throws Exception {
        target.barrier = new CountDownLatch(2);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(() -> runner.execute(SCENARIO, target));
            var second = pool.submit(() -> runner.execute(SCENARIO, target));
            var results = List.of(first.get(), second.get());
            assertNotEquals(results.getFirst().run(), results.getLast().run());
            for (var result : results) {
                boolean late = result.run().equals(target.lateRun.get());
                assertEquals(late ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
                assertEquals(late, result.events().stream().anyMatch(e -> e.type() == TASK_UNAVAILABLE));
            }
        }
        target.assertReleased();
    }

    private static final class Target implements SystemAdapter {
        final Set<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION,
                LEASE_EXPIRY, TASK_OBSERVATION, EVIDENCE_COLLECTION);
        final EventRecorder history = new EventRecorder();
        final Set<ScenarioRun> submitted = ConcurrentHashMap.newKeySet();
        final Set<ScenarioRun> recoveryWaits = ConcurrentHashMap.newKeySet();
        final Set<FailureTarget> paused = ConcurrentHashMap.newKeySet();
        final Set<FailureTarget> suppressed = ConcurrentHashMap.newKeySet();
        final AtomicReference<ScenarioRun> lateRun = new AtomicReference<>();
        CountDownLatch barrier;
        Claim next = B;
        Claim stored;
        Claim extraGrant;
        Instant unavailable;
        boolean unavailableOnRead;
        boolean expired = true;
        boolean missingSnapshot, foreignGrant, interrupt;
        IllegalStateException error;

        FailureInjector controls() {
            return FailureInjector.of(Map.of(PAUSE_EXECUTION, t -> apply(paused, t),
                    SUPPRESS_HEARTBEATS, t -> apply(suppressed, t)));
        }

        private Runnable apply(Set<FailureTarget> active, FailureTarget target) {
            assertEquals(new FailureTarget(target.run(), A), target);
            assertTrue(active.add(target));
            return () -> assertTrue(active.remove(target));
        }

        void assertReleased() {
            assertTrue(paused.isEmpty());
            assertTrue(suppressed.isEmpty());
        }

        @Override
        public AdapterCapabilities capabilities() {
            return new AdapterCapabilities(operations);
        }

        @Override
        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            assertTrue(submitted.add(run));
            return new OperationResult(OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        @Override
        public boolean awaitLeaseExpiry(ScenarioRun run, Claim claim, Duration timeout) {
            assertEquals(A, claim);
            assertEquals(TIMEOUT, timeout);
            assertTrue(paused.contains(new FailureTarget(run, A)));
            assertTrue(suppressed.contains(new FailureTarget(run, A)));
            return expired;
        }

        @Override
        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout)
                throws InterruptedException {
            assertTrue(submitted.contains(run));
            assertEquals(TASK, task);
            assertEquals(TIMEOUT, timeout);
            if (!paused.contains(new FailureTarget(run, A))) {
                recordGrant(run, A);
                return Optional.of(A);
            }
            assertTrue(recoveryWaits.add(run));
            if (interrupt) {
                throw new InterruptedException();
            }
            Instant observed = barrier != null && lateRun.compareAndSet(null, run)
                    ? NOW.plusSeconds(11) : unavailable;
            if (observed != null) {
                history.record(ReliabilityEvent.create(run, TASK_UNAVAILABLE, observed,
                        Optional.of(task), Optional.empty(), "Target confirmed unavailability"));
            }
            if (next != null) {
                recordGrant(foreignGrant ? ScenarioRun.start(run.scenarioId()) : run, next);
            }
            if (extraGrant != null) {
                recordGrant(run, extraGrant);
            }
            if (barrier != null) {
                barrier.countDown();
                assertTrue(barrier.await(5, TimeUnit.SECONDS));
            }
            return Optional.ofNullable(next);
        }

        private void recordGrant(ScenarioRun run, Claim grant) {
            history.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, NOW,
                    Optional.empty(), Optional.of(grant), "Grant observed"));
        }

        @Override
        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            assertTrue(paused.contains(new FailureTarget(run, A)));
            assertTrue(suppressed.contains(new FailureTarget(run, A)));
            if (error != null) {
                throw error;
            }
            if (missingSnapshot) {
                return null;
            }
            if (unavailableOnRead) {
                history.record(ReliabilityEvent.create(run, TASK_UNAVAILABLE, NOW.plusSeconds(11),
                        Optional.of(task), Optional.empty(), "Recovery still blocked at observation"));
            }
            Claim active = stored != null ? stored : next;
            if (active == null || !task.equals(active.task())) {
                return new TaskSnapshot(task, TaskState.PENDING, Optional.empty(), Map.of(), Optional.empty());
            }
            return new TaskSnapshot(task, TaskState.RUNNING, Optional.of(active), Map.of(), Optional.empty());
        }

        @Override
        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            // Deliberately expose mixed histories to exercise defensive run filtering.
            return history.events();
        }
    }
}
