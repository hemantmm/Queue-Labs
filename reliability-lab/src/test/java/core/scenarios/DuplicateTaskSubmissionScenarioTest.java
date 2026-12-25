package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.events.ReliabilityEvent.SubmissionResult;
import core.events.ReliabilityEvent.TaskExecution;
import core.invariants.InvariantStatus;
import core.model.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.OperationResult.Outcome.*;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

class DuplicateTaskSubmissionScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim A = new Claim(TASK, "a", "worker", 0);
    private static final Claim B = new Claim(TASK, "b", "worker", 0);
    private static final Duration TIMEOUT = Duration.ofSeconds(1);
    private static final Scenario SERIAL = DuplicateTaskSubmissionScenario.create(TASK, TIMEOUT);
    private static final Scenario RACE = DuplicateTaskSubmissionScenario.concurrent(TASK, TIMEOUT);
    private final DefaultScenarioExecution runner = new DefaultScenarioExecution();

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void cachedAcceptancesResolveEveryCallToOneExecution(int count) throws Exception {
        var scenario = DuplicateTaskSubmissionScenario.create(TASK, count, TIMEOUT);
        var result = runner.execute(scenario, new Target(Mode.CACHED));
        assertEquals(PASS, result.invariantResult().status());
        var calls = result.events().stream().filter(e -> e.type() == TASK_SUBMITTED)
                .map(ReliabilityEvent::eventId).toList();
        assertEquals(count, new HashSet<>(calls).size());
        var evidence = result.events().stream().flatMap(e -> e.submission().stream()).toList();
        assertEquals(calls, evidence.stream().filter(SubmissionResult.class::isInstance)
                .map(e -> e.submissionId()).toList());
        assertEquals(calls.stream().map(id -> new TaskExecution(id, "one")).toList(),
                evidence.stream().filter(TaskExecution.class::isInstance).toList());
        assertEquals(result.events().stream().map(ReliabilityEvent::eventId).toList(),
                result.invariantResult().evidenceEventIds());
    }

    @Test
    void rejectedDuplicateDoesNotRequireANewExecution() throws Exception {
        var result = runner.execute(SERIAL, new Target(Mode.REJECT));
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(List.of(ACCEPTED, REJECTED), result.events().stream()
                .flatMap(e -> e.submission().stream()).filter(SubmissionResult.class::isInstance)
                .map(e -> ((SubmissionResult) e).result().outcome()).toList());
    }

    @Test
    void replacementGrantAfterRevocationStillBelongsToOneExecution() throws Exception {
        var result = runner.execute(SERIAL, new Target(Mode.RECLAIM));
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(List.of(A, B), result.events().stream().filter(e -> e.type() == CLAIM_ACQUIRED)
                .map(e -> e.claim().orElseThrow()).toList());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"TWO_EXECUTIONS", "REVOKED_ACTIVE", "OVERWRITE", "REGRESSION",
            "COMPLETED_THEN_RUNNING"})
    void independentViolationsFail(Mode mode) throws Exception {
        assertEquals(FAIL, runner.execute(SERIAL, new Target(mode)).invariantResult().status());
    }

    @Test
    void alreadyCompletedTaskKeepsItsResult() throws Exception {
        assertEquals(PASS, runner.execute(SERIAL, new Target(Mode.TERMINAL)).invariantResult().status());
    }

    @ParameterizedTest
    @CsvSource({"RUNNING, FAIL", "PENDING, FAIL", "UNKNOWN, INCONCLUSIVE", ", INCONCLUSIVE", "SUCCEEDED, PASS"})
    void completionDiscoveredAfterFinalRead(TaskState state, InvariantStatus expected) throws Exception {
        var target = new Target(Mode.CACHED) {
            private boolean publishCompletion;

            @Override
            public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
                if (counts.get(run).get() == 1) return super.observeTask(run, task);
                publishCompletion = true;
                if (state == null) return null;
                return state == RUNNING ? running(A)
                        : new TaskSnapshot(task, state, Optional.empty(), Map.of(), Optional.empty());
            }

            @Override
            public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
                if (publishCompletion) {
                    publishCompletion = false;
                    history.record(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                            Optional.of(TASK), Optional.of(A), "Completion discovered after final read"));
                }
                return super.eventsForRun(run);
            }
        };
        var result = runner.execute(SERIAL, target);
        var events = result.events();
        assertEquals(TASK_COMPLETED, events.getLast().type());
        var preceding = events.get(events.size() - 2);
        if (state == null) {
            assertEquals(CLAIM_ACQUIRED, preceding.type());
        } else {
            assertEquals(TASK_SNAPSHOT_OBSERVED, preceding.type());
            assertEquals(state, preceding.taskSnapshot().orElseThrow().state());
        }
        assertEquals(expected, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"MISSING_RESULT", "UNKNOWN_RESULT", "MISSING_ID", "WRONG_CALL",
            "NO_FINAL", "NO_GRANT", "UNCONFIRMED_GRANTS", "ALL_REJECTED"})
    void insufficientEvidenceCannotPass(Mode mode) throws Exception {
        assertEquals(INCONCLUSIVE, runner.execute(SERIAL, new Target(mode)).invariantResult().status());
    }

    @Test
    void legacyAdapterCanReportAcceptanceWithoutExecutionIdentity() throws Exception {
        var target = new LegacyTarget();
        assertEquals(INCONCLUSIVE, runner.execute(SERIAL, target).invariantResult().status());
        assertEquals(2, target.calls.get());
    }

    @Test
    void identicalEventsAreCountedOnce() throws Exception {
        var result = runner.execute(SERIAL, new Target(Mode.REPEAT));
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(2, result.events().stream().filter(e -> e.type() == TASK_EXECUTION_OBSERVED).count());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"COLLISION", "COLLISION_AND_DUPLICATE"})
    void excludesBothDisputedPayloadsAndKeepsIndependentEvidence(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = runner.execute(SERIAL, target);
        assertEquals(mode == Mode.COLLISION ? INCONCLUSIVE : FAIL, result.invariantResult().status());
        assertTrue(result.events().stream().noneMatch(e -> e.eventId().equals(target.disputed)));
        assertEquals(1, result.events().stream().filter(e -> e.type() == EVENT_ID_COLLISION).count());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"OVERLAP", "OVERLAP_TWO"})
    void overlappingCallsCorrelateIndependently(Mode mode) throws Exception {
        var target = new Target(mode);
        var result = runner.execute(RACE, target);
        assertEquals(mode == Mode.OVERLAP ? PASS : FAIL, result.invariantResult().status());
        assertEquals(List.of(TASK_SUBMITTED, TASK_SUBMITTED),
                result.events().stream().limit(2).map(ReliabilityEvent::type).toList());
    }

    @Test
    void sharedTaskAndMixedAdapterHistoryStayIsolatedByRun() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(() -> runner.execute(SERIAL, target));
            var second = pool.submit(() -> runner.execute(SERIAL, target));
            var a = first.get(5, TimeUnit.SECONDS);
            var b = second.get(5, TimeUnit.SECONDS);
            assertNotEquals(a.run(), b.run());
            assertEquals(Set.of(PASS, FAIL), Set.of(a.invariantResult().status(), b.invariantResult().status()));
            for (var result : List.of(a, b)) {
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
    }

    @Test
    void interruptedSubmissionStopsAndJoinsSibling() {
        var target = new Target(Mode.INTERRUPT);
        assertThrows(InterruptedException.class, () -> runner.execute(RACE, target));
        assertEquals(0, target.siblingStopped.getCount());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION",
            "TASK_OBSERVATION", "EVIDENCE_COLLECTION", "CONCURRENT_SUBMISSION"})
    void checksOperationalCapabilitiesBeforeSubmitting(Capability missing) throws Exception {
        var target = new Target(Mode.CACHED);
        target.support.remove(missing);
        assertEquals(UNSUPPORTED, runner.execute(RACE, target).invariantResult().status());
        assertTrue(target.counts.isEmpty());
        if (missing == CONCURRENT_SUBMISSION) {
            assertEquals(PASS, runner.execute(SERIAL, target).invariantResult().status());
        }
    }

    @Test
    void validatesConfigurationAndCorrelation() {
        assertThrows(IllegalArgumentException.class, () -> DuplicateTaskSubmissionScenario.create(TASK, 1, TIMEOUT));
        assertThrows(IllegalArgumentException.class, () -> DuplicateTaskSubmissionScenario.concurrent(TASK, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> new TaskExecution(UUID.randomUUID(), " "));
        assertThrows(NullPointerException.class, () -> new SubmissionResult(null, accepted()));
        var run = ScenarioRun.start(SERIAL.scenarioId());
        assertThrows(NullPointerException.class, () -> new LegacyTarget().submitTask(run, TASK, null));
        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.create(run, TASK_EXECUTION_OBSERVED,
                Instant.EPOCH, Optional.of(TASK), Optional.empty(), "Missing identity"));
    }

    private enum Mode {
        CACHED, REJECT, RECLAIM, TWO_EXECUTIONS, REVOKED_ACTIVE, OVERWRITE, REGRESSION,
        MISSING_RESULT, UNKNOWN_RESULT, MISSING_ID, WRONG_CALL, NO_FINAL, NO_GRANT, UNCONFIRMED_GRANTS,
        ALL_REJECTED, REPEAT, COLLISION, COLLISION_AND_DUPLICATE, OVERLAP, OVERLAP_TWO, SHARED, INTERRUPT,
        TERMINAL, COMPLETED_THEN_RUNNING
    }

    private static OperationResult accepted() {
        return new OperationResult(ACCEPTED, Optional.empty());
    }

    private static TaskSnapshot running(Claim claim) {
        return new TaskSnapshot(TASK, RUNNING, Optional.of(claim), Map.of(), Optional.empty());
    }

    private static class LegacyTarget implements SystemAdapter {
        final EnumSet<Capability> support = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION,
                TASK_OBSERVATION, EVIDENCE_COLLECTION, CONCURRENT_SUBMISSION);
        final AtomicInteger calls = new AtomicInteger();
        final EventRecorder history = new EventRecorder();

        public AdapterCapabilities capabilities() { return new AdapterCapabilities(support); }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            calls.incrementAndGet();
            return accepted();
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            return Optional.of(A);
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) { return running(A); }

        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) { return history.events(); }
    }

    private static class Target extends LegacyTarget {
        final Mode mode;
        final Map<ScenarioRun, AtomicInteger> counts = new ConcurrentHashMap<>();
        final CountDownLatch ready = new CountDownLatch(2);
        final CountDownLatch siblingStarted = new CountDownLatch(1);
        final CountDownLatch siblingStopped = new CountDownLatch(1);
        final UUID disputed = UUID.randomUUID();
        volatile ScenarioRun duplicateRun;

        Target(Mode mode) { this.mode = mode; }

        @Override
        public OperationResult submitTask(ScenarioRun run, TaskHandle task, UUID id) throws InterruptedException {
            assertSame(TASK, task);
            int n = counts.computeIfAbsent(run, ignored -> new AtomicInteger()).incrementAndGet();
            if (mode == Mode.OVERLAP || mode == Mode.OVERLAP_TWO || mode == Mode.INTERRUPT
                    || (mode == Mode.SHARED && n == 1)) {
                if (mode == Mode.SHARED && calls.incrementAndGet() == 1) duplicateRun = run;
                ready.countDown();
                assertTrue(ready.await(3, TimeUnit.SECONDS));
            }
            if (mode == Mode.INTERRUPT) {
                if (n == 1) {
                    assertTrue(siblingStarted.await(3, TimeUnit.SECONDS));
                    throw new InterruptedException("submission interrupted");
                }
                try {
                    siblingStarted.countDown();
                    if (!new CountDownLatch(1).await(3, TimeUnit.SECONDS)) fail("Sibling was not interrupted");
                } finally {
                    siblingStopped.countDown();
                }
            }
            if (mode == Mode.ALL_REJECTED || (mode == Mode.REJECT && n > 1)) {
                return new OperationResult(REJECTED, Optional.empty());
            }
            boolean duplicate = mode == Mode.TWO_EXECUTIONS || mode == Mode.COLLISION_AND_DUPLICATE
                    || mode == Mode.OVERLAP_TWO || run.equals(duplicateRun);
            if (n == 1 || mode != Mode.MISSING_ID) {
                UUID reference = n > 1 && mode == Mode.WRONG_CALL ? UUID.randomUUID() : id;
                var event = ReliabilityEvent.submission(run, task, Instant.EPOCH,
                        new TaskExecution(reference, n > 1 && duplicate ? "two" : "one"));
                history.record(event);
                if (mode == Mode.REPEAT) history.record(event);
            }
            if (mode == Mode.COLLISION || mode == Mode.COLLISION_AND_DUPLICATE) {
                history.record(new ReliabilityEvent(disputed, run.scenarioId(), TASK_EXECUTION_OBSERVED,
                        Instant.EPOCH, Optional.of(task), Optional.empty(), "Disputed", Optional.empty(),
                        Optional.empty(), Optional.empty(), Optional.of(run.executionId()),
                        Optional.of(new TaskExecution(id, "disputed-" + n))));
            }
            if (n > 1 && (mode == Mode.RECLAIM || mode == Mode.REVOKED_ACTIVE)) {
                history.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                        Optional.of(task), Optional.of(A), "Released"));
            }
            if (n == 2 && mode == Mode.COMPLETED_THEN_RUNNING) {
                history.record(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                        Optional.of(task), Optional.of(A), "Terminal transition"));
            }
            if (n > 1 && mode == Mode.MISSING_RESULT) return null;
            if (n > 1 && mode == Mode.UNKNOWN_RESULT) return new OperationResult(INDETERMINATE, Optional.empty());
            return accepted();
        }

        @Override
        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            if (mode == Mode.NO_GRANT || (counts.get(run).get() > 1
                    && (mode == Mode.TERMINAL || mode == Mode.OVERWRITE))) return Optional.empty();
            boolean replacement = mode == Mode.RECLAIM || mode == Mode.REVOKED_ACTIVE || mode == Mode.UNCONFIRMED_GRANTS;
            return Optional.of(counts.get(run).get() > 1 && replacement ? B : A);
        }

        @Override
        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            int n = counts.get(run).get();
            if (n > 1 && mode == Mode.NO_FINAL) return null;
            if (mode == Mode.TERMINAL) {
                return new TaskSnapshot(task, SUCCEEDED, Optional.empty(), Map.of("result", "ok"), Optional.empty());
            }
            if (mode == Mode.OVERWRITE || (mode == Mode.REGRESSION && n == 1)) {
                return new TaskSnapshot(task, SUCCEEDED, Optional.empty(), Map.of("result", "v" + n), Optional.empty());
            }
            return running(mode == Mode.RECLAIM && n > 1 ? B : A);
        }
    }
}
