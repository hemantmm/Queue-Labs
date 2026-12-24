package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.TaskState.*;
import static org.junit.jupiter.api.Assertions.*;

class DuplicateCompletionScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim OWNER = new Claim(TASK, "grant", "worker", 0);
    private static final TaskSnapshot INITIAL = new TaskSnapshot(TASK, RUNNING, Optional.of(OWNER),
            Map.of(), Optional.empty());
    private static final TaskSnapshot OTHER = new TaskSnapshot(TASK, SUCCEEDED, Optional.empty(),
            Map.of("result", "other"), Optional.empty());
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final Scenario SERIAL = DuplicateCompletionScenario.create(TASK, TIMEOUT);
    private static final Scenario RACE = DuplicateCompletionScenario.concurrent(TASK, TIMEOUT);
    private final ScenarioExecution runner = new DefaultScenarioExecution();

    private enum Mode {
        NORMAL, CACHED, DUPLICATES, SECOND_COMPLETION, OTHER_GRANT_COMPLETION, CONTRADICTORY, WRONG_PAYLOAD, WRONG_GRANT,
        MISSING_RECEIPT, MISSING_OUTCOME, MISSING_FINAL, MISSING_TRANSITION, ACCEPT_CONFLICT,
        OVERWRITE, REGRESSION, CORRUPT_REPLAY, STALE, STALE_OVERWRITE, PARALLEL, PARALLEL_CORRUPT,
        INTERRUPT, THROW, SHARED, WRONG_COMPLETER, WRONG_RESULT, PARALLEL_CONFLICT
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void repeatsOneRequestAfterCompletionThenChallengesIt(int count) throws InterruptedException {
        var target = new Target(Mode.NORMAL);
        var result = runner.execute(DuplicateCompletionScenario.create(TASK, count, TIMEOUT), target);
        assertEquals("INV-005", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        var calls = target.runs.get(result.run()).calls;
        assertEquals(count + 1, calls.size());
        var original = calls.getFirst();
        for (var call : calls.subList(0, count)) {
            assertSame(original, call);
        }
        assertNotEquals(original.requestId(), calls.getLast().requestId());
        assertEquals(SUCCEEDED, original.proposedResult().state());
        assertEquals(FAILED, calls.getLast().proposedResult().state());
        var types = new ArrayList<>(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED, COMPLETION_SUBMITTED,
                COMPLETION_RECEIVED, COMPLETION_ACCEPTED, TASK_COMPLETED, TASK_SNAPSHOT_OBSERVED));
        for (int i = 0; i < count; i++) {
            types.addAll(List.of(COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_REJECTED,
                    TASK_SNAPSHOT_OBSERVED));
        }
        assertEquals(types, result.events().stream().map(ReliabilityEvent::type).toList());
        assertEquals(original.proposedResult(), result.events().getLast().taskSnapshot().orElseThrow());
        assertEquals(result.events().stream().map(ReliabilityEvent::eventId).toList(),
                result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"CACHED", "DUPLICATES"})
    void cachedAcceptanceAndRepeatedObservationsPreserveOneTransition(Mode mode) throws InterruptedException {
        var result = runner.execute(SERIAL, new Target(mode));
        assertEquals(PASS, result.invariantResult().status());
        assertEquals(1, result.events().stream().filter(e -> e.type() == TASK_COMPLETED).count());
        assertEquals(3, result.events().stream().filter(e -> e.type() == COMPLETION_RECEIVED).count());
    }

    @Test
    void distinctTerminalTransitionsForOneGrantFailEvenWithIdenticalSnapshots() throws InterruptedException {
        var result = runner.execute(SERIAL, new Target(Mode.SECOND_COMPLETION));
        var transitions = result.events().stream().filter(e -> e.type() == TASK_COMPLETED).toList();
        assertEquals(2, transitions.size());
        var first = transitions.getFirst();
        var second = transitions.getLast();
        assertNotEquals(first.eventId(), second.eventId());
        assertEquals(OWNER, first.claim().orElseThrow());
        assertEquals(OWNER, second.claim().orElseThrow());
        assertEquals(first.taskSnapshot().orElseThrow(), second.taskSnapshot().orElseThrow());
        assertEquals(FAIL, result.invariantResult().status());
        assertEquals(List.of(first.eventId(), second.eventId()), result.invariantResult().evidenceEventIds());
    }

    @Test
    void repeatedIdenticalSnapshotsDoNotCountAsTerminalTransitions() throws InterruptedException {
        var result = runner.execute(SERIAL, new Target(Mode.NORMAL));
        var reads = result.events().stream().filter(e -> e.type() == TASK_SNAPSHOT_OBSERVED).toList();
        assertEquals(3, reads.stream().map(ReliabilityEvent::eventId).distinct().count());
        assertEquals(1, reads.stream().map(e -> e.taskSnapshot().orElseThrow()).distinct().count());
        assertEquals(1, result.events().stream().filter(e -> e.type() == TASK_COMPLETED).count());
        assertEquals(PASS, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"OTHER_GRANT_COMPLETION", "CONTRADICTORY", "WRONG_PAYLOAD",
            "WRONG_GRANT", "MISSING_RECEIPT", "MISSING_OUTCOME", "MISSING_FINAL", "MISSING_TRANSITION",
            "WRONG_COMPLETER", "STALE"})
    void incompleteOrAmbiguousEvidenceCannotPass(Mode mode) throws InterruptedException {
        assertEquals(INCONCLUSIVE, runner.execute(SERIAL, new Target(mode)).invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"ACCEPT_CONFLICT", "OVERWRITE", "REGRESSION", "CORRUPT_REPLAY",
            "WRONG_RESULT"})
    void detectsContradictionsEvenWhenTheFinalReadLooksValidOrTheRequestWasRejected(Mode mode)
            throws InterruptedException {
        assertEquals(FAIL, runner.execute(SERIAL, new Target(mode)).invariantResult().status());
    }

    @Test
    void staleReplayOverwritesANewerOwnersResultDespiteRejection() throws InterruptedException {
        var result = runner.execute(SERIAL, new Target(Mode.STALE_OVERWRITE));
        assertEquals(FAIL, result.invariantResult().status());
        assertTrue(result.invariantResult().explanation().contains("stale"));
        assertEquals(OTHER, result.events().stream().filter(e -> e.type() == TASK_COMPLETED)
                .findFirst().orElseThrow().taskSnapshot().orElseThrow());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION",
            "COMPLETION_SUBMISSION", "TASK_OBSERVATION", "EVIDENCE_COLLECTION", "CONCURRENT_COMPLETION"})
    void missingOperationsSkipTheExperiment(Capability missing) throws InterruptedException {
        var target = new Target(Mode.NORMAL);
        target.operations.remove(missing);
        var scenario = missing == CONCURRENT_COMPLETION ? RACE : SERIAL;
        assertEquals(UNSUPPORTED, runner.execute(scenario, target).invariantResult().status());
        assertTrue(target.runs.isEmpty());
    }

    @Test
    void requiresMultipleDeliveriesAndPositiveTimeout() {
        assertThrows(IllegalArgumentException.class, () -> DuplicateCompletionScenario.create(TASK, 1, TIMEOUT));
        assertThrows(IllegalArgumentException.class, () -> DuplicateCompletionScenario.create(TASK, Duration.ZERO));
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"PARALLEL", "PARALLEL_CORRUPT", "PARALLEL_CONFLICT"})
    void overlappingIdenticalRequestsCanProveCorruptionButCannotIdentifyIndividualResponses(Mode mode)
            throws InterruptedException {
        var target = new Target(mode);
        var result = runner.execute(RACE, target);
        assertEquals(mode == Mode.PARALLEL ? INCONCLUSIVE : FAIL, result.invariantResult().status());
        assertEquals(List.of(COMPLETION_SUBMITTED, COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_RECEIVED),
                result.events().subList(2, 6).stream().map(ReliabilityEvent::type).toList());
        var calls = target.runs.get(result.run()).calls;
        assertSame(calls.getFirst(), calls.get(1));
        assertEquals(0, target.active.get());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"INTERRUPT", "THROW"})
    void propagatesFailureAndJoinsTheCancelledSibling(Mode mode) {
        var target = new Target(mode);
        var error = assertThrows(Exception.class, () -> runner.execute(RACE, target));
        assertEquals(mode == Mode.INTERRUPT ? InterruptedException.class : IllegalStateException.class,
                error.getClass());
        assertEquals(0, target.active.get());
        assertEquals(2, target.started.get());
        assertTrue(target.cancelled);
    }

    @Test
    void simultaneousRunsReuseTaskAndGrantWithoutSharingEvidence() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var a = pool.submit(() -> runner.execute(SERIAL, target));
            var b = pool.submit(() -> runner.execute(SERIAL, target));
            var left = a.get(10, TimeUnit.SECONDS);
            var right = b.get(10, TimeUnit.SECONDS);
            assertNotEquals(left.run(), right.run());
            for (var result : List.of(left, right)) {
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
                assertEquals(target.broken.get().equals(result.run()) ? FAIL : PASS, result.invariantResult().status());
            }
        }
    }

    private static final class State {
        private final List<CompletionRequest> calls = new ArrayList<>();
        private TaskSnapshot stored = INITIAL;
    }

    private static final class Target implements SystemAdapter {
        private final Mode mode;
        private final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION,
                TASK_OBSERVATION, COMPLETION_SUBMISSION, EVIDENCE_COLLECTION);
        private final Map<ScenarioRun, State> runs = new ConcurrentHashMap<>();
        private final EventRecorder history = new EventRecorder();
        private final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        private final CountDownLatch both = new CountDownLatch(2);
        private final AtomicInteger started = new AtomicInteger();
        private final AtomicInteger active = new AtomicInteger();
        private volatile boolean cancelled;

        Target(Mode mode) {
            this.mode = mode;
            if (mode == Mode.PARALLEL || mode == Mode.PARALLEL_CORRUPT || mode == Mode.PARALLEL_CONFLICT
                    || mode == Mode.INTERRUPT || mode == Mode.THROW) {
                operations.add(CONCURRENT_COMPLETION);
            }
        }

        public AdapterCapabilities capabilities() {
            return new AdapterCapabilities(operations);
        }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            runs.put(run, new State());
            if (mode == Mode.SHARED) {
                broken.compareAndSet(null, run);
            }
            return new OperationResult(OperationResult.Outcome.ACCEPTED, Optional.empty());
        }

        public Optional<Claim> awaitClaim(ScenarioRun run, TaskHandle task, Duration timeout) {
            return Optional.of(OWNER);
        }

        public TaskSnapshot observeTask(ScenarioRun run, TaskHandle task) {
            var state = runs.get(run);
            return mode == Mode.MISSING_FINAL && state.calls.size() == 3 ? null : state.stored;
        }

        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            return history.events(); // Deliberately include other runs and previously read observations.
        }

        private void record(ReliabilityEvent event) {
            history.record(event);
            if (mode == Mode.DUPLICATES) {
                history.record(event);
            }
        }

        private void meet() throws InterruptedException {
            both.countDown();
            assertTrue(both.await(5, TimeUnit.SECONDS));
        }

        public void submitCompletion(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout)
                throws InterruptedException {
            assertEquals(OWNER, claim);
            assertEquals(TIMEOUT, timeout);
            var state = runs.get(run);
            int index = started.getAndIncrement();
            active.incrementAndGet();
            try {
                if (mode == Mode.INTERRUPT || mode == Mode.THROW) {
                    if (index == 0) {
                        meet();
                        if (mode == Mode.INTERRUPT) {
                            throw new InterruptedException("delivery interrupted");
                        }
                        throw new IllegalStateException("adapter failed");
                    }
                    try {
                        meet();
                        new CountDownLatch(1).await(5, TimeUnit.SECONDS);
                        fail("sibling was not cancelled");
                    } catch (InterruptedException interrupted) {
                        cancelled = true;
                        throw interrupted;
                    }
                }
                if (mode == Mode.SHARED && state.calls.isEmpty()) {
                    meet();
                }
                boolean parallel = operations.contains(CONCURRENT_COMPLETION) && index < 2;
                if (parallel) {
                    stage(run, COMPLETION_RECEIVED, request, INITIAL);
                    meet();
                }
                synchronized (state) {
                    handle(run, state, request, parallel);
                }
            } finally {
                active.decrementAndGet();
            }
        }

        private void handle(ScenarioRun run, State state, CompletionRequest request, boolean received) {
            boolean first = state.calls.isEmpty();
            boolean replay = !first && request.equals(state.calls.getFirst());
            state.calls.add(request);
            boolean stale = mode == Mode.STALE || mode == Mode.STALE_OVERWRITE;
            if (first && stale) {
                var replacement = new Claim(TASK, "new-grant", OWNER.workerId(), OWNER.attempt());
                record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH, Optional.of(TASK),
                        Optional.of(OWNER), "Expired"));
                record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH, Optional.of(TASK),
                        Optional.of(replacement), "Reacquired"));
                state.stored = OTHER;
                completed(run, replacement, state.stored);
            }
            if (!received && !(replay && mode == Mode.MISSING_RECEIPT)) {
                stage(run, COMPLETION_RECEIVED, request, state.stored);
            }
            boolean accepted = first && !stale;
            if (accepted) {
                state.stored = mode == Mode.WRONG_RESULT ? OTHER : request.proposedResult();
            } else if (replay) {
                switch (mode) {
                    case CACHED -> accepted = true;
                    case STALE_OVERWRITE -> state.stored = request.proposedResult();
                    case CORRUPT_REPLAY, PARALLEL_CORRUPT -> state.stored = OTHER;
                    case SECOND_COMPLETION -> completed(run, OWNER, state.stored);
                    case OTHER_GRANT_COMPLETION -> completed(run,
                            new Claim(TASK, "other", OWNER.workerId(), OWNER.attempt()), state.stored);
                    case REGRESSION -> record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.EPOCH,
                            Optional.of(TASK), Optional.empty(), "Reopened", INITIAL));
                    case CONTRADICTORY -> stage(run, COMPLETION_ACCEPTED, request, state.stored);
                    case WRONG_PAYLOAD -> request = new CompletionRequest(request.requestId(), OTHER);
                    case MISSING_OUTCOME -> { return; }
                    default -> { }
                }
            } else if (!first) {
                accepted = mode == Mode.ACCEPT_CONFLICT || mode == Mode.PARALLEL_CONFLICT;
                if (mode == Mode.OVERWRITE || run.equals(broken.get())) {
                    state.stored = request.proposedResult();
                }
            }
            stage(run, accepted ? COMPLETION_ACCEPTED : COMPLETION_REJECTED, request, state.stored);
            if (first && !stale && mode != Mode.MISSING_TRANSITION) {
                var completer = mode == Mode.WRONG_COMPLETER ? new Claim(TASK, "other", "worker", 0) : OWNER;
                completed(run, completer, state.stored);
            }
        }

        private void completed(ScenarioRun run, Claim claim, TaskSnapshot stored) {
            record(ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH, Optional.of(TASK),
                    Optional.of(claim), "Completed", stored));
        }

        private void stage(ScenarioRun run, EventType type, CompletionRequest request, TaskSnapshot snapshot) {
            var grant = mode == Mode.WRONG_GRANT && type == COMPLETION_REJECTED
                    ? new Claim(TASK, "different", OWNER.workerId(), OWNER.attempt()) : OWNER;
            record(ReliabilityEvent.completion(run, type, Instant.EPOCH, grant, request,
                    Optional.of(snapshot), type.name()));
        }
    }
}
