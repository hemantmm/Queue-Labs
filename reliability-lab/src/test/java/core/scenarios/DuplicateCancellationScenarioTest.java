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
import java.util.UUID;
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

class DuplicateCancellationScenarioTest {
    private static final TaskHandle TASK = new TaskHandle("shared");
    private static final Claim OWNER = new Claim(TASK, "grant", "worker", 0);
    private static final Claim OTHER = new Claim(TASK, "replacement", OWNER.workerId(), OWNER.attempt());
    private static final TaskSnapshot INITIAL = new TaskSnapshot(TASK, RUNNING, Optional.of(OWNER),
            Map.of(), Optional.empty());
    private static final TaskSnapshot CANCEL = new TaskSnapshot(TASK, CANCELLED, Optional.empty(),
            Map.of(), Optional.empty());
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final Scenario SERIAL = DuplicateCancellationScenario.create(TASK, TIMEOUT);
    private static final Scenario RACE = DuplicateCancellationScenario.concurrent(TASK, TIMEOUT);
    private final ScenarioExecution runner = new DefaultScenarioExecution();

    private enum Mode {
        NORMAL, CACHED, COPY, TWICE, ACCEPT_CONFLICT, OVERWRITE, CHANGED_OUTPUT, REGRESSION,
        NO_FIRST_RECEIPT, NO_FIRST_DECISION, NO_RECEIPT, NO_DECISION, NO_TRANSITION, NO_REPLAY_READ,
        NO_FINAL, NO_CONFLICT_RECEIPT, NO_CONFLICT_DECISION, COPIED_EVIDENCE,
        WRONG_ID, WRONG_GRANT, OTHER_ACTIVE, STALE, STALE_OVERWRITE, AMBIGUOUS,
        PARALLEL, PARALLEL_TWICE, SHARED, INTERRUPT, AMBIGUOUS_FIRST_DECISION
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 5})
    void replaysOneCancellationThenChallengesItWithANewWorkerRequest(int count) throws InterruptedException {
        var target = new Target(Mode.NORMAL);
        var result = runner.execute(DuplicateCancellationScenario.create(TASK, count, TIMEOUT), target);
        assertEquals("INV-005", result.invariantResult().invariant().invariantId());
        assertEquals(PASS, result.invariantResult().status());
        var state = target.runs.get(result.run());
        assertEquals(count, state.calls.size());
        var original = state.calls.getFirst();
        state.calls.forEach(call -> assertSame(original, call));
        assertNotEquals(original.requestId(), state.challenge.requestId());
        assertEquals(SUCCEEDED, state.challenge.proposedResult().state());
        var expected = new ArrayList<>(List.of(TASK_SUBMITTED, CLAIM_ACQUIRED, COMPLETION_SUBMITTED,
                COMPLETION_RECEIVED, TASK_COMPLETED, COMPLETION_ACCEPTED, TASK_SNAPSHOT_OBSERVED));
        for (int i = 0; i < count; i++) {
            expected.addAll(List.of(COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_REJECTED,
                    TASK_SNAPSHOT_OBSERVED));
        }
        assertEquals(expected, result.events().stream().map(ReliabilityEvent::type).toList());
        assertEquals(CANCEL, result.events().getLast().taskSnapshot().orElseThrow());
        assertEquals(result.events().stream().map(ReliabilityEvent::eventId).toList(),
                result.invariantResult().evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"CACHED", "COPY"})
    void cachedAcceptanceAndRepeatedObservationsPreserveOneTransition(Mode mode) throws InterruptedException {
        var target = new Target(mode);
        var result = runner.execute(SERIAL, target);
        assertEquals(PASS, result.invariantResult().status());
        var events = result.events();
        assertEquals(mode == Mode.CACHED ? 2 : 1, events.stream().filter(e -> e.type() == COMPLETION_ACCEPTED).count());
        assertEquals(1, events.stream().filter(e -> e.type() == TASK_COMPLETED).count());
        var reads = events.stream().filter(e -> e.type() == TASK_SNAPSHOT_OBSERVED).toList();
        assertEquals(3, reads.stream().map(ReliabilityEvent::eventId).distinct().count());
        assertTrue(reads.stream().allMatch(e -> e.taskSnapshot().orElseThrow().equals(CANCEL)));
        if (mode == Mode.COPY) {
            var copies = target.history.events().stream().filter(e -> e.type() == TASK_COMPLETED).toList();
            assertEquals(2, copies.size());
            assertEquals(copies.getFirst().eventId(), copies.getLast().eventId());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"TWICE", "PARALLEL_TWICE"})
    void twoTransitionIdsForOneGrantProveFailureEvenWithIdenticalData(Mode mode) throws InterruptedException {
        var result = runner.execute(mode == Mode.TWICE ? SERIAL : RACE, new Target(mode));
        var transitions = result.events().stream().filter(e -> e.type() == TASK_COMPLETED).toList();
        assertEquals(2, transitions.size());
        assertNotEquals(transitions.getFirst().eventId(), transitions.getLast().eventId());
        for (var event : transitions) {
            assertEquals(OWNER, event.claim().orElseThrow());
            assertEquals(CANCEL, event.taskSnapshot().orElseThrow());
        }
        assertEquals(FAIL, result.invariantResult().status());
        assertEquals(transitions.stream().map(ReliabilityEvent::eventId).toList(),
                result.invariantResult().evidenceEventIds());
    }

    @Test
    void acceptingTheWorkerCompletionFailsEvenIfCancellationRemainsStored() throws InterruptedException {
        var result = runner.execute(SERIAL, new Target(Mode.ACCEPT_CONFLICT));
        assertEquals(CANCEL, result.events().getLast().taskSnapshot().orElseThrow());
        assertEquals(FAIL, result.invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NORMAL", "TWICE", "STALE_OVERWRITE"})
    void collisionExcludesOnlyTheDisputedIdAndPreservesIndependentViolations(Mode mode)
            throws InterruptedException {
        var target = new Target(mode);
        target.collisionId = UUID.randomUUID();
        var result = runner.execute(SERIAL, target);
        var events = result.events();
        var verdict = result.invariantResult();
        assertEquals(mode == Mode.NORMAL ? INCONCLUSIVE : FAIL, verdict.status());
        assertTrue(events.stream().noneMatch(e -> e.eventId().equals(target.collisionId)));
        assertFalse(verdict.evidenceEventIds().contains(target.collisionId));
        assertEquals(1, events.stream().filter(e -> e.type() == EVENT_ID_COLLISION).count());
        assertEquals(3, events.stream().filter(e -> e.type() == COMPLETION_RECEIVED).count());
        if (mode == Mode.TWICE) {
            var transitions = events.stream().filter(e -> e.type() == TASK_COMPLETED)
                    .map(ReliabilityEvent::eventId).toList();
            assertEquals(2, transitions.size());
            assertEquals(transitions, verdict.evidenceEventIds());
        }
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_FIRST_DECISION", "AMBIGUOUS_FIRST_DECISION"})
    void acceptedSuccessConflictsWithConfirmedCancellationEvenWithoutAClearDecision(Mode mode)
            throws InterruptedException {
        var target = new Target(mode);
        target.acceptConflict = true;
        var result = runner.execute(SERIAL, target);
        var transition = result.events().stream().filter(e -> e.type() == TASK_COMPLETED).findFirst().orElseThrow();
        var acceptance = result.events().stream().filter(e -> e.type() == COMPLETION_ACCEPTED)
                .filter(e -> e.completionRequest().orElseThrow().proposedResult().state() == SUCCEEDED)
                .findFirst().orElseThrow();
        assertEquals(CANCEL, transition.taskSnapshot().orElseThrow());
        assertEquals(transition.claim(), acceptance.claim());
        assertEquals(CANCEL, result.events().getLast().taskSnapshot().orElseThrow());
        assertEquals(FAIL, result.invariantResult().status());
        assertTrue(result.invariantResult().evidenceEventIds().containsAll(
                List.of(transition.eventId(), acceptance.eventId())));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void separateStateReadRequiresATransitionFromTheOriginalGrant(boolean sameGrant) throws InterruptedException {
        var target = new Target(Mode.NO_FIRST_DECISION);
        target.transitionClaim = sameGrant ? OWNER : OTHER;
        target.separateRead = true;
        target.acceptConflict = true;
        var result = runner.execute(SERIAL, target);
        assertTrue(result.events().stream().filter(e -> e.type() == TASK_COMPLETED)
                .findFirst().orElseThrow().taskSnapshot().isEmpty());
        assertEquals(sameGrant ? FAIL : INCONCLUSIVE, result.invariantResult().status());
    }

    @Test
    void cancellationByAnotherGrantCannotEstablishConflictingAcceptance() throws InterruptedException {
        var target = new Target(Mode.NO_FIRST_DECISION);
        target.transitionClaim = OTHER;
        target.acceptConflict = true;
        assertEquals(INCONCLUSIVE, runner.execute(SERIAL, target).invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"OVERWRITE", "CHANGED_OUTPUT", "REGRESSION", "STALE_OVERWRITE"})
    void detectsStoredMutationsDespiteReportedRejection(Mode mode) throws InterruptedException {
        assertEquals(FAIL, runner.execute(SERIAL, new Target(mode)).invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Mode.class, names = {"NO_FIRST_RECEIPT", "NO_FIRST_DECISION",
            "NO_RECEIPT", "NO_DECISION", "NO_TRANSITION", "NO_REPLAY_READ",
            "NO_FINAL", "NO_CONFLICT_RECEIPT", "NO_CONFLICT_DECISION", "COPIED_EVIDENCE",
            "WRONG_ID", "WRONG_GRANT", "OTHER_ACTIVE", "STALE", "AMBIGUOUS"})
    void requiresCorrelatedEvidenceForEachDelivery(Mode mode) throws InterruptedException {
        assertEquals(INCONCLUSIVE, runner.execute(SERIAL, new Target(mode)).invariantResult().status());
    }

    @ParameterizedTest
    @EnumSource(value = Capability.class, names = {"TASK_SUBMISSION", "CLAIM_OBSERVATION", "TASK_OBSERVATION",
            "CANCELLATION_SUBMISSION", "COMPLETION_SUBMISSION", "EVIDENCE_COLLECTION", "CONCURRENT_COMPLETION"})
    void missingCapabilitySkipsSubmission(Capability missing) throws InterruptedException {
        var target = new Target(missing == CONCURRENT_COMPLETION ? Mode.PARALLEL : Mode.NORMAL);
        target.operations.remove(missing);
        var result = runner.execute(missing == CONCURRENT_COMPLETION ? RACE : SERIAL, target);
        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(target.runs.isEmpty());
        assertTrue(result.events().isEmpty());
    }

    @Test
    void validatesDeliveryCountAndTimeout() {
        assertThrows(IllegalArgumentException.class, () -> DuplicateCancellationScenario.create(TASK, 1, TIMEOUT));
        assertThrows(IllegalArgumentException.class, () -> DuplicateCancellationScenario.concurrent(TASK, Duration.ZERO));
    }

    @Test
    void overlappingCopiesCannotProveIndividualDecisions() throws InterruptedException {
        var target = new Target(Mode.PARALLEL);
        var result = runner.execute(RACE, target);
        var calls = target.runs.get(result.run()).calls;
        assertEquals(2, calls.size());
        assertSame(calls.getFirst(), calls.getLast());
        assertEquals(List.of(COMPLETION_SUBMITTED, COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_RECEIVED),
                result.events().subList(2, 6).stream().map(ReliabilityEvent::type).toList());
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
    }

    @Test
    void overlappingRunsReuseTheTaskAndGrantWithoutSharingEvidence() throws Exception {
        var target = new Target(Mode.SHARED);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var a = pool.submit(() -> runner.execute(SERIAL, target));
            var b = pool.submit(() -> runner.execute(SERIAL, target));
            var left = a.get(10, TimeUnit.SECONDS);
            var right = b.get(10, TimeUnit.SECONDS);
            assertNotEquals(left.run(), right.run());
            assertNotEquals(target.runs.get(left.run()).calls.getFirst().requestId(),
                    target.runs.get(right.run()).calls.getFirst().requestId());
            for (var result : List.of(left, right)) {
                assertEquals(result.run().equals(target.broken.get()) ? FAIL : PASS, result.invariantResult().status());
                assertTrue(result.events().stream().allMatch(e -> e.belongsTo(result.run())));
            }
        }
    }

    @Test
    void interruptionJoinsTheBlockedSiblingAndSkipsTheChallenge() {
        var target = new Target(Mode.INTERRUPT);
        assertSame(target.interruption, assertThrows(InterruptedException.class, () -> runner.execute(RACE, target)));
        assertEquals(2, target.started.get());
        assertTrue(target.stopped);
        assertNull(target.runs.values().iterator().next().challenge);
    }

    private static final class State {
        final List<CompletionRequest> calls = new ArrayList<>();
        CompletionRequest challenge;
        TaskSnapshot stored = INITIAL;
    }

    private static final class Target implements SystemAdapter {
        final Mode mode;
        final EnumSet<Capability> operations = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                COMPLETION_SUBMISSION, CANCELLATION_SUBMISSION, EVIDENCE_COLLECTION);
        final Map<ScenarioRun, State> runs = new ConcurrentHashMap<>();
        final EventRecorder history = new EventRecorder();
        final AtomicReference<ScenarioRun> broken = new AtomicReference<>();
        final CountDownLatch both = new CountDownLatch(2);
        final AtomicInteger started = new AtomicInteger();
        final InterruptedException interruption = new InterruptedException("Cancelled delivery");
        volatile boolean stopped;
        UUID collisionId;
        Claim transitionClaim = OWNER;
        boolean separateRead;
        boolean acceptConflict;

        Target(Mode mode) {
            this.mode = mode;
            acceptConflict = mode == Mode.ACCEPT_CONFLICT;
            if (mode == Mode.PARALLEL || mode == Mode.PARALLEL_TWICE || mode == Mode.INTERRUPT) {
                operations.add(CONCURRENT_COMPLETION);
            }
        }

        public AdapterCapabilities capabilities() {
            return new AdapterCapabilities(operations);
        }

        public OperationResult submitTask(ScenarioRun run, TaskHandle task) {
            assertEquals(TASK, task);
            assertNull(runs.putIfAbsent(run, new State()));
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
            if ((mode == Mode.NO_FINAL && state.challenge != null)
                    || (mode == Mode.NO_REPLAY_READ && state.calls.size() == 2 && state.challenge == null)) {
                return null;
            }
            return state.stored;
        }

        public List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
            return history.events(); // Include previous observations and deliberately mix concurrent runs.
        }

        public void submitCancellation(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout)
                throws InterruptedException {
            assertEquals(OWNER, claim);
            assertEquals(CANCEL, request.proposedResult());
            assertEquals(TIMEOUT, timeout);
            var state = runs.get(run);
            if (mode == Mode.INTERRUPT) {
                interruptOrBlock();
                return;
            }
            boolean parallel = mode == Mode.PARALLEL || mode == Mode.PARALLEL_TWICE;
            if (parallel) {
                stage(run, COMPLETION_RECEIVED, claim, request, INITIAL);
                meet();
            } else if (mode == Mode.SHARED && state.calls.isEmpty()) {
                meet();
            }
            synchronized (state) {
                boolean first = state.calls.isEmpty();
                state.calls.add(request);
                if (collisionId != null) {
                    // Reuse the initial RUNNING observation ID for terminal data on a later read.
                    history.record(new ReliabilityEvent(collisionId, run.scenarioId(), TASK_SNAPSHOT_OBSERVED,
                            Instant.EPOCH, Optional.of(TASK), Optional.empty(), "Stored task",
                            Optional.of(state.stored), Optional.empty(), Optional.empty(), Optional.of(run.executionId())));
                }
                if (!first && mode == Mode.COPIED_EVIDENCE) {
                    // A second read of the first receipt and decision cannot establish a new delivery.
                    history.eventsForRun(run).forEach(history::record);
                    return;
                }
                boolean stale = mode == Mode.STALE || mode == Mode.STALE_OVERWRITE;
                if (first && stale) {
                    history.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.EPOCH,
                            Optional.of(TASK), Optional.of(OWNER), "Expired"));
                    history.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.EPOCH,
                            Optional.of(TASK), Optional.of(OTHER), "Reacquired"));
                    state.stored = new TaskSnapshot(TASK, SUCCEEDED, Optional.empty(),
                            Map.of("result", "replacement"), Optional.empty());
                    completed(run, OTHER, state.stored);
                }
                boolean missingReceipt = first ? mode == Mode.NO_FIRST_RECEIPT : mode == Mode.NO_RECEIPT;
                if (!parallel && !missingReceipt) {
                    var before = first && mode == Mode.OTHER_ACTIVE
                            ? new TaskSnapshot(TASK, RUNNING, Optional.of(OTHER), Map.of(), Optional.empty())
                            : state.stored;
                    stage(run, COMPLETION_RECEIVED, claim, request, before);
                }
                if (first) {
                    if (!stale) {
                        state.stored = CANCEL;
                        if (mode != Mode.NO_TRANSITION) {
                            completed(run, transitionClaim, CANCEL);
                        }
                    }
                    if (mode != Mode.NO_FIRST_DECISION) {
                        stage(run, stale ? COMPLETION_REJECTED : COMPLETION_ACCEPTED, claim, request, state.stored);
                    }
                    if (mode == Mode.AMBIGUOUS_FIRST_DECISION) {
                        stage(run, COMPLETION_REJECTED, claim, request, state.stored);
                    }
                    return;
                }
                switch (mode) {
                    case TWICE, PARALLEL_TWICE -> completed(run, claim, CANCEL);
                    case CHANGED_OUTPUT -> state.stored = new TaskSnapshot(TASK, CANCELLED, Optional.empty(),
                            Map.of("result", "unexpected"), Optional.empty());
                    case REGRESSION -> history.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED,
                            Instant.EPOCH, Optional.of(TASK), Optional.empty(), "Reopened", INITIAL));
                    case STALE_OVERWRITE -> state.stored = CANCEL;
                    case WRONG_ID -> request = new CompletionRequest(UUID.randomUUID(), CANCEL);
                    case WRONG_GRANT -> claim = OTHER;
                    case AMBIGUOUS -> stage(run, COMPLETION_ACCEPTED, claim, request, state.stored);
                    case NO_DECISION -> { return; }
                    default -> { }
                }
                stage(run, mode == Mode.CACHED ? COMPLETION_ACCEPTED : COMPLETION_REJECTED, claim, request, state.stored);
            }
        }

        public void submitCompletion(ScenarioRun run, Claim claim, CompletionRequest request, Duration timeout) {
            var state = runs.get(run);
            assertEquals(OWNER, claim);
            assertEquals(SUCCEEDED, request.proposedResult().state());
            assertTrue(state.calls.size() >= 2);
            assertNull(state.challenge);
            state.challenge = request;
            if (mode != Mode.NO_CONFLICT_RECEIPT) {
                stage(run, COMPLETION_RECEIVED, claim, request, state.stored);
            }
            if (mode == Mode.OVERWRITE || run.equals(broken.get())) {
                state.stored = request.proposedResult();
            }
            if (mode != Mode.NO_CONFLICT_DECISION) {
                stage(run, acceptConflict ? COMPLETION_ACCEPTED : COMPLETION_REJECTED,
                        claim, request, state.stored);
            }
        }

        private void completed(ScenarioRun run, Claim claim, TaskSnapshot stored) {
            var event = separateRead
                    ? ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                            Optional.of(TASK), Optional.of(claim), "Terminal transition")
                    : ReliabilityEvent.create(run, TASK_COMPLETED, Instant.EPOCH,
                            Optional.of(TASK), Optional.of(claim), "Terminal transition", stored);
            history.record(event);
            if (mode == Mode.COPY) {
                history.record(event);
            }
        }

        private void stage(ScenarioRun run, EventType type, Claim claim, CompletionRequest request, TaskSnapshot stored) {
            history.record(ReliabilityEvent.completion(run, type, Instant.EPOCH, claim, request,
                    Optional.of(stored), type.name()));
        }

        private void meet() throws InterruptedException {
            both.countDown();
            assertTrue(both.await(5, TimeUnit.SECONDS));
        }

        private void interruptOrBlock() throws InterruptedException {
            if (started.getAndIncrement() == 0) {
                meet();
                throw interruption;
            }
            try {
                meet();
                new CountDownLatch(1).await(5, TimeUnit.SECONDS);
                fail("Sibling was never interrupted");
            } catch (InterruptedException interrupted) {
                stopped = true;
                throw interrupted;
            }
        }
    }
}
