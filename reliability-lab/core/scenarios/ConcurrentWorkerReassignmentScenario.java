package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.events.ReliabilityEvent.Reassignment;
import core.invariants.Invariant;
import core.invariants.InvariantResult;
import core.model.*;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.events.ReliabilityEvent.Reassignment.Effect.TRANSFERRED;
import static core.invariants.InvariantStatus.*;
import static core.model.OperationResult.Outcome.ACCEPTED;
import static core.model.TaskSnapshot.Lease.Status.*;
import static core.model.TaskState.*;
import static core.scenarios.DuplicateHeartbeatScenario.revision;

/** Two attempts to transfer the same original lease. Either attempt, or neither, may win. */
public final class ConcurrentWorkerReassignmentScenario {
    public static final String ID = "concurrent-worker-reassignment";
    public static final Invariant INVARIANT = new Invariant("INV-016", "Single-owner reassignment consistency",
            "Concurrent reassignments of one grant must leave at most one active replacement.");

    private ConcurrentWorkerReassignmentScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        Objects.requireNonNull(task, "task");
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Race two transfers against the same active lease.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, CONCURRENT_REASSIGNMENT, EVIDENCE_COLLECTION),
                (run, adapter, recorder) -> execute(run, task, adapter, recorder, timeout),
                INVARIANT, (events, supported) -> evaluate(events, task));
    }

    private static void execute(ScenarioRun run, TaskHandle task, SystemAdapter adapter,
                                EventRecorder recorder, Duration timeout) throws InterruptedException {
        if (adapter.submitTask(run, task).outcome() != ACCEPTED) return;
        recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                Optional.of(task), Optional.empty(), "Submission accepted"));
        var grant = adapter.awaitClaim(run, task, timeout).filter(c -> c.task().equals(task)).orElse(null);
        if (grant == null) return;
        var initial = adapter.observeTask(run, task);
        if (revision(initial, grant) == null) return;
        recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                Optional.of(task), Optional.of(grant), "Initial active lease", initial));

        var seen = new HashMap<UUID, ReliabilityEvent>();
        for (var event : adapter.eventsForRun(run)) {
            if (event.belongsTo(run) && event.task().equals(Optional.of(task))) seen.putIfAbsent(event.eventId(), event);
        }
        var lease = initial.lease().orElseThrow();
        var requestIds = List.of(UUID.randomUUID(), UUID.randomUUID());
        for (var id : requestIds) {
            recorder.record(ReliabilityEvent.reassignment(run, REASSIGNMENT_SUBMITTED, Instant.now(),
                    grant, Reassignment.pending(id), Optional.empty(), "Request transfer"));
        }

        var ready = new CountDownLatch(2);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var done = new ExecutorCompletionService<Void>(pool);
            try {
                for (var id : requestIds) {
                    done.submit(() -> {
                        ready.countDown();
                        ready.await();
                        adapter.attemptReassignment(run, lease, id, timeout);
                        return null;
                    });
                }
                done.take().get();
                done.take().get();
            } catch (ExecutionException failure) {
                switch (failure.getCause()) {
                    case InterruptedException interrupted -> throw interrupted;
                    case RuntimeException runtime -> throw runtime;
                    case Error error -> throw error;
                    default -> throw new IllegalStateException(failure.getCause());
                }
            } finally {
                pool.shutdownNow();
            }
        }

        var stored = adapter.observeTask(run, task);
        var fresh = new LinkedHashMap<UUID, ReliabilityEvent>();
        var disputed = new HashSet<UUID>();
        for (var event : adapter.eventsForRun(run)) {
            if (!event.belongsTo(run) || !event.task().equals(Optional.of(task))) continue;
            var prior = seen.putIfAbsent(event.eventId(), event);
            if (prior != null) {
                if (!prior.equals(event)) disputed.add(event.eventId());
                continue;
            }
            switch (event.type()) {
                case REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED, OWNERSHIP_REVOKED, TASK_REASSIGNED,
                     CLAIM_ACQUIRED, TASK_SNAPSHOT_OBSERVED, TASK_COMPLETED, EVENT_ID_COLLISION ->
                        fresh.put(event.eventId(), event);
                default -> { }
            }
        }
        disputed.forEach(fresh::remove);
        fresh.values().forEach(recorder::record);
        if (!disputed.isEmpty()) recorder.record(ReliabilityEvent.create(run, EVENT_ID_COLLISION, Instant.now(),
                Optional.of(task), Optional.empty(), "Excluded disputed IDs " + disputed));
        boolean valid = stored != null && task.equals(stored.task());
        recorder.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                Optional.of(task), Optional.empty(), valid ? "Independent final read" : "Final read unavailable",
                valid ? stored : new TaskSnapshot(task, UNKNOWN, Optional.empty(), Map.of(), Optional.empty())));
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskHandle task) {
        var history = events.stream().filter(e -> e.task().equals(Optional.of(task))).toList();
        var ids = history.stream().map(ReliabilityEvent::eventId).toList();
        var uncertain = new InvariantResult(INVARIANT, INCONCLUSIVE,
                "Need two overlapping, attributable transfers or no-effect decisions and a consistent final lease.", ids);
        if (history.size() < 4 || history.getFirst().type() != TASK_SUBMITTED
                || history.get(1).type() != CLAIM_ACQUIRED) return uncertain;
        var initial = history.get(1);
        var original = initial.claim().orElse(null);
        var baseline = initial.taskSnapshot().orElse(null);
        if (original == null || revision(baseline, original) == null) return uncertain;

        var requests = new HashSet<UUID>();
        for (var event : history.subList(2, 4)) {
            if (event.type() != REASSIGNMENT_SUBMITTED || !event.claim().equals(initial.claim())
                    || !requests.add(event.reassignment().orElseThrow().requestId())) return uncertain;
        }
        var race = new Evidence(original, baseline.lease().orElseThrow(), requests);
        for (var event : history.subList(4, history.size())) {
            race.observe(event);
            if (race.violation != null) return new InvariantResult(INVARIANT, FAIL, race.violation, ids);
        }

        if (race.ambiguous || !race.started.equals(requests) || !race.finished.equals(requests)
                || history.getLast().type() != TASK_SNAPSHOT_OBSERVED) return uncertain;
        var stored = history.getLast().taskSnapshot().orElseThrow();
        if (race.winner == null) {
            if (race.replacement != null || !race.revocations.isEmpty() || revision(stored, original) == null) return uncertain;
            return new InvariantResult(INVARIANT, PASS, "Neither attempt transferred the original lease.", ids);
        }
        if (!race.releasedByWinner || race.replacement == null || revision(stored, race.replacement) == null) return uncertain;
        return new InvariantResult(INVARIANT, PASS, "One transfer established the sole active replacement.", ids);
    }

    private static final class Evidence {
        final Claim original;
        final TaskSnapshot.Lease baseline;
        final Set<UUID> requests;
        final Set<UUID> started = new HashSet<>();
        final Set<UUID> finished = new HashSet<>();
        final Set<UUID> revocations = new HashSet<>();
        Reassignment winner;
        Claim replacement;
        String replacementRevision, violation;
        boolean releasedByWinner, ambiguous;

        Evidence(Claim original, TaskSnapshot.Lease baseline, Set<UUID> requests) {
            this.original = original;
            this.baseline = baseline;
            this.requests = requests;
        }

        void observe(ReliabilityEvent event) {
            var state = event.taskSnapshot().orElse(null);
            var claim = event.claim().orElse(null);
            switch (event.type()) {
                case REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED, OWNERSHIP_REVOKED -> {
                    var attempt = event.reassignment().orElse(null);
                    if (attempt == null || !requests.contains(attempt.requestId()) || !original.equals(claim)) {
                        ambiguous = true;
                        return;
                    }
                    var id = attempt.requestId();
                    if (event.type() == REASSIGNMENT_STARTED) {
                        ambiguous |= !started.add(id) || !finished.isEmpty() || replacement != null || !revocations.isEmpty()
                                || !baseline.revision().equals(revision(state, original));
                        return;
                    }
                    // Both target starts must precede either effect, regardless of caller scheduling.
                    ambiguous |= !started.equals(requests);
                    if (event.type() == OWNERSHIP_REVOKED) {
                        ambiguous |= finished.contains(id) || !revocations.add(id);
                    } else {
                        ambiguous |= !finished.add(id) || attempt.effect() == Reassignment.Effect.UNKNOWN || state == null;
                        // A finish and its snapshot are one observation. A disagreement within it
                        // cannot prove that the original grant was restored after the transfer.
                        if (state != null) observeState(state);
                        if (attempt.effect() == TRANSFERRED) observeTransfer(attempt, state);
                        else ambiguous |= revocations.contains(id);
                        return;
                    }
                }
                case CLAIM_ACQUIRED, TASK_REASSIGNED -> {
                    if (claim == null) ambiguous = true;
                    else observeOwner(claim);
                }
                case TASK_COMPLETED, EVENT_ID_COLLISION -> ambiguous = true;
                default -> { }
            }
            if (state != null) observeState(state);
        }

        private void observeTransfer(Reassignment attempt, TaskSnapshot state) {
            var next = attempt.replacement().orElseThrow();
            if (next.ownershipId().equals(original.ownershipId())) {
                ambiguous = true;
                return;
            }
            if (winner != null) {
                // A second observation of one winner cannot establish a second successful attempt.
                if (!winner.requestId().equals(attempt.requestId())
                        && !winner.replacement().orElseThrow().ownershipId().equals(next.ownershipId())) {
                    violation = "Both attempts established distinct replacement grants.";
                }
                ambiguous = true;
                return;
            }
            winner = attempt;
            observeOwner(next);
            ambiguous |= state == null || !state.activeClaim().equals(Optional.of(next));
            releasedByWinner = revocations.contains(attempt.requestId()) || state != null && invalidatedOriginal(state);
        }

        private boolean invalidatedOriginal(TaskSnapshot state) {
            return state.lease().filter(l -> l.status() == INVALIDATED && l.grant().equals(original)
                    && baseline.revision().equals(l.revision())).isPresent();
        }

        private void observeOwner(Claim owner) {
            if (owner.ownershipId().equals(original.ownershipId())) {
                if (replacement != null || !revocations.isEmpty()) violation = "The original grant became active again.";
                ambiguous |= !original.equals(owner);
            } else {
                ambiguous |= !started.equals(requests) || owner.workerId().equals(original.workerId())
                        || replacement != null && !replacement.equals(owner);
                if (replacement == null) replacement = owner;
            }
        }

        private void observeState(TaskSnapshot state) {
            var owner = state.activeClaim().orElse(null);
            var lease = state.lease().orElse(null);
            boolean active = lease != null && lease.status() == ACTIVE;
            if (active && original.equals(lease.grant()) && (!revocations.isEmpty() || replacement != null)) {
                violation = "The superseded lease is still active.";
            }
            if (state.state() == SUCCEEDED || state.state() == FAILED || state.state() == CANCELLED) {
                if (owner != null || active) violation = "A terminal task retained active ownership.";
                ambiguous = true;
                return;
            }
            if (state.state() == RUNNING && active && owner == null) {
                violation = "A running task has an active lease without an active owner.";
                return;
            }
            if (state.state() != RUNNING || owner == null) {
                ambiguous = true;
                return;
            }
            observeOwner(owner);
            if (active && !owner.ownershipId().equals(lease.grant().ownershipId())) {
                violation = "The active owner and the active lease identify different grants.";
            } else if (lease != null && lease.status() == INVALIDATED && owner.equals(lease.grant())) {
                violation = "The active owner holds an invalidated lease.";
            } else if (original.equals(owner)) {
                ambiguous |= !baseline.revision().equals(revision(state, owner));
            } else {
                var current = revision(state, owner);
                if (current == null) ambiguous |= !invalidatedOriginal(state);
                else {
                    ambiguous |= replacementRevision != null && !replacementRevision.equals(current);
                    replacementRevision = current;
                }
            }
        }
    }
}
