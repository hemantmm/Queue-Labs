package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.invariants.Invariant;
import core.invariants.InvariantResult;
import core.model.*;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.OperationResult.Outcome.ACCEPTED;
import static core.model.TaskSnapshot.Lease.Status.*;
import static core.model.TaskState.*;
import static core.scenarios.DuplicateHeartbeatScenario.revision;

/** Race cancellation under the current grant against transfer to a different worker. */
public final class WorkerReassignmentCancellationRaceScenario {
    public static final String ID = "worker-reassignment-cancellation-race";
    public static final Invariant INVARIANT = new Invariant("INV-015", "Cancellation and reassignment consistency",
            "Cancellation under the original grant and reassignment cannot both take effect.");

    private WorkerReassignmentCancellationRaceScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        Objects.requireNonNull(task, "task");
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Race cancellation with transfer to another worker.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, CANCELLATION_SUBMISSION,
                        CANCELLATION_REASSIGNMENT_RACE, EVIDENCE_COLLECTION),
                (run, adapter, recorder) -> execute(run, task, adapter, recorder, timeout),
                INVARIANT, (events, supported) -> evaluate(events, task));
    }

    private static void execute(ScenarioRun run, TaskHandle task, SystemAdapter adapter,
                                EventRecorder recorder, Duration timeout) throws InterruptedException {
        if (adapter.submitTask(run, task).outcome() != ACCEPTED) return;
        recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                Optional.of(task), Optional.empty(), "Submission accepted"));
        var grant = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task())).orElse(null);
        if (grant == null) return;
        var initial = adapter.observeTask(run, task);
        if (revision(initial, grant) == null) return;
        recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                Optional.of(task), Optional.of(grant), "Initial active lease", initial));

        var seen = new HashMap<UUID, ReliabilityEvent>();
        for (var event : adapter.eventsForRun(run)) {
            if (event.belongsTo(run) && event.task().equals(Optional.of(task))) seen.putIfAbsent(event.eventId(), event);
        }
        var request = new CompletionRequest(UUID.randomUUID(), new TaskSnapshot(task, CANCELLED,
                Optional.empty(), Map.of(), Optional.empty()));
        var lease = initial.lease().orElseThrow();
        race(() -> {
            recorder.record(ReliabilityEvent.completion(run, COMPLETION_SUBMITTED, Instant.now(), grant,
                    request, Optional.empty(), "Cancel under the original grant"));
            adapter.submitCancellation(run, grant, request, timeout);
        }, () -> adapter.attemptReassignment(run, lease, request.requestId(), timeout));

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
                case COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED, REASSIGNMENT_STARTED,
                     REASSIGNMENT_FINISHED, CLAIM_ACQUIRED, TASK_REASSIGNED, OWNERSHIP_REVOKED,
                     TASK_COMPLETED, TASK_SNAPSHOT_OBSERVED, EVENT_ID_COLLISION -> fresh.put(event.eventId(), event);
                default -> { }
            }
        }
        disputed.forEach(fresh::remove);
        fresh.values().forEach(recorder::record);
        if (!disputed.isEmpty()) recorder.record(ReliabilityEvent.create(run, EVENT_ID_COLLISION, Instant.now(),
                Optional.of(task), Optional.empty(), "Excluded disputed IDs " + disputed));
        // Always mark the independent read. An adapter's last intermediate snapshot cannot replace it.
        boolean valid = stored != null && task.equals(stored.task());
        recorder.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                Optional.of(task), Optional.empty(), valid ? "Independent final read" : "Final read unavailable",
                valid ? stored : new TaskSnapshot(task, UNKNOWN, Optional.empty(), Map.of(), Optional.empty())));
    }

    @FunctionalInterface
    private interface Operation {
        void perform() throws InterruptedException;
    }

    private static void race(Operation cancel, Operation reassign) throws InterruptedException {
        var ready = new CountDownLatch(2);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var done = new ExecutorCompletionService<Void>(pool);
            try {
                for (var operation : List.of(cancel, reassign)) {
                    done.submit(() -> {
                        ready.countDown();
                        ready.await();
                        operation.perform();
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
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskHandle task) {
        var history = events.stream().filter(e -> e.task().equals(Optional.of(task))).toList();
        var ids = history.stream().map(ReliabilityEvent::eventId).toList();
        var uncertain = new InvariantResult(INVARIANT, INCONCLUSIVE,
                "Need an overlapping cancellation and transfer, their outcomes and an independent final read.", ids);
        if (history.size() < 4 || history.getFirst().type() != TASK_SUBMITTED
                || history.get(1).type() != CLAIM_ACQUIRED || history.get(2).type() != COMPLETION_SUBMITTED) return uncertain;
        var initial = history.get(1).taskSnapshot().orElse(null);
        var original = history.get(1).claim().orElse(null);
        var submitted = history.get(2);
        var request = submitted.completionRequest().orElse(null);
        if (original == null || !submitted.claim().equals(Optional.of(original)) || revision(initial, original) == null
                || request == null || request.proposedResult().state() != CANCELLED
                || request.proposedResult().activeClaim().isPresent()) return uncertain;

        var race = new Evidence(original, initial.lease().orElseThrow(), request);
        for (var event : history.subList(3, history.size())) {
            race.observe(event);
            if (race.violation != null) return new InvariantResult(INVARIANT, FAIL, race.violation, ids);
        }
        if (race.ambiguous || !race.started || !race.received || race.finish == null
                || history.getLast().type() != TASK_SNAPSHOT_OBSERVED) return uncertain;
        var stored = history.getLast().taskSnapshot().orElseThrow();
        if (race.accepted && race.replacement == null && race.cancelled(stored)) {
            return new InvariantResult(INVARIANT, PASS, "Cancellation won without a replacement owner.", ids);
        }
        if (race.rejected && race.releasedByAttempt && race.replacement != null
                && race.finish.activeClaim().equals(Optional.of(race.replacement))
                && revision(stored, race.replacement) != null) {
            return new InvariantResult(INVARIANT, PASS, "Transfer won and the original cancellation was rejected.", ids);
        }
        return uncertain;
    }

    /** One run, task and cancellation proposal. Only target observations establish overlap. */
    private static final class Evidence {
        final Claim original;
        final TaskSnapshot.Lease baseline;
        final CompletionRequest request;
        boolean started, received, accepted, rejected, ambiguous;
        boolean released, releasedByAttempt, terminalObserved, originalCompleted;
        TaskSnapshot finish;
        Claim replacement;
        String replacementRevision;
        String violation;

        Evidence(Claim original, TaskSnapshot.Lease baseline, CompletionRequest request) {
            this.original = original;
            this.baseline = baseline;
            this.request = request;
        }

        void observe(ReliabilityEvent event) {
            var claim = event.claim().orElse(null);
            var state = event.taskSnapshot().orElse(null);
            // Completion and cancellation share event types. Match the proposal as well as its UUID.
            switch (event.type()) {
                case COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED,
                     REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED -> {
                    if (!original.equals(claim) || !event.completionRequest().equals(Optional.of(request))) {
                        ambiguous = true;
                        return;
                    }
                }
                default -> { }
            }

            switch (event.type()) {
                case REASSIGNMENT_STARTED, COMPLETION_RECEIVED -> {
                    ambiguous |= finish != null || accepted || rejected || released || terminalObserved || replacement != null;
                    if (event.type() == REASSIGNMENT_STARTED) {
                        ambiguous |= started || !baseline.revision().equals(revision(state, original));
                        started = true;
                    } else {
                        ambiguous |= received || state != null && !baseline.revision().equals(revision(state, original));
                        received = true;
                    }
                    return;
                }
                case REASSIGNMENT_FINISHED -> {
                    ambiguous |= !started || !received || finish != null || state == null;
                    if (state == null) return;
                    finish = state;
                    if (newOwner(state)) {
                        releasedByAttempt |= started && invalidatedOriginal(state);
                    } else if (!cancelled(state)) {
                        // Transfer can finish without a change before the target accepts cancellation.
                        ambiguous |= accepted || !baseline.revision().equals(revision(state, original));
                    }
                }
                case COMPLETION_ACCEPTED, COMPLETION_REJECTED -> {
                    ambiguous |= !started || !received || accepted || rejected;
                    if (event.type() == COMPLETION_ACCEPTED) {
                        accepted |= received;
                        ambiguous |= state != null && !cancelled(state);
                    } else {
                        rejected = true;
                        ambiguous |= replacement == null && !newOwner(state);
                    }
                }
                case OWNERSHIP_REVOKED -> {
                    if (original.equals(claim)) {
                        released = true;
                        // No request ID on this event. A competing boundary makes the run ambiguous.
                        releasedByAttempt |= started && finish == null;
                        ambiguous |= !started || !received;
                    } else ambiguous = true;
                }
                case TASK_REASSIGNED, CLAIM_ACQUIRED -> {
                    if (claim == null) ambiguous = true;
                    else observeOwner(claim);
                }
                case TASK_COMPLETED -> {
                    // Finality alone cannot establish which cancellation request was accepted.
                    ambiguous |= !original.equals(claim) || !started || !received || originalCompleted;
                    originalCompleted |= original.equals(claim);
                    terminalObserved = true;
                }
                case EVENT_ID_COLLISION -> ambiguous = true;
                default -> { }
            }
            if (state != null) observeState(state);
            if ((accepted || originalCompleted) && replacement != null) {
                violation = "The original grant reached a terminal outcome despite transfer to a replacement.";
            }
        }

        private boolean newOwner(TaskSnapshot state) {
            return state != null && state.state() == RUNNING && state.activeClaim()
                    .filter(c -> !c.ownershipId().equals(original.ownershipId())).isPresent();
        }

        private boolean invalidatedOriginal(TaskSnapshot state) {
            return state.lease().filter(l -> l.grant().equals(original) && l.status() == INVALIDATED
                    && baseline.revision().equals(l.revision())).isPresent();
        }

        private boolean cancelled(TaskSnapshot state) {
            var proposal = request.proposedResult();
            return state.state() == CANCELLED && state.activeClaim().isEmpty()
                    && state.lease().filter(l -> l.status() == ACTIVE).isEmpty()
                    && state.outputs().equals(proposal.outputs()) && state.error().equals(proposal.error());
        }

        private void observeOwner(Claim owner) {
            if (terminalObserved) {
                violation = "A terminal task acquired active ownership again.";
            } else if (owner.ownershipId().equals(original.ownershipId())) {
                if (replacement != null || released) violation = "The original grant became active again.";
                ambiguous |= !original.equals(owner);
            } else {
                ambiguous |= !started || !received || owner.workerId().equals(original.workerId())
                        || replacement != null && !replacement.equals(owner);
                if (replacement == null) replacement = owner;
            }
        }

        private void observeState(TaskSnapshot state) {
            var owner = state.activeClaim().orElse(null);
            var lease = state.lease().orElse(null);
            boolean active = lease != null && lease.status() == ACTIVE;
            if (active && (replacement != null || released) && original.equals(lease.grant())) {
                violation = "The original lease was active after its grant was superseded.";
            }
            if (state.state() == CANCELLED || state.state() == SUCCEEDED || state.state() == FAILED) {
                terminalObserved = true;
                if (owner != null || active) violation = "A terminal task retained active ownership.";
                ambiguous |= !cancelled(state) || rejected;
                return;
            }
            if (state.state() != RUNNING || owner == null) {
                ambiguous = true;
                return;
            }
            observeOwner(owner);
            if (active && !lease.grant().ownershipId().equals(owner.ownershipId())) {
                violation = "The active lease and active owner belong to different grants.";
            } else if (lease != null && lease.status() == INVALIDATED && lease.grant().equals(owner)) {
                violation = "The active owner holds an invalidated lease.";
            }
            if (original.equals(owner)) {
                ambiguous |= accepted || !baseline.revision().equals(revision(state, owner));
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
