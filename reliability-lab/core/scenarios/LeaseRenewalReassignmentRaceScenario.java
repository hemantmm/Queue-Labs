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

/** Race a heartbeat and a transfer against the same active lease revision. */
public final class LeaseRenewalReassignmentRaceScenario {
    public static final String ID = "lease-renewal-reassignment-race";
    public static final Invariant INVARIANT = new Invariant("INV-013", "Renewal and reassignment consistency",
            "A renewal and a transfer of one lease must leave a single valid owner.");

    private LeaseRenewalReassignmentRaceScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        Objects.requireNonNull(task, "task");
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Race renewal with transfer to another worker.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, HEARTBEAT_SUBMISSION,
                        HEARTBEAT_REASSIGNMENT_RACE, EVIDENCE_COLLECTION),
                (run, adapter, recorder) -> execute(run, task, adapter, recorder, timeout),
                INVARIANT, (history, supported) -> evaluate(history, task));
    }

    private static void execute(ScenarioRun run, TaskHandle task, SystemAdapter adapter,
                                EventRecorder recorder, Duration timeout) throws InterruptedException {
        if (adapter.submitTask(run, task).outcome() != ACCEPTED) return;
        recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                Optional.of(task), Optional.empty(), "Task accepted"));
        var grant = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task())).orElse(null);
        if (grant == null) return;
        var initial = adapter.observeTask(run, task);
        if (revision(initial, grant) == null) return;
        recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                Optional.of(task), Optional.of(grant), "Initial active lease", initial));

        var seen = new HashMap<UUID, ReliabilityEvent>();
        for (var e : adapter.eventsForRun(run)) {
            if (e.belongsTo(run) && e.task().equals(Optional.of(task))) seen.putIfAbsent(e.eventId(), e);
        }
        var id = UUID.randomUUID();
        race(() -> {
            recorder.record(ReliabilityEvent.heartbeat(run, HEARTBEAT_SUBMITTED, Instant.now(), grant,
                    id, Optional.empty(), "Renew the original grant"));
            adapter.submitHeartbeat(run, grant, id, timeout);
        }, () -> adapter.attemptReassignment(run, initial.lease().orElseThrow(), id, timeout));

        var stored = adapter.observeTask(run, task);
        var fresh = new LinkedHashMap<UUID, ReliabilityEvent>();
        var disputed = new HashSet<UUID>();
        for (var e : adapter.eventsForRun(run)) {
            if (!e.belongsTo(run) || !e.task().equals(Optional.of(task))) continue;
            var prior = seen.putIfAbsent(e.eventId(), e);
            if (prior != null) {
                if (!prior.equals(e)) disputed.add(e.eventId());
                continue;
            }
            boolean relevant = switch (e.type()) {
                case HEARTBEAT_RECEIVED, HEARTBEAT_REJECTED, HEARTBEAT_ACCEPTED,
                     REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED -> e.claim().equals(Optional.of(grant));
                case CLAIM_ACQUIRED, TASK_REASSIGNED, OWNERSHIP_REVOKED, TASK_COMPLETED,
                     TASK_SNAPSHOT_OBSERVED, EVENT_ID_COLLISION -> true;
                default -> false;
            };
            if (relevant) fresh.put(e.eventId(), e);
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

    @FunctionalInterface
    private interface Operation {
        void perform() throws InterruptedException;
    }

    private static void race(Operation heartbeat, Operation transfer) throws InterruptedException {
        var ready = new CountDownLatch(2);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var done = new ExecutorCompletionService<Void>(pool);
            try {
                for (var operation : List.of(heartbeat, transfer)) {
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
                "Need ordered, overlapping operations and an independent read of the winning lease.", ids);
        if (history.size() < 4 || history.getFirst().type() != TASK_SUBMITTED
                || history.get(1).type() != CLAIM_ACQUIRED || history.get(2).type() != HEARTBEAT_SUBMITTED) return uncertain;
        var original = history.get(1).claim();
        var request = history.get(2).heartbeatRequestId();
        if (original.isEmpty() || !history.get(2).claim().equals(original) || request.isEmpty()) return uncertain;
        var a = original.get();
        var initial = revision(history.get(1).taskSnapshot().orElse(null), a);
        if (initial == null) return uncertain;

        boolean started = false, received = false, finished = false, decided = false;
        boolean released = false, releasedByAttempt = false, competingStart = false;
        boolean transferred = false, rejected = false, ambiguous = false;
        String renewal = null, replacementRevision = null;
        Claim b = null;
        for (var e : history.subList(3, history.size())) {
            var state = e.taskSnapshot().orElse(null);
            var active = revision(state, a);
            var claim = e.claim().orElse(null);
            switch (e.type()) {
                case HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED, HEARTBEAT_REJECTED,
                     REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED -> {
                    if (!a.equals(claim)) continue;
                    if (!request.equals(e.heartbeatRequestId())) {
                        competingStart |= e.type() == REASSIGNMENT_STARTED;
                        ambiguous |= e.type() == HEARTBEAT_ACCEPTED || e.type() == REASSIGNMENT_FINISHED;
                        continue;
                    }
                }
                default -> { }
            }
            if (e.type() == HEARTBEAT_RECEIVED || e.type() == REASSIGNMENT_STARTED) {
                // Pre-processing snapshots cannot establish restoration of an old grant.
                ambiguous |= finished || decided || released || b != null || !initial.equals(active);
                if (e.type() == HEARTBEAT_RECEIVED) {
                    ambiguous |= received;
                    received |= initial.equals(active);
                } else {
                    ambiguous |= started;
                    started |= initial.equals(active);
                }
                continue;
            }

            var owner = state == null ? null : state.activeClaim().orElse(null);
            var lease = state == null ? null : state.lease().orElse(null);
            boolean oldLease = lease != null && a.equals(lease.grant());
            boolean grantEvent = e.type() == CLAIM_ACQUIRED || e.type() == TASK_REASSIGNED;
            if ((released || b != null) && (a.equals(owner) || grantEvent && a.equals(claim))) {
                return new InvariantResult(INVARIANT, FAIL, "The original grant became active again.", ids);
            }
            if (oldLease && lease.status() == ACTIVE && (b != null || released
                    || owner != null && !owner.ownershipId().equals(a.ownershipId())
                    || grantEvent && claim != null && !claim.ownershipId().equals(a.ownershipId()))) {
                return new InvariantResult(INVARIANT, FAIL, "The old lease remained active after ownership changed.", ids);
            }

            if (grantEvent || e.type() == REASSIGNMENT_FINISHED) {
                var next = grantEvent ? claim : owner;
                if (next == null || next.ownershipId().equals(a.ownershipId())) {
                    ambiguous |= !a.equals(next) || e.type() == TASK_REASSIGNED;
                } else {
                    ambiguous |= !started || !received || b != null && !b.equals(next) || finished && b == null;
                    b = next;
                }
            }
            if (oldLease && lease.status() == INVALIDATED) {
                // Any release matters for restoration checks. Only the matching finish
                // directly attributes an invalidated lease to this attempt.
                released = true;
                releasedByAttempt |= started && !finished && e.type() == REASSIGNMENT_FINISHED
                        && initial.equals(lease.revision());
                ambiguous |= !initial.equals(lease.revision());
            }
            switch (e.type()) {
                case REASSIGNMENT_FINISHED -> {
                    ambiguous |= finished || !started || !received || state == null || state.state() != RUNNING;
                    finished = true;
                    if (a.equals(owner)) ambiguous |= renewal == null || !renewal.equals(active);
                    else if (b != null && b.equals(owner)) {
                        // Only the correlated finish can establish a transfer by this attempt.
                        transferred = started && received && state.state() == RUNNING;
                        ambiguous |= b.workerId().equals(a.workerId()) || !oldLease && revision(state, b) == null;
                    }
                }
                case HEARTBEAT_ACCEPTED, HEARTBEAT_REJECTED -> {
                    ambiguous |= decided || !started || !received;
                    decided = true;
                    if (e.type() == HEARTBEAT_ACCEPTED) {
                        if (received && started && active != null && !initial.equals(active)) renewal = active;
                        else ambiguous = true;
                    } else {
                        rejected = true;
                        ambiguous |= !finished || b == null || revision(state, b) == null;
                    }
                }
                case OWNERSHIP_REVOKED -> {
                    if (a.equals(claim)) {
                        released = true;
                        // Revocations have no request ID, so require a single open attempt.
                        releasedByAttempt |= started && !finished && !competingStart;
                    } else ambiguous |= claim == null || claim.equals(b);
                }
                case TASK_SNAPSHOT_OBSERVED -> {
                    ambiguous |= b == null
                            ? !Objects.equals(renewal == null ? initial : renewal, active)
                            : !b.equals(owner);
                }
                case TASK_COMPLETED, EVENT_ID_COLLISION -> ambiguous = true;
                default -> { }
            }
            if (transferred && renewal != null) {
                return new InvariantResult(INVARIANT, FAIL, "Renewal and transfer both took effect.", ids);
            }
            if (state != null && b != null && b.equals(owner) && !oldLease) {
                var current = revision(state, b);
                ambiguous |= current == null || replacementRevision != null && !replacementRevision.equals(current);
                if (current != null) replacementRevision = current;
            }
        }

        var last = history.getLast();
        if (last.type() != TASK_SNAPSHOT_OBSERVED) return uncertain;
        var stored = last.taskSnapshot().orElseThrow();
        var finalOwner = stored.activeClaim().orElse(null);
        if (stored.state() == RUNNING && (a.equals(finalOwner) || transferred && b.equals(finalOwner))
                && stored.lease().filter(l -> l.grant().equals(finalOwner) && l.status() == INVALIDATED).isPresent()) {
            return new InvariantResult(INVARIANT, FAIL, "The running owner retained an invalidated lease.", ids);
        }
        if (ambiguous || !started || !received || !finished || !decided || stored.state() != RUNNING) return uncertain;
        if (b == null && !released && renewal != null && renewal.equals(revision(stored, a))) {
            return new InvariantResult(INVARIANT, PASS, "Renewal won and the original grant retained its lease.", ids);
        }
        if (transferred && releasedByAttempt && rejected && replacementRevision != null
                && replacementRevision.equals(revision(stored, b))) {
            return new InvariantResult(INVARIANT, PASS, "Transfer won and the original grant was released.", ids);
        }
        return uncertain;
    }
}
