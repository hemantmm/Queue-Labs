package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.events.ReliabilityEvent.ExpiryCheck;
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

/** Race two operations on one lease revision. Only target boundaries establish overlap. */
public final class ReassignmentLeaseExpiryRaceScenario {
    public static final String ID = "reassignment-lease-expiry-race";
    public static final Invariant INVARIANT = new Invariant("INV-019", "Reassignment and lease-expiry consistency",
            "Transfer and expiry of one lease must leave a single valid owner or a recoverable task.");

    private ReassignmentLeaseExpiryRaceScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        Objects.requireNonNull(task, "task");
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Race reassignment against expiry of the same active lease.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, REASSIGNMENT_EXPIRY_RACE, EVIDENCE_COLLECTION),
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
        var request = UUID.randomUUID();
        var check = UUID.randomUUID();
        recorder.record(ReliabilityEvent.reassignment(run, REASSIGNMENT_SUBMITTED, Instant.now(),
                grant, Reassignment.pending(request), Optional.empty(), "Request transfer"));
        recorder.record(ReliabilityEvent.expiryCheck(run, LEASE_EXPIRY_CHECK_SUBMITTED, Instant.now(),
                grant, new ExpiryCheck(check, ExpiryCheck.Effect.UNKNOWN), Optional.empty(), "Request expiry check"));

        race(() -> adapter.attemptReassignment(run, lease, request, timeout),
                () -> adapter.checkLeaseExpiry(run, lease, check, timeout));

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
                     LEASE_EXPIRY_CHECK_STARTED, LEASE_EXPIRY_CHECK_FINISHED,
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

    @FunctionalInterface
    private interface Operation {
        void run() throws InterruptedException;
    }

    private static void race(Operation transfer, Operation expiry) throws InterruptedException {
        var ready = new CountDownLatch(2);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var done = new ExecutorCompletionService<Void>(pool);
            try {
                for (var operation : List.of(transfer, expiry)) {
                    done.submit(() -> {
                        ready.countDown();
                        ready.await();
                        operation.run();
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
                "Need overlapping checks of the original revision, one attributable effect and a consistent final read.", ids);
        if (history.size() < 4 || history.getFirst().type() != TASK_SUBMITTED
                || history.get(1).type() != CLAIM_ACQUIRED) return uncertain;
        var initial = history.get(1);
        var grant = initial.claim().orElse(null);
        var baseline = initial.taskSnapshot().orElse(null);
        var transfer = history.get(2);
        var expiry = history.get(3);
        if (grant == null || revision(baseline, grant) == null
                || transfer.type() != REASSIGNMENT_SUBMITTED || !initial.claim().equals(transfer.claim())
                || expiry.type() != LEASE_EXPIRY_CHECK_SUBMITTED || !initial.claim().equals(expiry.claim())) return uncertain;
        var request = transfer.reassignment().orElseThrow();
        var check = expiry.expiryCheck().orElseThrow().checkId();
        if (request.deliveryId().isPresent() || check.equals(request.requestId())) return uncertain;
        var race = new Evidence(baseline.lease().orElseThrow(), request.requestId(), check);
        for (var event : history.subList(4, history.size())) {
            race.observe(event);
            if (race.violation != null) return new InvariantResult(INVARIANT, FAIL, race.violation, ids);
        }

        if (race.ambiguous || !race.bothStarted() || race.transfer == null || race.expiry == null
                || history.getLast().type() != TASK_SNAPSHOT_OBSERVED) return uncertain;
        if (race.earlyOwner != null && !race.earlyOwner.equals(race.transferred)) return uncertain;
        var stored = history.getLast().taskSnapshot().orElse(null);
        if (stored == null) return uncertain;
        if (race.transferred != null && race.released && race.expiry == ExpiryCheck.Effect.NO_EFFECT
                && revision(stored, race.transferred) != null) {
            return new InvariantResult(INVARIANT, PASS, "Reassignment released the original lease and established one owner.", ids);
        }
        if (race.transfer.effect() != Reassignment.Effect.NO_EFFECT || !race.expired) return uncertain;
        if (race.recovery != null && revision(stored, race.recovery) != null) {
            return new InvariantResult(INVARIANT, PASS, "One grant was acquired after confirmed expiry.", ids);
        }
        if (race.expiry == ExpiryCheck.Effect.EXPIRED_RECOVERABLE && race.recovery == null && race.pending(stored)) {
            return new InvariantResult(INVARIANT, PASS, "Expiry left the task eligible for recovery without active ownership.", ids);
        }
        return uncertain;
    }

    private static final class Evidence {
        final TaskSnapshot.Lease baseline;
        final Claim original;
        final UUID request, check;
        boolean transferStarted, checkStarted, released, expired, ambiguous;
        Reassignment transfer;
        ExpiryCheck.Effect expiry;
        Claim earlyOwner, transferred, recovery;
        String replacementRevision, violation;

        Evidence(TaskSnapshot.Lease baseline, UUID request, UUID check) {
            this.baseline = baseline;
            original = baseline.grant();
            this.request = request;
            this.check = check;
        }

        boolean bothStarted() {
            return transferStarted && checkStarted;
        }

        private boolean invalidated(TaskSnapshot state) {
            return state != null && state.lease().filter(l -> l.status() == INVALIDATED
                    && original.equals(l.grant()) && baseline.revision().equals(l.revision())).isPresent();
        }

        private boolean pending(TaskSnapshot state) {
            return invalidated(state) && state.state() == PENDING && state.activeClaim().isEmpty();
        }

        private Claim replacement() {
            return transferred != null ? transferred : recovery;
        }

        private void observeReplacement(Claim owner) {
            // A transfer can become visible before its finish. Only that transfer's
            // correlated finish can explain the early grant, never a later recovery.
            if (bothStarted() && transfer == null && !expired) {
                if (earlyOwner == null) earlyOwner = owner;
                else ambiguous |= !earlyOwner.equals(owner);
            } else {
                ambiguous |= !owner.equals(replacement());
            }
        }

        void observe(ReliabilityEvent event) {
            var state = event.taskSnapshot().orElse(null);
            var claim = event.claim().orElse(null);
            switch (event.type()) {
                case REASSIGNMENT_STARTED, OWNERSHIP_REVOKED, REASSIGNMENT_FINISHED -> {
                    var attempt = event.reassignment().orElse(null);
                    if (!original.equals(claim) || attempt == null || !request.equals(attempt.requestId())
                            || attempt.deliveryId().isPresent()) {
                        ambiguous = true;
                        return;
                    }
                    if (event.type() == REASSIGNMENT_STARTED) {
                        ambiguous |= transferStarted || !baseline.revision().equals(revision(state, original));
                        transferStarted = true;
                        return;
                    }
                    ambiguous |= !bothStarted() || transfer != null;
                    if (event.type() == OWNERSHIP_REVOKED) {
                        if (!bothStarted() || transfer != null || released) {
                            ambiguous = true;
                            return;
                        }
                        released = true;
                    } else {
                        transfer = attempt;
                        ambiguous |= state == null || attempt.effect() == Reassignment.Effect.UNKNOWN;
                        if (attempt.effect() == TRANSFERRED) {
                            var next = attempt.replacement().orElseThrow();
                            if (next.ownershipId().equals(original.ownershipId())) {
                                ambiguous = true;
                            } else {
                                // Keep the effect even if a later, contradictory finish reports no effect.
                                transferred = next;
                                ambiguous |= state == null || !state.activeClaim().equals(Optional.of(next));
                                released |= invalidated(state);
                            }
                        } else {
                            ambiguous |= released;
                        }
                    }
                }
                case LEASE_EXPIRY_CHECK_STARTED, LEASE_EXPIRY_CHECK_FINISHED -> {
                    var observation = event.expiryCheck().orElse(null);
                    if (!original.equals(claim) || observation == null || !check.equals(observation.checkId())) {
                        ambiguous = true;
                        return;
                    }
                    if (event.type() == LEASE_EXPIRY_CHECK_STARTED) {
                        ambiguous |= checkStarted || !baseline.revision().equals(revision(state, original));
                        checkStarted = true;
                        return;
                    }
                    ambiguous |= !bothStarted() || expiry != null || state == null;
                    expiry = observation.effect();
                    switch (expiry) {
                        case UNKNOWN -> ambiguous = true;
                        case EXPIRED, EXPIRED_RECOVERABLE -> {
                            ambiguous |= !pending(state);
                            expired |= invalidated(state);
                        }
                        case NO_EFFECT -> { } // Observing a released grant does not mean this check expired it.
                    }
                }
                case CLAIM_ACQUIRED, TASK_REASSIGNED -> {
                    if (claim == null) ambiguous = true;
                    else if (claim.ownershipId().equals(original.ownershipId())) {
                        if (expired || replacement() != null) violation = "The original grant was acquired again.";
                        ambiguous = true;
                    } else {
                        if (expired && recovery == null && event.type() == CLAIM_ACQUIRED) recovery = claim;
                        observeReplacement(claim);
                        ambiguous |= state != null && !state.activeClaim().equals(Optional.of(claim));
                    }
                }
                case TASK_COMPLETED, EVENT_ID_COLLISION -> ambiguous = true;
                default -> { }
            }
            if (expired && transferred != null) {
                violation = "Both reassignment and expiry took effect on the original lease.";
            }
            if (state != null) observeState(state);
        }

        private void observeState(TaskSnapshot state) {
            var owner = state.activeClaim().orElse(null);
            var lease = state.lease().orElse(null);
            boolean active = lease != null && lease.status() == ACTIVE;
            if (state.state() == UNKNOWN) {
                ambiguous = true;
            } else if (active && (owner == null || !owner.ownershipId().equals(lease.grant().ownershipId()))) {
                violation = "An active lease does not match the active owner.";
            } else if (owner != null && lease != null && !active
                    && owner.ownershipId().equals(lease.grant().ownershipId())) {
                violation = "The active owner retained an invalidated lease.";
            } else if (state.state() != RUNNING) {
                if (owner != null || active) violation = "A non-running task retained active ownership.";
                // A transfer may release A before installing B. This gap cannot prove expiry.
                ambiguous |= !pending(state) || !(expired || released) || replacement() != null || earlyOwner != null;
            } else if (owner == null) {
                ambiguous = true;
            } else if (owner.ownershipId().equals(original.ownershipId())) {
                if (expired || released || replacement() != null) violation = "The original grant remained or became active again.";
                ambiguous |= earlyOwner != null || !baseline.revision().equals(revision(state, original));
            } else {
                observeReplacement(owner);
                var current = revision(state, owner);
                if (current == null) ambiguous |= !invalidated(state);
                else {
                    ambiguous |= replacementRevision != null && !replacementRevision.equals(current);
                    replacementRevision = current;
                }
            }
        }
    }
}
