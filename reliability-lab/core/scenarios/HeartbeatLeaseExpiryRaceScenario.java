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
import static core.model.TaskSnapshot.Lease.Status.INVALIDATED;
import static core.model.TaskState.*;
import static core.scenarios.DuplicateHeartbeatScenario.revision;

/** Race one manual heartbeat with the target's expiry check of the same lease revision. */
public final class HeartbeatLeaseExpiryRaceScenario {
    public static final String ID = "heartbeat-lease-expiry-race";
    public static final Invariant INVARIANT = new Invariant("INV-012", "Heartbeat and expiry consistency",
            "Expiry and renewal must not both consume the same lease revision or restore a lost grant.");

    private HeartbeatLeaseExpiryRaceScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        Objects.requireNonNull(task, "task");
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Race a heartbeat against expiry of its active lease.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, HEARTBEAT_SUBMISSION,
                        LEASE_EXPIRY, HEARTBEAT_EXPIRY_RACE, EVIDENCE_COLLECTION),
                (run, adapter, recorder) -> execute(run, task, timeout, adapter, recorder),
                INVARIANT, (events, supported) -> evaluate(events, task));
    }

    private static void execute(ScenarioRun run, TaskHandle task, Duration timeout,
                                SystemAdapter adapter, EventRecorder recorder) throws InterruptedException {
        if (adapter.submitTask(run, task).outcome() != ACCEPTED) return;
        recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                Optional.of(task), Optional.empty(), "Task accepted"));
        var grant = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task())).orElse(null);
        if (grant == null) return;
        var initial = adapter.observeTask(run, task);
        if (revision(initial, grant) == null) return;
        recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                Optional.of(task), Optional.of(grant), "Active lease", initial));

        var seen = new HashMap<UUID, ReliabilityEvent>();
        for (var event : adapter.eventsForRun(run)) {
            if (event.belongsTo(run) && event.task().equals(Optional.of(task))) seen.putIfAbsent(event.eventId(), event);
        }
        UUID request = UUID.randomUUID();
        boolean expired = race(() -> {
            recorder.record(ReliabilityEvent.heartbeat(run, HEARTBEAT_SUBMITTED, Instant.now(),
                    grant, request, Optional.empty(), "Heartbeat during expiry check"));
            adapter.submitHeartbeat(run, grant, request, timeout);
            return false;
        }, () -> adapter.awaitLeaseExpiry(run, grant, timeout));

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
            boolean relevant = switch (event.type()) {
                case HEARTBEAT_RECEIVED, HEARTBEAT_REJECTED, HEARTBEAT_ACCEPTED ->
                        event.claim().equals(Optional.of(grant)) && (event.type() == HEARTBEAT_ACCEPTED
                                || event.heartbeatRequestId().equals(Optional.of(request)));
                case LEASE_EXPIRY_CHECK_STARTED, LEASE_EXPIRY_CHECK_FINISHED, OWNERSHIP_REVOKED ->
                        event.claim().equals(Optional.of(grant));
                case TASK_SNAPSHOT_OBSERVED, CLAIM_ACQUIRED, TASK_REASSIGNED, TASK_COMPLETED, EVENT_ID_COLLISION -> true;
                default -> false;
            };
            if (relevant) fresh.put(event.eventId(), event);
        }
        disputed.forEach(fresh::remove);
        fresh.values().forEach(recorder::record);
        if (!disputed.isEmpty()) recorder.record(ReliabilityEvent.create(run, EVENT_ID_COLLISION, Instant.now(),
                Optional.of(task), Optional.empty(), "Excluded disputed IDs " + disputed));
        // A successful wait corroborates expiry. Only target events can order it against the heartbeat.
        if (expired && fresh.values().stream().noneMatch(e -> e.type() == OWNERSHIP_REVOKED)) {
            recorder.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.now(),
                    Optional.of(task), Optional.of(grant), "Expiry confirmed by adapter"));
        }
        boolean valid = stored != null && task.equals(stored.task());
        recorder.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                Optional.of(task), Optional.empty(), valid ? "Independent final read" : "Final read unavailable",
                valid ? stored : new TaskSnapshot(task, UNKNOWN, Optional.empty(), Map.of(), Optional.empty())));
    }

    private static boolean race(Callable<Boolean> heartbeat, Callable<Boolean> expiry) throws InterruptedException {
        var ready = new CountDownLatch(2);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var done = new ExecutorCompletionService<Boolean>(pool);
            try {
                for (var operation : List.of(heartbeat, expiry)) {
                    done.submit(() -> {
                        ready.countDown();
                        ready.await();
                        return operation.call();
                    });
                }
                boolean first = done.take().get();
                boolean second = done.take().get();
                return first || second;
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

    private static boolean invalidated(TaskSnapshot state, Claim grant, String initial) {
        return state != null && state.lease().filter(l -> l.grant().equals(grant)
                && l.status() == INVALIDATED && initial.equals(l.revision())).isPresent();
    }

    private static boolean released(TaskSnapshot state, Claim grant, String initial, Claim replacement) {
        if (replacement != null) return revision(state, replacement) != null;
        return invalidated(state, grant, initial) && state.state() == PENDING && state.activeClaim().isEmpty();
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskHandle task) {
        var history = events.stream().filter(e -> e.task().equals(Optional.of(task))).toList();
        var ids = history.stream().map(ReliabilityEvent::eventId).toList();
        var uncertain = new InvariantResult(INVARIANT, INCONCLUSIVE,
                "Need overlapping target operations, ordered outcomes and a consistent independent lease read.", ids);
        if (history.size() < 4 || history.getFirst().type() != TASK_SUBMITTED
                || history.get(1).type() != CLAIM_ACQUIRED || history.get(2).type() != HEARTBEAT_SUBMITTED) return uncertain;
        var owner = history.get(1).claim();
        var request = history.get(2).heartbeatRequestId();
        if (owner.isEmpty() || !owner.equals(history.get(2).claim()) || request.isEmpty()) return uncertain;
        var grant = owner.get();
        String initial = revision(history.get(1).taskSnapshot().orElse(null), grant);
        if (initial == null) return uncertain;

        boolean started = false, received = false, finished = false, decided = false;
        boolean expired = false, revoked = false, rejected = false, ambiguous = false, lost = false;
        String renewed = null;
        Claim replacement = null;
        for (var event : history.subList(3, history.size())) {
            var state = event.taskSnapshot().orElse(null);
            var active = revision(state, grant);
            if (lost && (active != null || event.type() == CLAIM_ACQUIRED && event.claim().equals(owner))) {
                return new InvariantResult(INVARIANT, FAIL, "The original grant became active again.", ids);
            }
            switch (event.type()) {
                case LEASE_EXPIRY_CHECK_STARTED -> {
                    if (!event.claim().equals(owner)) continue;
                    ambiguous |= started || finished || decided || !initial.equals(active);
                    started = initial.equals(active);
                }
                case HEARTBEAT_RECEIVED -> {
                    if (!event.claim().equals(owner) || !event.heartbeatRequestId().equals(request)) continue;
                    ambiguous |= received || finished || decided || !initial.equals(active);
                    received = initial.equals(active);
                }
                case LEASE_EXPIRY_CHECK_FINISHED -> {
                    if (!event.claim().equals(owner)) continue;
                    ambiguous |= finished || !started || !received;
                    finished = true;
                    if (invalidated(state, grant, initial)) {
                        expired = true;
                        ambiguous |= !released(state, grant, initial, null);
                    } else {
                        ambiguous |= renewed == null || !renewed.equals(active);
                    }
                }
                case HEARTBEAT_ACCEPTED, HEARTBEAT_REJECTED -> {
                    if (!event.claim().equals(owner)) continue;
                    if (!event.heartbeatRequestId().equals(request)) {
                        ambiguous = true;
                        continue;
                    }
                    ambiguous |= decided || !received || !started;
                    decided = true;
                    if (event.type() == HEARTBEAT_ACCEPTED) {
                        if (started && received && active != null && !initial.equals(active)) renewed = active;
                        else ambiguous = true;
                    } else {
                        rejected = true;
                        ambiguous |= !expired || !released(state, grant, initial, replacement);
                    }
                }
                case OWNERSHIP_REVOKED -> revoked |= event.claim().equals(owner);
                case CLAIM_ACQUIRED, TASK_REASSIGNED -> {
                    var next = event.claim().orElse(null);
                    if (next == null || next.ownershipId().equals(grant.ownershipId())) {
                        ambiguous |= !owner.equals(event.claim()) || event.type() == TASK_REASSIGNED;
                    } else {
                        ambiguous |= !expired || replacement != null && !replacement.equals(next);
                        replacement = next;
                    }
                }
                case TASK_SNAPSHOT_OBSERVED -> {
                    // An intermediate invalidation can prove later restoration, but cannot
                    // establish the order of the expiry check and heartbeat decision.
                    lost |= state.lease().filter(l -> l.grant().equals(grant) && l.status() == INVALIDATED).isPresent();
                    if (expired) ambiguous |= !released(state, grant, initial, replacement);
                    else ambiguous |= !Objects.equals(renewed == null ? initial : renewed, active);
                }
                case TASK_COMPLETED, EVENT_ID_COLLISION -> ambiguous = true;
                default -> { }
            }
            lost |= expired || revoked || replacement != null;
            if (expired && renewed != null) {
                return new InvariantResult(INVARIANT, FAIL, "The same lease revision was renewed and expired.", ids);
            }
        }
        var last = history.getLast();
        if (ambiguous || !started || !received || !finished || !decided
                || last.type() != TASK_SNAPSHOT_OBSERVED) return uncertain;
        var stored = last.taskSnapshot().orElseThrow();
        if (renewed != null && !revoked && renewed.equals(revision(stored, grant))) {
            return new InvariantResult(INVARIANT, PASS, "The renewal survived the original expiry check.", ids);
        }
        if (expired && revoked && rejected && released(stored, grant, initial, replacement)) {
            return new InvariantResult(INVARIANT, PASS, "The rejected heartbeat left the grant expired.", ids);
        }
        return uncertain;
    }
}
