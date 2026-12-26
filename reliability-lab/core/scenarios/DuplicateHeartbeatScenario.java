package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.invariants.Invariant;
import core.invariants.InvariantResult;
import core.model.Claim;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.OperationResult.Outcome.ACCEPTED;
import static core.model.TaskSnapshot.Lease.Status.ACTIVE;
import static core.model.TaskState.RUNNING;

/** Replay one heartbeat sequentially. Each call has its own evidence window and independent lease read. */
public final class DuplicateHeartbeatScenario {
    public static final String ID = "duplicate-heartbeat";
    public static final Invariant INVARIANT = new Invariant("INV-011", "Duplicate heartbeat idempotency",
            "Repeated delivery of one heartbeat under one ownership grant must renew the lease at most once.");

    private DuplicateHeartbeatScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        return new Scenario(ID, "Deliver the same heartbeat twice and compare the observed lease revisions.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, HEARTBEAT_SUBMISSION, EVIDENCE_COLLECTION),
                action(task, timeout, 2, Probe::submit), INVARIANT, (events, supported) -> evaluate(events, task));
    }

    /** Sequential replay has two observation windows. Concurrent replay shares a single window. */
    @FunctionalInterface
    interface Window {
        void deliver(Probe probe) throws InterruptedException;
    }

    record Probe(ScenarioRun run, SystemAdapter adapter, Claim grant, UUID request, Duration timeout,
                 EventRecorder history) {
        void submit() throws InterruptedException {
            history.record(ReliabilityEvent.heartbeat(run, HEARTBEAT_SUBMITTED, Instant.now(), grant, request,
                    Optional.empty(), "Deliver heartbeat"));
            adapter.submitHeartbeat(run, grant, request, timeout);
        }
    }

    static Scenario.Action action(TaskHandle task, Duration timeout, int windows, Window window) {
        Objects.requireNonNull(task, "task");
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return (run, adapter, recorder) -> execute(run, task, timeout, adapter, recorder, windows, window);
    }

    private static void execute(ScenarioRun run, TaskHandle task, Duration timeout,
                                SystemAdapter adapter, EventRecorder recorder, int windows, Window window)
            throws InterruptedException {
        if (adapter.submitTask(run, task).outcome() != ACCEPTED) return;
        recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                Optional.of(task), Optional.empty(), "Task accepted"));
        var grant = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task())).orElse(null);
        if (grant == null) return;
        var initial = adapter.observeTask(run, task);
        if (revision(initial, grant) == null) return;
        recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                Optional.of(task), Optional.of(grant), "Active lease before delivery", initial));

        var request = UUID.randomUUID();
        var seen = new HashMap<UUID, ReliabilityEvent>();
        var disputed = new HashSet<UUID>();
        var staged = new EventRecorder();
        var probe = new Probe(run, adapter, grant, request, timeout, staged);
        for (var event : adapter.eventsForRun(run)) {
            if (event.belongsTo(run) && event.task().equals(Optional.of(task))) seen.putIfAbsent(event.eventId(), event);
        }
        for (int i = 1; i <= windows; i++) {
            window.deliver(probe);
            var stored = adapter.observeTask(run, task);
            for (var event : adapter.eventsForRun(run)) {
                if (!event.belongsTo(run) || !event.task().equals(Optional.of(task))) continue;
                var prior = seen.putIfAbsent(event.eventId(), event);
                if (prior != null) {
                    if (!prior.equals(event) && disputed.add(event.eventId())) {
                        staged.record(ReliabilityEvent.create(run, EVENT_ID_COLLISION, Instant.now(),
                                Optional.of(task), Optional.empty(), "Excluded disputed ID " + event.eventId()));
                    }
                    continue;
                }
                switch (event.type()) {
                    case HEARTBEAT_RECEIVED, HEARTBEAT_REJECTED, HEARTBEAT_ACCEPTED -> {
                        // A competing renewal on this grant can make an intervening change unattributable.
                        if (event.claim().equals(Optional.of(grant)) && (event.type() == HEARTBEAT_ACCEPTED
                                || event.heartbeatRequestId().equals(Optional.of(request)))) staged.record(event);
                    }
                    case OWNERSHIP_REVOKED, CLAIM_ACQUIRED, TASK_REASSIGNED, TASK_COMPLETED, EVENT_ID_COLLISION ->
                            staged.record(event);
                    default -> { }
                }
            }
            if (stored != null && task.equals(stored.task())) {
                staged.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                        Optional.of(task), Optional.empty(), "Independent lease read after window " + i, stored));
            }
        }
        // A later observation can dispute a previously staged ID.
        staged.events().stream().filter(e -> !disputed.contains(e.eventId())).forEach(recorder::record);
    }

    static String revision(TaskSnapshot snapshot, Claim grant) {
        if (snapshot == null || snapshot.state() != RUNNING || !snapshot.activeClaim().equals(Optional.of(grant))) {
            return null;
        }
        return snapshot.lease().filter(l -> l.status() == ACTIVE && l.grant().equals(grant))
                .map(TaskSnapshot.Lease::revision).orElse(null);
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskHandle task) {
        var history = events.stream().filter(e -> e.task().equals(Optional.of(task))).toList();
        var ids = history.stream().map(ReliabilityEvent::eventId).toList();
        var uncertain = new InvariantResult(INVARIANT, INCONCLUSIVE,
                "Need two correlated deliveries, one attributable renewal and consistent independent lease reads.", ids);
        if (history.size() < 4 || history.getFirst().type() != TASK_SUBMITTED
                || history.get(1).type() != CLAIM_ACQUIRED) return uncertain;
        var grant = history.get(1).claim().orElse(null);
        if (grant == null) return uncertain;
        var initial = revision(history.get(1).taskSnapshot().orElse(null), grant);
        if (initial == null) return uncertain;

        var request = history.get(2).heartbeatRequestId();
        var deliveries = new ArrayList<Delivery>();
        for (var event : history.subList(2, history.size())) {
            if (event.type() == HEARTBEAT_SUBMITTED) {
                if (request.isEmpty() || !event.heartbeatRequestId().equals(request)
                        || !event.claim().equals(Optional.of(grant))) return uncertain;
                deliveries.add(new Delivery());
            } else {
                if (deliveries.isEmpty()) return uncertain;
                deliveries.getLast().observe(event, grant, request.orElseThrow());
            }
        }
        if (deliveries.size() != 2) return uncertain;
        var first = deliveries.getFirst();
        var replay = deliveries.getLast();
        // Only request-linked receipt and acceptance snapshots establish a renewal.
        // A collision elsewhere or a missing independent read cannot erase two proven changes.
        if (first.renewal != null && replay.renewal != null && first.renewal.equals(replay.before)
                && !first.before.equals(replay.renewal)) {
            return new InvariantResult(INVARIANT, FAIL, "The same heartbeat renewed the lease twice.", ids);
        }
        long renewals = deliveries.stream().filter(d -> d.renewal != null).count();
        if (renewals != 1 || !first.consistentWith(initial) || !replay.consistentWith(first.after)) return uncertain;
        return new InvariantResult(INVARIANT, PASS, "Two deliveries produced one confirmed lease renewal.", ids);
    }

    private static final class Delivery {
        private String before;
        private String after;
        private String stored;
        private String renewal;
        private boolean ambiguous;
        private boolean competing;
        private int receipts;
        private int decisions;

        void observe(ReliabilityEvent event, Claim grant, UUID request) {
            String revision = revision(event.taskSnapshot().orElse(null), grant);
            switch (event.type()) {
                case HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED, HEARTBEAT_REJECTED -> {
                    if (!event.claim().equals(Optional.of(grant))) return;
                    if (!event.heartbeatRequestId().equals(Optional.of(request))) {
                        if (event.type() == HEARTBEAT_ACCEPTED && receipts > 0 && renewal == null) competing = true;
                        return;
                    }
                    if (event.type() == HEARTBEAT_RECEIVED) {
                        if (++receipts == 1) before = revision;
                        else if (!Objects.equals(before, revision)) competing = true;
                        return;
                    }
                    decisions++;
                    if (receipts == 0) return;
                    after = revision;
                    // Additional decisions cannot erase a confirmed, request-specific change.
                    if (event.type() == HEARTBEAT_ACCEPTED && !competing && renewal == null
                            && before != null && after != null && !before.equals(after)) {
                        renewal = after;
                    }
                }
                case TASK_SNAPSHOT_OBSERVED -> stored = revision;
                case CLAIM_ACQUIRED -> ambiguous |= !event.claim().equals(Optional.of(grant));
                case OWNERSHIP_REVOKED, TASK_REASSIGNED, TASK_COMPLETED, EVENT_ID_COLLISION -> ambiguous = true;
                default -> { }
            }
        }

        boolean consistentWith(String previous) {
            return !ambiguous && !competing && receipts == 1 && decisions == 1 && previous.equals(before)
                    && after != null && after.equals(stored) && (renewal != null || before.equals(after));
        }
    }
}
