package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.invariants.Invariant;
import core.invariants.InvariantResult;
import core.invariants.SupersededHeartbeatEvaluator;
import core.model.Claim;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.failures.FailureType.PAUSE_EXECUTION;
import static core.failures.FailureType.SUPPRESS_HEARTBEATS;
import static core.invariants.InvariantStatus.*;
import static core.model.OperationResult.Outcome.ACCEPTED;
import static core.model.TaskSnapshot.Lease.Status.ACTIVE;
import static core.model.TaskSnapshot.Lease.Status.INVALIDATED;
import static core.model.TaskState.RUNNING;
import static core.model.TaskState.UNKNOWN;

/** Exercise one manual heartbeat while automatic heartbeats from the expired grant remain suppressed. */
public final class StaleHeartbeatScenario {
    public static final String ID = "stale-heartbeat-after-lease-expiry";
    public static final Invariant INVARIANT = new Invariant("INV-010", "Stale heartbeat fencing",
            "An expired grant's heartbeat must neither renew it nor disturb the replacement lease.");

    private StaleHeartbeatScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        Objects.requireNonNull(task, "task");
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Probe a reclaimed task with a heartbeat from its expired grant.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, LEASE_EXPIRY, TASK_OBSERVATION,
                        EVIDENCE_COLLECTION, HEARTBEAT_SUBMISSION),
                Set.of(PAUSE_EXECUTION, SUPPRESS_HEARTBEATS),
                (run, adapter, recorder, controls) ->
                        new Experiment(run, task, timeout, adapter, recorder).execute(controls),
                INVARIANT, (events, supported) -> evaluate(events, task));
    }

    private record Experiment(ScenarioRun run, TaskHandle task, Duration timeout,
                              SystemAdapter adapter, EventRecorder recorder) {
        void execute(FailureInjector controls) throws InterruptedException {
            if (adapter.submitTask(run, task).outcome() != ACCEPTED) return;
            recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                    Optional.of(task), Optional.empty(), "Task accepted"));
            var original = runningGrant();
            if (original == null) return;

            var target = new FailureTarget(run, original);
            var pause = controls.inject(PAUSE_EXECUTION, target);
            controls.inject(SUPPRESS_HEARTBEATS, target);
            if (!adapter.awaitLeaseExpiry(run, original, timeout)) return;
            recorder.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.now(),
                    Optional.of(task), Optional.of(original), "Lease expiry confirmed"));
            var replacement = runningGrant();
            if (replacement == null || original.ownershipId().equals(replacement.ownershipId())) return;

            pause.close();
            var before = observations();
            var request = UUID.randomUUID();
            recorder.record(ReliabilityEvent.heartbeat(run, HEARTBEAT_SUBMITTED, Instant.now(),
                    original, request, Optional.empty(), "Probe expired grant"));
            adapter.submitHeartbeat(run, original, request, timeout);
            var stored = adapter.observeTask(run, task);
            collect(before, original, request);
            boolean valid = stored != null && task.equals(stored.task());
            recorder.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                    Optional.of(task), Optional.empty(), valid ? "Independent final read" : "Final read unavailable",
                    valid ? stored : new TaskSnapshot(task, UNKNOWN, Optional.empty(), Map.of(), Optional.empty())));
        }

        private Claim runningGrant() throws InterruptedException {
            var grant = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task()));
            if (grant.isEmpty()) return null;
            var stored = adapter.observeTask(run, task);
            if (stored == null || stored.state() != RUNNING || !stored.activeClaim().equals(grant)) return null;
            if (stored.lease().isPresent() && !activeLease(stored, grant.get())) return null;
            recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                    Optional.of(task), grant, "Running grant confirmed", stored));
            return grant.get();
        }

        private List<ReliabilityEvent> observations() {
            return adapter.eventsForRun(run).stream()
                    .filter(e -> e.belongsTo(run) && task.equals(e.task().orElse(null))).toList();
        }

        private void collect(List<ReliabilityEvent> before, Claim original, UUID request) {
            var seen = new HashMap<UUID, ReliabilityEvent>();
            var fresh = new LinkedHashMap<UUID, ReliabilityEvent>();
            var disputed = new HashSet<UUID>();
            for (var event : before) seen.putIfAbsent(event.eventId(), event);
            for (var event : observations()) {
                var prior = seen.putIfAbsent(event.eventId(), event);
                if (prior != null) {
                    if (!prior.equals(event)) disputed.add(event.eventId());
                    continue;
                }
                boolean relevant = switch (event.type()) {
                    case HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED, HEARTBEAT_REJECTED ->
                            event.claim().filter(original::equals).isPresent()
                                    && event.heartbeatRequestId().filter(request::equals).isPresent();
                    case CLAIM_ACQUIRED, OWNERSHIP_REVOKED, TASK_REASSIGNED, TASK_COMPLETED,
                         TASK_SNAPSHOT_OBSERVED, EVENT_ID_COLLISION -> true;
                    default -> false;
                };
                if (relevant) fresh.put(event.eventId(), event);
            }
            disputed.forEach(fresh::remove);
            fresh.values().forEach(recorder::record);
            if (!disputed.isEmpty()) {
                recorder.record(ReliabilityEvent.create(run, EVENT_ID_COLLISION, Instant.now(),
                        Optional.of(task), Optional.empty(), "Excluded disputed IDs " + disputed));
            }
        }
    }

    private static boolean activeLease(TaskSnapshot snapshot, Claim grant) {
        return snapshot.lease().filter(l -> l.status() == ACTIVE && l.grant().equals(grant)).isPresent();
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskHandle task) {
        var history = events.stream().filter(e -> task.equals(e.task().orElse(null))).toList();
        var ids = history.stream().map(ReliabilityEvent::eventId).toList();
        var uncertain = new InvariantResult(INVARIANT, INCONCLUSIVE,
                "Need confirmed expiry, a correlated receipt and decision, and an unchanged active replacement lease.", ids);
        // The action records the handoff before importing observations from the probe window.
        if (history.size() < 5 || history.getFirst().type() != TASK_SUBMITTED) return uncertain;
        var original = history.get(1);
        var expiry = history.get(2);
        var replacement = history.get(3);
        var probe = history.get(4);
        if (!running(original) || !running(replacement) || expiry.type() != OWNERSHIP_REVOKED
                || !expiry.claim().equals(original.claim()) || probe.type() != HEARTBEAT_SUBMITTED
                || !probe.claim().equals(original.claim()) || probe.heartbeatRequestId().isEmpty()) return uncertain;
        var old = original.claim().orElseThrow();
        var current = replacement.claim().orElseThrow();
        if (old.ownershipId().equals(current.ownershipId())) return uncertain;
        var baseline = replacement.taskSnapshot().orElseThrow();

        int receipts = 0, decisions = 0;
        boolean ambiguous = false;
        boolean ownershipChanged = false;
        for (var event : history.subList(5, history.size())) {
            boolean afterReceipt = receipts > 0;
            switch (event.type()) {
                case HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED, HEARTBEAT_REJECTED -> {
                    if (!event.claim().equals(original.claim())
                            || !event.heartbeatRequestId().equals(probe.heartbeatRequestId())) return uncertain;
                    // Additional receipts or decisions cannot undo a confirmed stale renewal.
                    if (afterReceipt && event.type() == HEARTBEAT_ACCEPTED) {
                        return new InvariantResult(INVARIANT, FAIL, "The target received and accepted a stale heartbeat.", ids);
                    }
                    if (event.type() == HEARTBEAT_RECEIVED) receipts++;
                    else decisions++;
                }
                case EVENT_ID_COLLISION -> ambiguous = true;
                case TASK_COMPLETED, TASK_REASSIGNED -> ownershipChanged = true;
                case CLAIM_ACQUIRED -> {
                    if (afterReceipt && !ownershipChanged && event.claim().equals(original.claim())) {
                        return new InvariantResult(INVARIANT, FAIL, "The expired grant was restored.", ids);
                    }
                    ownershipChanged |= !event.claim().equals(replacement.claim());
                }
                case OWNERSHIP_REVOKED -> {
                    if (afterReceipt && !ownershipChanged && event.claim().equals(replacement.claim())) {
                        return new InvariantResult(INVARIANT, FAIL, "The replacement lease was revoked.", ids);
                    }
                    ownershipChanged |= !event.claim().equals(original.claim());
                }
                default -> { }
            }
            var state = event.taskSnapshot().orElse(null);
            if (state == null) continue;
            // Receipt snapshots are pre-processing evidence, never effects of this heartbeat.
            if (!afterReceipt || event.type() == HEARTBEAT_RECEIVED) {
                ownershipChanged |= state.lease().isPresent() && !activeLease(state, current);
            } else if (!ownershipChanged) {
                if ((state.state() == RUNNING && state.activeClaim().equals(original.claim())) || activeLease(state, old)) {
                    return new InvariantResult(INVARIANT, FAIL, "The expired grant became active again.", ids);
                }
                if (activeLease(baseline, current) && state.lease()
                        .filter(l -> l.grant().equals(current) && l.status() == INVALIDATED).isPresent()) {
                    return new InvariantResult(INVARIANT, FAIL, "The replacement lease was invalidated.", ids);
                }
            }
            ownershipChanged |= state.state() != RUNNING || !state.activeClaim().equals(replacement.claim());
            ambiguous |= state.lease().isPresent() && !state.lease().equals(baseline.lease());
        }

        // INV-002 correlates by grant. Only delegate a single unambiguous request to it.
        if (receipts != 1 || decisions != 1) return uncertain;
        var fencing = new SupersededHeartbeatEvaluator().evaluate(history, true);
        if (fencing.status() == FAIL) {
            return new InvariantResult(INVARIANT, FAIL, fencing.explanation(), ids);
        }
        var last = history.getLast();
        if (ambiguous || ownershipChanged || fencing.status() != PASS || !activeLease(baseline, current)
                || last.type() != TASK_SNAPSHOT_OBSERVED
                || !last.taskSnapshot().orElseThrow().lease().equals(baseline.lease())) return uncertain;
        return new InvariantResult(INVARIANT, PASS,
                "The stale heartbeat was rejected and the replacement lease remains active and unchanged.", ids);
    }

    private static boolean running(ReliabilityEvent event) {
        return event.type() == CLAIM_ACQUIRED && event.claim().isPresent()
                && event.taskSnapshot().filter(s -> s.state() == RUNNING && s.activeClaim().equals(event.claim())).isPresent();
    }
}
