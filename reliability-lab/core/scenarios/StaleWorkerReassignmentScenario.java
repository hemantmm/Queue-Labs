package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.events.ReliabilityEvent.Reassignment;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.invariants.Invariant;
import core.invariants.InvariantResult;
import core.model.*;
import core.model.TaskSnapshot.Lease;

import java.time.Duration;
import java.time.Instant;
import java.util.*;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.events.ReliabilityEvent.Reassignment.Effect.NO_EFFECT;
import static core.events.ReliabilityEvent.Reassignment.Effect.TRANSFERRED;
import static core.failures.FailureType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.OperationResult.Outcome.ACCEPTED;
import static core.model.TaskSnapshot.Lease.Status.*;
import static core.model.TaskState.*;
import static core.scenarios.DuplicateHeartbeatScenario.revision;

/** Probe the target with the exact lease observed before the original worker expired. */
public final class StaleWorkerReassignmentScenario {
    public static final String ID = "stale-worker-reassignment";
    public static final Invariant INVARIANT = new Invariant("INV-018", "Stale reassignment fencing",
            "An expired grant must not displace the replacement owner or invalidate its lease.");

    private StaleWorkerReassignmentScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        Objects.requireNonNull(task, "task");
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Attempt reassignment using the expired owner's original lease.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, LEASE_EXPIRY, TASK_OBSERVATION,
                        STALE_REASSIGNMENT, EVIDENCE_COLLECTION),
                Set.of(PAUSE_EXECUTION, SUPPRESS_HEARTBEATS),
                (run, adapter, recorder, controls) ->
                        new Experiment(run, task, timeout, adapter, recorder).execute(controls),
                INVARIANT, (history, supported) -> evaluate(history, task));
    }

    private record Experiment(ScenarioRun run, TaskHandle task, Duration timeout,
                              SystemAdapter adapter, EventRecorder recorder) {
        void execute(FailureInjector controls) throws InterruptedException {
            if (adapter.submitTask(run, task).outcome() != ACCEPTED) return;
            recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                    Optional.of(task), Optional.empty(), "Task accepted"));
            var original = acquire();
            if (original == null) return;
            var target = new FailureTarget(run, original.grant());
            var pause = controls.inject(PAUSE_EXECUTION, target);
            controls.inject(SUPPRESS_HEARTBEATS, target);
            if (!adapter.awaitLeaseExpiry(run, original.grant(), timeout)) return;
            var expired = adapter.observeTask(run, task);
            if (!expiredRevision(expired, original)) return;
            recorder.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.now(),
                    Optional.of(task), Optional.of(original.grant()), "Confirmed expiry of original revision", expired));

            var replacement = acquire();
            if (replacement == null || sameGrant(original.grant(), replacement.grant())) return;
            var before = observations();
            pause.close();
            var request = Reassignment.pending(UUID.randomUUID());
            recorder.record(ReliabilityEvent.reassignment(run, REASSIGNMENT_SUBMITTED, Instant.now(),
                    original.grant(), request, Optional.empty(), "Probe expired lease"));
            adapter.attemptReassignment(run, original, request.requestId(), timeout);
            var stored = adapter.observeTask(run, task);
            collect(before);
            boolean valid = stored != null && task.equals(stored.task());
            recorder.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                    Optional.of(task), Optional.empty(), valid ? "Independent final read" : "Read unavailable",
                    valid ? stored : new TaskSnapshot(task, UNKNOWN, Optional.empty(), Map.of(), Optional.empty())));
        }

        private Lease acquire() throws InterruptedException {
            var claim = adapter.awaitClaim(run, task, timeout).filter(c -> c.task().equals(task));
            if (claim.isEmpty()) return null;
            var stored = adapter.observeTask(run, task);
            if (revision(stored, claim.get()) == null) return null;
            recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                    Optional.of(task), claim, "Independent active lease read", stored));
            return stored.lease().orElseThrow();
        }

        private List<ReliabilityEvent> observations() {
            return adapter.eventsForRun(run).stream()
                    .filter(e -> e.belongsTo(run) && e.task().equals(Optional.of(task))).toList();
        }

        private void collect(List<ReliabilityEvent> before) {
            var seen = new HashMap<UUID, ReliabilityEvent>();
            var fresh = new LinkedHashMap<UUID, ReliabilityEvent>();
            var disputed = new HashSet<UUID>();
            for (var e : before) seen.putIfAbsent(e.eventId(), e);
            for (var e : observations()) {
                var prior = seen.putIfAbsent(e.eventId(), e);
                if (prior != null) {
                    if (!prior.equals(e)) disputed.add(e.eventId());
                    continue;
                }
                switch (e.type()) {
                    case REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED, OWNERSHIP_REVOKED, CLAIM_ACQUIRED,
                         TASK_REASSIGNED, TASK_SNAPSHOT_OBSERVED, TASK_COMPLETED, EVENT_ID_COLLISION ->
                            fresh.put(e.eventId(), e);
                    default -> { }
                }
            }
            disputed.forEach(fresh::remove);
            fresh.values().forEach(recorder::record);
            if (!disputed.isEmpty()) recorder.record(ReliabilityEvent.create(run, EVENT_ID_COLLISION, Instant.now(),
                    Optional.of(task), Optional.empty(), "Excluded disputed IDs " + disputed));
        }
    }

    private static boolean sameGrant(Claim a, Claim b) {
        return a.ownershipId().equals(b.ownershipId());
    }

    private static boolean invalidated(TaskSnapshot stored, Lease expected) {
        return stored != null && stored.lease().filter(l -> l.status() == INVALIDATED
                && l.grant().equals(expected.grant()) && l.revision().equals(expected.revision())).isPresent();
    }

    private static boolean expiredRevision(TaskSnapshot state, Lease original) {
        return invalidated(state, original)
                && state.activeClaim().filter(c -> sameGrant(c, original.grant())).isEmpty();
    }

    private static boolean active(TaskSnapshot stored, Lease expected) {
        return expected.revision().equals(revision(stored, expected.grant()));
    }

    private static Lease acquired(ReliabilityEvent event) {
        if (event.type() != CLAIM_ACQUIRED || event.claim().isEmpty()) return null;
        var state = event.taskSnapshot().orElse(null);
        return revision(state, event.claim().get()) == null ? null : state.lease().orElseThrow();
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskHandle task) {
        var history = events.stream().filter(e -> e.task().equals(Optional.of(task))).toList();
        var ids = history.stream().map(ReliabilityEvent::eventId).toList();
        var uncertain = new InvariantResult(INVARIANT, INCONCLUSIVE,
                "Need exact expiry, active replacement, correlated target decision and independent final lease.", ids);
        if (history.size() < 5 || history.getFirst().type() != TASK_SUBMITTED) return uncertain;
        var original = acquired(history.get(1));
        var expiry = history.get(2);
        var replacement = acquired(history.get(3));
        var probe = history.get(4);
        if (original == null || replacement == null || sameGrant(original.grant(), replacement.grant())
                || expiry.type() != OWNERSHIP_REVOKED || !expiry.claim().equals(Optional.of(original.grant()))
                || !expiredRevision(expiry.taskSnapshot().orElse(null), original)
                || probe.type() != REASSIGNMENT_SUBMITTED || !probe.claim().equals(expiry.claim())
                || probe.reassignment().isEmpty() || probe.reassignment().get().deliveryId().isPresent()) return uncertain;

        var request = probe.reassignment().get().requestId();
        var last = history.getLast();
        var stored = last.type() == TASK_SNAPSHOT_OBSERVED ? last.taskSnapshot().orElse(null) : null;
        boolean received = false, decided = false, ambiguous = false;
        for (var event : history.subList(5, history.size())) {
            var state = event.taskSnapshot().orElse(null);
            var attempt = event.reassignment().filter(a -> a.requestId().equals(request) && a.deliveryId().isEmpty());
            switch (event.type()) {
                case REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED -> {
                    if (attempt.isEmpty() || !event.claim().equals(probe.claim())) {
                        ambiguous = true;
                        continue;
                    }
                    if (event.type() == REASSIGNMENT_STARTED) {
                        boolean validStart = active(state, replacement);
                        ambiguous |= received || decided || !validStart;
                        received |= validStart;
                    } else {
                        ambiguous |= !received || decided;
                        decided = true;
                        var effect = attempt.get();
                        if (received && invalidated(state, replacement)) {
                            return new InvariantResult(INVARIANT, FAIL, "Stale reassignment invalidated the replacement lease.", ids);
                        }
                        if (received && effect.effect() == TRANSFERRED) {
                            var next = effect.replacement().orElseThrow();
                            if (!sameGrant(next, replacement.grant())
                                    && (revision(state, next) != null || revision(stored, next) != null)) {
                                return new InvariantResult(INVARIANT, FAIL, "Stale reassignment established another owner.", ids);
                            }
                        }
                        ambiguous |= effect.effect() != NO_EFFECT || !active(state, replacement);
                    }
                }
                case OWNERSHIP_REVOKED -> {
                    if (received && attempt.isPresent() && event.claim().equals(Optional.of(replacement.grant()))) {
                        return new InvariantResult(INVARIANT, FAIL, "Stale reassignment revoked the replacement grant.", ids);
                    }
                    ambiguous = true;
                    continue;
                }
                case CLAIM_ACQUIRED, TASK_REASSIGNED -> {
                    if (event.claim().filter(c -> sameGrant(c, original.grant())).isPresent()) {
                        return new InvariantResult(INVARIANT, FAIL, "The original grant was restored.", ids);
                    }
                    ambiguous |= !event.claim().equals(Optional.of(replacement.grant()));
                    ambiguous |= state != null && !active(state, replacement);
                }
                case TASK_SNAPSHOT_OBSERVED -> ambiguous |= !active(state, replacement);
                default -> ambiguous = true;
            }
            if (state == null) continue;
            var owner = state.activeClaim().orElse(null);
            var lease = state.lease().filter(l -> l.status() == ACTIVE).orElse(null);
            if (owner != null && sameGrant(owner, original.grant())
                    || lease != null && sameGrant(lease.grant(), original.grant())) {
                return new InvariantResult(INVARIANT, FAIL, "The expired grant became active again.", ids);
            }
            if (inconsistent(state, owner, lease)) {
                return new InvariantResult(INVARIANT, FAIL, "Task state and active ownership disagree.", ids);
            }
        }
        if (!received || !decided || ambiguous || !active(stored, replacement)) return uncertain;
        return new InvariantResult(INVARIANT, PASS, "Stale reassignment had no effect on the active replacement lease.", ids);
    }

    private static boolean inconsistent(TaskSnapshot state, Claim owner, Lease activeLease) {
        return switch (state.state()) {
            case SUCCEEDED, FAILED, CANCELLED -> owner != null || activeLease != null;
            case RUNNING -> activeLease != null
                    ? owner == null || !sameGrant(owner, activeLease.grant())
                    : owner != null && state.lease().filter(l -> sameGrant(l.grant(), owner)).isPresent();
            default -> false;
        };
    }
}
