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

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.OperationResult.Outcome.ACCEPTED;
import static core.model.TaskSnapshot.Lease.Status.*;
import static core.model.TaskState.*;
import static core.scenarios.DuplicateHeartbeatScenario.revision;

/** Deliver one reassignment twice, reading the stored owner and lease after each delivery. */
public final class DuplicateWorkerReassignmentScenario {
    public static final String ID = "duplicate-worker-reassignment";
    public static final Invariant INVARIANT = new Invariant("INV-017", "Reassignment idempotency",
            "Replaying one reassignment against the same grant must establish at most one replacement owner.");

    private DuplicateWorkerReassignmentScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        Objects.requireNonNull(task, "task");
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Deliver the same reassignment twice under the original lease.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, REASSIGNMENT_REPLAY, EVIDENCE_COLLECTION),
                (run, adapter, recorder) -> execute(run, task, adapter, recorder, timeout),
                INVARIANT, (events, supported) -> evaluate(events, task));
    }

    private static void execute(ScenarioRun run, TaskHandle task, SystemAdapter adapter,
                                EventRecorder recorder, Duration timeout) throws InterruptedException {
        if (adapter.submitTask(run, task).outcome() != ACCEPTED) return;
        recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                Optional.of(task), Optional.empty(), "Submission accepted"));
        var owner = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task())).orElse(null);
        if (owner == null) return;
        var initial = adapter.observeTask(run, task);
        if (revision(initial, owner) == null) return;
        recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                Optional.of(task), Optional.of(owner), "Original active lease", initial));

        var original = initial.lease().orElseThrow();
        var request = UUID.randomUUID();
        var seen = new HashMap<UUID, ReliabilityEvent>();
        var disputed = new HashSet<UUID>();
        var staged = new ArrayList<ReliabilityEvent>();
        for (var event : adapter.eventsForRun(run)) {
            if (event.belongsTo(run) && event.task().equals(Optional.of(task))) seen.putIfAbsent(event.eventId(), event);
        }
        for (int i = 1; i <= 2; i++) {
            var delivery = UUID.randomUUID();
            staged.add(ReliabilityEvent.reassignment(run, REASSIGNMENT_SUBMITTED, Instant.now(),
                    owner, Reassignment.pending(request, delivery), Optional.empty(), "Delivery " + i));
            adapter.attemptReassignment(run, original, request, delivery, timeout);
            var stored = adapter.observeTask(run, task);
            for (var event : adapter.eventsForRun(run)) {
                if (!event.belongsTo(run) || !event.task().equals(Optional.of(task))) continue;
                var prior = seen.putIfAbsent(event.eventId(), event);
                if (prior != null) {
                    if (!prior.equals(event) && disputed.add(event.eventId())) {
                        staged.add(ReliabilityEvent.create(run, EVENT_ID_COLLISION, Instant.now(),
                                Optional.of(task), Optional.empty(), "Excluded disputed ID " + event.eventId()));
                    }
                    continue;
                }
                switch (event.type()) {
                    case REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED, OWNERSHIP_REVOKED, TASK_REASSIGNED,
                         CLAIM_ACQUIRED, TASK_SNAPSHOT_OBSERVED, TASK_COMPLETED, EVENT_ID_COLLISION -> staged.add(event);
                    default -> { }
                }
            }
            // Always close the window with our own read. A finish snapshot cannot substitute for it.
            boolean valid = stored != null && task.equals(stored.task());
            staged.add(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                    Optional.of(task), Optional.empty(), valid ? "Independent read " + i : "Read unavailable",
                    valid ? stored : new TaskSnapshot(task, UNKNOWN, Optional.empty(), Map.of(), Optional.empty())));
        }
        // The second poll may dispute evidence from the first delivery.
        staged.stream().filter(e -> !disputed.contains(e.eventId())).forEach(recorder::record);
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskHandle task) {
        var history = events.stream().filter(e -> e.task().equals(Optional.of(task))).toList();
        var ids = history.stream().map(ReliabilityEvent::eventId).toList();
        var uncertain = new InvariantResult(INVARIANT, INCONCLUSIVE,
                "Need two distinct deliveries of one request, attributable effects and independent lease reads.", ids);
        if (history.size() < 2 || history.getFirst().type() != TASK_SUBMITTED
                || history.get(1).type() != CLAIM_ACQUIRED) return uncertain;
        var original = history.get(1).claim().orElse(null);
        var before = history.get(1).taskSnapshot().orElse(null);
        if (original == null || revision(before, original) == null) return uncertain;

        var deliveries = new ArrayList<Delivery>();
        var seen = new HashSet<UUID>();
        var evidence = new Evidence(original);
        for (var event : history.subList(2, history.size())) {
            if (event.type() == REASSIGNMENT_SUBMITTED) {
                var attempt = event.reassignment().orElseThrow();
                if (!event.claim().equals(Optional.of(original)) || attempt.deliveryId().isEmpty()
                        || !seen.add(attempt.deliveryId().get())
                        || !deliveries.isEmpty() && !attempt.requestId().equals(deliveries.getFirst().sent.requestId())) {
                    return uncertain;
                }
                deliveries.add(new Delivery(attempt));
            } else {
                if (deliveries.isEmpty()) return uncertain;
                deliveries.getLast().events.add(event);
            }
        }
        if (deliveries.size() != 2) return uncertain;
        for (var delivery : deliveries) {
            before = evidence.check(delivery, before);
            if (evidence.violation != null) return new InvariantResult(INVARIANT, FAIL, evidence.violation, ids);
        }
        if (evidence.ambiguous) return uncertain;
        return new InvariantResult(INVARIANT, PASS, evidence.transferred == null
                ? "Both deliveries left the original lease active."
                : "Exactly one transfer established the active replacement.", ids);
    }

    private record Delivery(Reassignment sent, List<ReliabilityEvent> events) {
        Delivery(Reassignment sent) { this(sent, new ArrayList<>()); }
    }

    private static final class Evidence {
        final Claim original;
        Claim transferred;
        boolean ambiguous, replacementConfirmed;
        String violation;

        Evidence(Claim original) { this.original = original; }

        TaskSnapshot check(Delivery delivery, TaskSnapshot before) {
            var events = delivery.events;
            if (events.isEmpty() || events.getLast().type() != TASK_SNAPSHOT_OBSERVED) {
                ambiguous = true;
                return null;
            }
            var after = events.getLast().taskSnapshot().orElseThrow();
            boolean started = false, revoked = false, finished = false;
            boolean confirmsTransfer = false;
            for (var event : events.subList(0, events.size() - 1)) {
                var state = event.taskSnapshot().orElse(null);
                switch (event.type()) {
                    case REASSIGNMENT_STARTED, REASSIGNMENT_FINISHED, OWNERSHIP_REVOKED -> {
                        var attempt = event.reassignment().orElse(null);
                        if (attempt == null || !event.claim().equals(Optional.of(original))
                                || !attempt.requestId().equals(delivery.sent.requestId())
                                || !attempt.deliveryId().equals(delivery.sent.deliveryId())) {
                            ambiguous = true;
                            continue;
                        }
                        if (event.type() == REASSIGNMENT_STARTED) {
                            ambiguous |= started || finished || !sameLease(before, state);
                            started = true;
                        } else if (event.type() == OWNERSHIP_REVOKED) {
                            ambiguous |= !started || revoked || finished;
                            revoked = true;
                        } else {
                            ambiguous |= !started || finished;
                            finished = true;
                            confirmsTransfer |= checkEffect(attempt, before, state, after, revoked);
                        }
                    }
                    case TASK_SNAPSHOT_OBSERVED -> ambiguous |= !sameLease(before, state) && !sameLease(after, state);
                    case CLAIM_ACQUIRED, TASK_REASSIGNED -> {
                        if (event.claim().isPresent()) observeOwner(event.claim().get());
                        ambiguous |= !event.claim().equals(after.activeClaim()) || event.claim().isEmpty();
                        ambiguous |= event.type() == TASK_REASSIGNED && sameLease(before, after);
                        ambiguous |= state != null && !state.activeClaim().equals(event.claim());
                    }
                    default -> ambiguous = true;
                }
                observeState(state);
            }
            observeState(after);
            // Only observations after this independent read can establish restoration.
            replacementConfirmed |= confirmsTransfer;
            ambiguous |= !started || !finished;
            return after;
        }

        // Check every finish so a later disputed decision cannot erase an observed transfer.
        private boolean checkEffect(Reassignment finish, TaskSnapshot before, TaskSnapshot result,
                                    TaskSnapshot after, boolean revoked) {
            if (finish.effect() == Reassignment.Effect.UNKNOWN) {
                ambiguous = true;
                return false;
            }
            if (finish.effect() == Reassignment.Effect.NO_EFFECT) {
                ambiguous |= revoked || !sameLease(before, result) || !sameLease(before, after);
                return false;
            }
            var next = finish.replacement().orElseThrow();
            if (result == null || result.state() != RUNNING || !result.activeClaim().equals(Optional.of(next))
                    || next.ownershipId().equals(original.ownershipId())) {
                ambiguous = true;
                return false;
            }
            boolean confirmed = revision(after, next) != null;
            // A finish can independently show a second active grant even when the final read is missing.
            if (confirmed || revision(result, next) != null) {
                if (transferred != null && !transferred.ownershipId().equals(next.ownershipId())) {
                    violation = "The same request established two distinct replacement grants.";
                }
                // A repeated report naming one grant cannot establish a second transfer.
                ambiguous |= transferred != null;
                transferred = next;
            }
            var previous = before == null ? null : before.lease().orElse(null);
            boolean released = previous != null && (revoked && previous.grant().equals(original)
                    || result.lease().filter(l -> l.status() == INVALIDATED && l.grant().equals(previous.grant())
                    && l.revision().equals(previous.revision())).isPresent());
            ambiguous |= !confirmed || !released;
            if (result.lease().filter(l -> l.status() == ACTIVE).isPresent()) ambiguous |= !sameLease(result, after);
            return confirmed;
        }

        private void observeOwner(Claim owner) {
            if (owner.ownershipId().equals(original.ownershipId())) {
                if (replacementConfirmed) violation = "The original grant became active after replacement.";
                else if (transferred != null) ambiguous = true;
            } else if (!owner.equals(transferred)) {
                ambiguous = true;
            }
        }

        private void observeState(TaskSnapshot state) {
            if (state == null) return;
            var owner = state.activeClaim().orElse(null);
            var lease = state.lease().orElse(null);
            boolean active = lease != null && lease.status() == ACTIVE;
            if (state.state() == SUCCEEDED || state.state() == FAILED || state.state() == CANCELLED) {
                if (owner != null || active) violation = "Terminal task retained active ownership.";
            } else if (state.state() == RUNNING) {
                if (owner != null) observeOwner(owner);
                if (active && (owner == null || !lease.grant().ownershipId().equals(owner.ownershipId()))) {
                    violation = "Active lease has no matching owner.";
                } else if (lease != null && lease.status() == INVALIDATED && lease.grant().equals(owner)) {
                    violation = "Active owner has an invalidated lease.";
                }
            }
        }

        private static boolean sameLease(TaskSnapshot a, TaskSnapshot b) {
            if (a == null || b == null || a.activeClaim().isEmpty()) return false;
            var owner = a.activeClaim().get();
            var rev = revision(a, owner);
            return rev != null && rev.equals(revision(b, owner));
        }
    }
}
