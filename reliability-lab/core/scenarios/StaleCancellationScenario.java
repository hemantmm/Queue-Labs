package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.invariants.Invariant;
import core.invariants.InvariantResult;
import core.model.Claim;
import core.model.CompletionRequest;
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
import static core.model.TaskState.*;

/** Exercise cancellation fencing after confirmed lease expiry and reacquisition. */
public final class StaleCancellationScenario {
    public static final String ID = "stale-cancellation-after-lease-expiry";
    public static final Invariant INVARIANT = new Invariant("INV-009", "Stale cancellation fencing",
            "Cancellation under a superseded grant must preserve the replacement owner's task.");

    private StaleCancellationScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        Objects.requireNonNull(task, "task");
        if (!Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Attempt cancellation with the original grant after lease expiry.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, LEASE_EXPIRY, TASK_OBSERVATION,
                        CANCELLATION_SUBMISSION, EVIDENCE_COLLECTION),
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
                    Optional.of(task), Optional.empty(), "Submission accepted"));
            var original = runningGrant();
            if (original == null) return;

            var target = new FailureTarget(run, original);
            var pause = controls.inject(PAUSE_EXECUTION, target);
            controls.inject(SUPPRESS_HEARTBEATS, target);
            if (!adapter.awaitLeaseExpiry(run, original, timeout)) return;
            recorder.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.now(),
                    Optional.of(task), Optional.of(original), "Lease expiry confirmed"));

            var replacement = runningGrant();
            if (replacement == null || replacement.ownershipId().equals(original.ownershipId())) return;

            // Keep the expired grant's heartbeats suppressed until runner cleanup.
            pause.close();
            var before = observations();
            var request = new CompletionRequest(UUID.randomUUID(),
                    new TaskSnapshot(task, CANCELLED, Optional.empty(), Map.of(), Optional.empty()));
            recorder.record(ReliabilityEvent.completion(run, COMPLETION_SUBMITTED, Instant.now(),
                    original, request, Optional.empty(), "Cancel using the expired grant"));
            adapter.submitCancellation(run, original, request, timeout);
            var stored = adapter.observeTask(run, task);
            collect(before, original, request);
            boolean valid = stored != null && task.equals(stored.task());
            recorder.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                    Optional.of(task), Optional.empty(), valid ? "Final stored task" : "Final state unavailable",
                    valid ? stored : new TaskSnapshot(task, UNKNOWN, Optional.empty(), Map.of(), Optional.empty())));
        }

        private Claim runningGrant() throws InterruptedException {
            var grant = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task()));
            if (grant.isEmpty()) return null;
            var stored = adapter.observeTask(run, task);
            if (stored == null || stored.state() != RUNNING || !stored.activeClaim().equals(grant)) return null;
            recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                    Optional.of(task), grant, "Confirmed running owner", stored));
            return grant.get();
        }

        private List<ReliabilityEvent> observations() {
            return adapter.eventsForRun(run).stream()
                    .filter(e -> e.belongsTo(run) && task.equals(e.task().orElse(null))).toList();
        }

        private void collect(List<ReliabilityEvent> before, Claim original, CompletionRequest request) {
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
                switch (event.type()) {
                    case COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED -> {
                        boolean matches = event.claim().filter(original::equals).isPresent()
                                && event.completionRequest().filter(request::equals).isPresent();
                        // Another accepted cancellation can explain an otherwise unattributed final state.
                        boolean competing = event.type() == COMPLETION_ACCEPTED
                                && event.completionRequest().filter(r -> r.proposedResult().state() == CANCELLED).isPresent();
                        if (matches || competing) {
                            fresh.put(event.eventId(), event);
                        }
                    }
                    case OWNERSHIP_REVOKED, CLAIM_ACQUIRED, TASK_REASSIGNED, TASK_COMPLETED,
                         TASK_SNAPSHOT_OBSERVED, EVENT_ID_COLLISION -> fresh.put(event.eventId(), event);
                    default -> { }
                }
            }
            disputed.forEach(fresh::remove);
            fresh.values().forEach(recorder::record);
            if (!disputed.isEmpty()) {
                recorder.record(ReliabilityEvent.create(run, EVENT_ID_COLLISION, Instant.now(),
                        Optional.of(task), Optional.empty(), "Excluded disputed IDs " + disputed));
            }
        }
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskHandle task) {
        var history = events.stream().filter(e -> task.equals(e.task().orElse(null))).toList();
        var ids = history.stream().map(ReliabilityEvent::eventId).toList();
        var uncertain = new InvariantResult(INVARIANT, INCONCLUSIVE,
                "Need confirmed expiry, a replacement, a correlated decision and a consistent final read.", ids);
        // The action records these setup observations before importing any adapter events.
        if (history.size() < 5 || history.getFirst().type() != TASK_SUBMITTED) return uncertain;
        var original = history.get(1);
        var expiry = history.get(2);
        var replacement = history.get(3);
        var submission = history.get(4);
        if (!confirmed(original) || !confirmed(replacement) || expiry.type() != OWNERSHIP_REVOKED
                || !expiry.claim().equals(original.claim()) || submission.type() != COMPLETION_SUBMITTED
                || !submission.claim().equals(original.claim())
                || submission.completionRequest().filter(r -> r.proposedResult().state() == CANCELLED).isEmpty()
                || original.claim().get().ownershipId().equals(replacement.claim().get().ownershipId())) {
            return uncertain;
        }

        var baseline = replacement.taskSnapshot().orElseThrow();
        int receipts = 0, acceptances = 0, rejections = 0;
        boolean ambiguous = false;
        boolean intervening = false;
        boolean cancelled = false;
        boolean confirmedBefore = false;
        for (var event : history.subList(5, history.size())) {
            boolean decision = event.type() == COMPLETION_ACCEPTED || event.type() == COMPLETION_REJECTED;
            if (decision || event.type() == COMPLETION_RECEIVED) {
                if (!event.claim().equals(original.claim())
                        || !event.completionRequest().equals(submission.completionRequest())) {
                    intervening |= event.type() == COMPLETION_ACCEPTED;
                    continue;
                }
                if (decision) {
                    ambiguous |= receipts != 1;
                    if (event.type() == COMPLETION_ACCEPTED) acceptances++;
                    else rejections++;
                } else {
                    receipts++;
                }
            }
            switch (event.type()) {
                case EVENT_ID_COLLISION -> ambiguous = true;
                case TASK_REASSIGNED -> intervening = true;
                case CLAIM_ACQUIRED -> intervening |= !event.claim().equals(replacement.claim());
                case OWNERSHIP_REVOKED -> intervening |= !event.claim().equals(original.claim());
                case TASK_COMPLETED -> {
                    ambiguous = true;
                    intervening |= !event.claim().equals(original.claim());
                }
                default -> { }
            }
            var state = event.taskSnapshot().orElse(null);
            if (state == null || state.state() == UNKNOWN) continue;
            if (!baseline.equals(state)) ambiguous = true;
            if (event.type() == TASK_SNAPSHOT_OBSERVED && !baseline.equals(state)) {
                // An earlier cancellation or a different owner breaks attribution of a later read.
                intervening |= receipts == 0 || state.state() != CANCELLED || state.activeClaim().isPresent()
                        || (event.claim().isPresent() && !event.claim().equals(original.claim()));
            }
            // A receipt snapshot describes the task before processing the request.
            if (event.type() == COMPLETION_RECEIVED) {
                confirmedBefore = baseline.equals(state);
                intervening |= !confirmedBefore;
                continue;
            }
            if (decision && confirmedBefore && !intervening && state.state() == RUNNING
                    && state.activeClaim().equals(replacement.claim()) && !baseline.equals(state)) {
                return new InvariantResult(INVARIANT, FAIL, "Cancellation processing changed the replacement's task data.", ids);
            }
            if (state.state() == CANCELLED && state.activeClaim().isEmpty()) {
                boolean attributed = event.type() == TASK_COMPLETED && event.claim().equals(original.claim());
                cancelled |= attributed || (!intervening && (decision
                        || (receipts > 0 && event.type() == TASK_SNAPSHOT_OBSERVED)));
            }
        }
        if (acceptances > 0 && rejections == 0) {
            return new InvariantResult(INVARIANT, FAIL, "The target accepted the expired grant's cancellation.", ids);
        }
        if (cancelled) {
            return new InvariantResult(INVARIANT, FAIL, "The stale cancellation changed the task to CANCELLED.", ids);
        }
        var last = history.getLast();
        if (ambiguous || intervening || receipts != 1 || rejections != 1 || acceptances != 0
                || last.type() != TASK_SNAPSHOT_OBSERVED || !last.taskSnapshot().equals(Optional.of(baseline))) {
            return uncertain;
        }
        return new InvariantResult(INVARIANT, PASS,
                "The target rejected the stale cancellation and preserved the running replacement grant.", ids);
    }

    private static boolean confirmed(ReliabilityEvent event) {
        return event.type() == CLAIM_ACQUIRED && event.claim().isPresent()
                && event.taskSnapshot().filter(s -> s.state() == RUNNING && s.activeClaim().equals(event.claim())).isPresent();
    }
}
