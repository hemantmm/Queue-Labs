package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.invariants.CurrentOwnerCompletionEvaluator;
import core.invariants.InvariantResult;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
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
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.model.OperationResult.Outcome.ACCEPTED;

/** Exercise INV-001 with one fresh task per run and a bounded wait for each stage. */
public final class LeaseExpiryCompletionScenario {
    public static final String ID = "stale-worker-completion-under-lease-expiry";

    private LeaseExpiryCompletionScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(timeout, "timeout");
        if (!timeout.isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Resume a worker after its expired lease has been replaced.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, LEASE_EXPIRY, COMPLETION_SUBMISSION,
                        EVIDENCE_COLLECTION, TASK_OBSERVATION, OWNERSHIP_FENCING),
                Set.of(PAUSE_EXECUTION, SUPPRESS_HEARTBEATS),
                (run, adapter, recorder, controls) -> {
                    if (adapter.submitTask(run, task).outcome() != ACCEPTED) {
                        return;
                    }
                    recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                            Optional.of(task), Optional.empty(), "Submission confirmed"));
                    Optional<Claim> first = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task()));
                    if (first.isPresent()) {
                        exercise(run, adapter, recorder, controls, first.get(), timeout);
                    }
                    TaskSnapshot state = adapter.observeTask(run, task);
                    recorder.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                            Optional.of(task), Optional.empty(), "Final stored state", state));
                }, CurrentOwnerCompletionEvaluator.INVARIANT, LeaseExpiryCompletionScenario::evaluate);
    }

    private static void exercise(ScenarioRun run, SystemAdapter adapter, EventRecorder recorder,
                                 FailureInjector controls, Claim original, Duration timeout) throws InterruptedException {
        recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                Optional.empty(), Optional.of(original), "Initial grant observed"));
        FailureTarget target = new FailureTarget(run, original);
        var pause = controls.inject(PAUSE_EXECUTION, target);
        controls.inject(SUPPRESS_HEARTBEATS, target);
        if (!adapter.awaitLeaseExpiry(run, original, timeout)) {
            return;
        }
        recorder.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, Instant.now(),
                Optional.empty(), Optional.of(original), "Lease expiry confirmed"));
        Optional<Claim> next = adapter.awaitClaim(run, original.task(), timeout)
                .filter(c -> original.task().equals(c.task()));
        if (next.isEmpty()) {
            return;
        }
        Claim replacement = next.get();
        recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                Optional.empty(), next, "Grant observed after expiry"));
        if (original.ownershipId().equals(replacement.ownershipId())
                || original.workerId().equals(replacement.workerId())) {
            return;
        }

        // Resume processing while heartbeats remain suppressed until the runner cleans up.
        pause.close();
        var proposal = new TaskSnapshot(original.task(), TaskState.SUCCEEDED, Optional.empty(),
                Map.of("result", "stale-worker"), Optional.empty());
        var request = new CompletionRequest(UUID.randomUUID(), proposal);
        recorder.record(ReliabilityEvent.completion(run, COMPLETION_SUBMITTED, Instant.now(), original,
                request, Optional.empty(), "Attempt completion with expired grant"));
        adapter.submitCompletion(run, original, request, timeout);

        // Import only target observations. The action has already recorded submission and both grants.
        for (ReliabilityEvent event : adapter.eventsForRun(run)) {
            if (!event.belongsTo(run) || !original.task().equals(event.task().orElse(null))) {
                continue;
            }
            String owner = event.claim().map(Claim::ownershipId).orElse(null);
            boolean relevant = switch (event.type()) {
                case COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED ->
                        original.ownershipId().equals(owner) && request.equals(event.completionRequest().orElse(null));
                case OWNERSHIP_REVOKED, TASK_COMPLETED -> replacement.ownershipId().equals(owner);
                case CLAIM_ACQUIRED -> owner != null && !owner.equals(original.ownershipId())
                        && !owner.equals(replacement.ownershipId());
                default -> false;
            };
            if (relevant) {
                recorder.record(event);
            }
        }
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> history, boolean supported) {
        InvariantResult result = new CurrentOwnerCompletionEvaluator().evaluate(history, supported);
        if (result.status() != PASS) {
            return result;
        }
        // Require the independent final observation to corroborate the replacement's ownership.
        List<Claim> grants = history.stream().filter(e -> e.type() == CLAIM_ACQUIRED)
                .flatMap(e -> e.claim().stream()).toList();
        ReliabilityEvent last = history.getLast();
        var evidence = new ArrayList<>(result.evidenceEventIds());
        if (last.type() == TASK_SNAPSHOT_OBSERVED) {
            evidence.add(last.eventId());
            TaskSnapshot state = last.taskSnapshot().orElseThrow();
            String active = state.activeClaim().map(Claim::ownershipId).orElse(null);
            if (grants.size() == 2 && state.state() == TaskState.RUNNING
                    && grants.getLast().ownershipId().equals(active)) {
                return new InvariantResult(result.invariant(), PASS, result.explanation(), evidence);
            }
        }
        return new InvariantResult(result.invariant(), INCONCLUSIVE,
                "Rejection observed but the final state does not confirm the replacement grant.",
                evidence);
    }
}
