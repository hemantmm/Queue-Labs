package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.invariants.AbandonedTaskRecoveryEvaluator;
import core.invariants.InvariantResult;
import core.model.Claim;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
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

/** Exercise INV-004 while the original grant cannot execute or send heartbeats. */
public final class WorkerCrashRecoveryScenario {
    public static final String ID = "worker-crash-recovery";

    private WorkerCrashRecoveryScenario() {}

    /**
     * Each wait is bounded by timeout. The recovery window starts at confirmed lease expiry.
     * TASK_UNAVAILABLE observations must use the same clock as the scenario.
     */
    public static Scenario create(TaskHandle task, Duration timeout) {
        return create(task, timeout, Clock.systemUTC());
    }

    static Scenario create(TaskHandle task, Duration timeout, Clock clock) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(timeout, "timeout");
        Objects.requireNonNull(clock, "clock");
        if (!timeout.isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Observe another worker reclaim a task after its owner disappears.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, LEASE_EXPIRY, TASK_OBSERVATION, EVIDENCE_COLLECTION),
                Set.of(PAUSE_EXECUTION, SUPPRESS_HEARTBEATS),
                (run, adapter, recorder, controls) -> {
                    if (adapter.submitTask(run, task).outcome() != ACCEPTED) {
                        return;
                    }
                    recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, clock.instant(),
                            Optional.of(task), Optional.empty(), "Submission confirmed"));
                    var first = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task()));
                    if (first.isPresent()) {
                        recover(run, adapter, recorder, controls, first.get(), timeout, clock);
                    }
                }, AbandonedTaskRecoveryEvaluator.INVARIANT,
                (history, supported) -> evaluate(history, timeout, supported));
    }

    private static void recover(ScenarioRun run, SystemAdapter adapter, EventRecorder recorder,
                                FailureInjector controls, Claim first, Duration timeout, Clock clock)
            throws InterruptedException {
        TaskHandle task = first.task();
        recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, clock.instant(),
                Optional.empty(), Optional.of(first), "Initial grant observed"));
        Set<UUID> seen = new HashSet<>();
        adapter.eventsForRun(run).forEach(e -> seen.add(e.eventId()));

        // The runner keeps both controls active through the final observation and owns cleanup.
        var target = new FailureTarget(run, first);
        controls.inject(PAUSE_EXECUTION, target);
        controls.inject(SUPPRESS_HEARTBEATS, target);
        recorder.record(ReliabilityEvent.create(run, WORKER_FAILED, clock.instant(),
                Optional.empty(), Optional.of(first), "Simulated outage of execution and heartbeats"));
        Optional<Claim> next = Optional.empty();
        boolean expired = adapter.awaitLeaseExpiry(run, first, timeout);
        if (expired) {
            recorder.record(ReliabilityEvent.create(run, OWNERSHIP_REVOKED, clock.instant(),
                    Optional.empty(), Optional.of(first), "Lease expiry confirmed"));
            next = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task()));
        }
        TaskSnapshot state = adapter.observeTask(run, task);
        if (expired) {
            recordRecovery(run, first, adapter.eventsForRun(run), seen, recorder);
        }
        if (state != null && task.equals(state.task())) {
            recorder.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, clock.instant(),
                    Optional.of(task), next, "Final stored state paired with the grant returned by the wait", state));
        }
    }

    private static void recordRecovery(ScenarioRun run, Claim first, List<ReliabilityEvent> events,
                                       Set<UUID> seen, EventRecorder recorder) {
        // Preserve target order, including any deadline violation before a late grant.
        for (var event : events) {
            if (!event.belongsTo(run) || !first.task().equals(event.task().orElse(null))
                    || !seen.add(event.eventId())) {
                continue;
            }
            switch (event.type()) {
                case OWNERSHIP_REVOKED -> {
                    if (!event.claim().equals(Optional.of(first))) {
                        recorder.record(event);
                    }
                }
                case CLAIM_ACQUIRED, TASK_UNAVAILABLE, TASK_COMPLETED -> recorder.record(event);
                default -> { }
            }
        }
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> history, Duration timeout, boolean supported) {
        var expiry = history.stream().filter(e -> e.type() == OWNERSHIP_REVOKED).findFirst();
        if (expiry.isEmpty()) {
            return new InvariantResult(AbandonedTaskRecoveryEvaluator.INVARIANT, INCONCLUSIVE,
                    "Expiry of the initial ownership grant was not confirmed.", List.of());
        }
        var deadline = expiry.get().timestamp().plus(timeout);
        var result = new AbandonedTaskRecoveryEvaluator().evaluate(history, deadline, supported);
        if (result.status() != PASS) {
            return result;
        }

        // INV-004 establishes a new owner. This experiment also requires agreement
        // between the run's grant history, the claim wait and the final stored state.
        var evidence = new ArrayList<>(result.evidenceEventIds());
        var last = history.getLast();
        if (last.type() == TASK_SNAPSHOT_OBSERVED) {
            evidence.add(last.eventId());
            var state = last.taskSnapshot().orElseThrow();
            var recovery = history.subList(history.indexOf(expiry.get()) + 1, history.size());
            var grants = recovery.stream().filter(e -> e.type() == CLAIM_ACQUIRED)
                    .map(ReliabilityEvent::claim).distinct().toList();
            boolean ended = recovery.stream().anyMatch(e -> e.type() == OWNERSHIP_REVOKED || e.type() == TASK_COMPLETED);
            if (!ended && last.claim().isPresent() && grants.equals(List.of(last.claim()))
                    && state.state() == TaskState.RUNNING && state.activeClaim().equals(last.claim())) {
                return new InvariantResult(result.invariant(), PASS, result.explanation(), evidence);
            }
        }
        return new InvariantResult(result.invariant(), INCONCLUSIVE,
                "The recovery observations do not confirm a single active replacement grant.", evidence);
    }
}
