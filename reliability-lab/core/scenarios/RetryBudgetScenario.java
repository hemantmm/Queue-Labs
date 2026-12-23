package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.invariants.InvariantResult;
import core.invariants.RetryBudgetEvaluator;
import core.invariants.RetryBudgetEvaluator.AttemptBudget;
import core.model.Claim;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;

import java.time.Duration;
import java.time.Instant;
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
import static core.invariants.InvariantStatus.*;
import static core.model.OperationResult.Outcome.ACCEPTED;

/** Exercise INV-006 against the retry policy already configured for the target task. */
public final class RetryBudgetScenario {
    public static final String ID = "retry-budget";

    private static final RetryBudgetEvaluator EVALUATOR = new RetryBudgetEvaluator();

    private RetryBudgetScenario() {}

    public static Scenario create(TaskHandle task, AttemptBudget budget, Duration timeout) {
        return create(task, Optional.of(budget), timeout);
    }

    /** The caller supplies the target's configuration. All claim and expiry waits share one timeout. */
    public static Scenario create(TaskHandle task, Optional<AttemptBudget> budget, Duration timeout) {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(budget, "budget");
        Objects.requireNonNull(timeout, "timeout");
        if (!timeout.isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        return new Scenario(ID, "Exercise retries under the configured attempt budget.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, LEASE_EXPIRY, EVIDENCE_COLLECTION),
                Set.of(PAUSE_EXECUTION, SUPPRESS_HEARTBEATS),
                (run, adapter, recorder, controls) -> {
                    if (budget.isEmpty() || adapter.submitTask(run, task).outcome() != ACCEPTED) {
                        return;
                    }
                    recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                            Optional.of(task), Optional.empty(), "Caller-declared budget " + budget.get()));
                    new Experiment(run, task, adapter, recorder).exercise(controls, budget.get(), timeout);
                }, RetryBudgetEvaluator.INVARIANT,
                (events, supported) -> checkFailures(events, EVALUATOR.evaluate(events, ID, task, budget, supported)));
    }

    private static final class Experiment {
        private final ScenarioRun run;
        private final TaskHandle task;
        private final SystemAdapter adapter;
        private final EventRecorder recorder;
        private final Set<UUID> seen = new HashSet<>();
        private final Set<Claim> reported = new HashSet<>();

        private Experiment(ScenarioRun run, TaskHandle task, SystemAdapter adapter, EventRecorder recorder) {
            this.run = run;
            this.task = task;
            this.adapter = adapter;
            this.recorder = recorder;
        }

        private void exercise(FailureInjector controls, AttemptBudget budget, Duration timeout)
                throws InterruptedException {
            long start = System.nanoTime();
            Set<String> targeted = new HashSet<>();
            Duration remaining = timeout;
            while (remaining.isPositive()) {
                var grant = adapter.awaitClaim(run, task, remaining).filter(c -> task.equals(c.task()));
                collect();
                grant.ifPresent(this::recordGrant);
                TaskSnapshot state = read();
                if (grant.isEmpty() || state == null || state.state() != TaskState.RUNNING
                        || !state.activeClaim().equals(grant) || !targeted.add(grant.get().ownershipId())) {
                    return;
                }
                // Only INV-006 decides whether a grant exceeds the budget.
                if (EVALUATOR.evaluate(recorder.events(), ID, task, Optional.of(budget), true).status() == FAIL
                        || !timeout.minusNanos(System.nanoTime() - start).isPositive()) {
                    return;
                }
                var target = new FailureTarget(run, grant.get());
                controls.inject(PAUSE_EXECUTION, target);
                controls.inject(SUPPRESS_HEARTBEATS, target);
                remaining = timeout.minusNanos(System.nanoTime() - start);
                boolean expired = remaining.isPositive() && adapter.awaitLeaseExpiry(run, grant.get(), remaining);
                TaskSnapshot after = read();
                if (!expired || terminal(after, budget)) {
                    return;
                }
                remaining = timeout.minusNanos(System.nanoTime() - start);
            }
        }

        private static boolean terminal(TaskSnapshot state, AttemptBudget budget) {
            return state != null && state.activeClaim().isEmpty()
                    && (state.state() == TaskState.SUCCEEDED || budget.exhaustionStates().contains(state.state()));
        }

        private void collect() {
            for (var event : adapter.eventsForRun(run)) {
                if (!event.belongsTo(run) || !task.equals(event.task().orElse(null)) || !seen.add(event.eventId())) {
                    continue;
                }
                switch (event.type()) {
                    case CLAIM_ACQUIRED -> {
                        event.claim().ifPresent(reported::add);
                        recorder.record(event);
                    }
                    case WORKER_FAILED, OWNERSHIP_REVOKED, TASK_COMPLETED, TASK_SNAPSHOT_OBSERVED -> recorder.record(event);
                    default -> { }
                }
            }
        }

        private void recordGrant(Claim grant) {
            if (reported.add(grant)) {
                recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                        Optional.of(task), Optional.of(grant), "Grant observed by awaitClaim"));
            }
        }

        private TaskSnapshot read() {
            var state = adapter.observeTask(run, task);
            collect();
            if (state == null || !task.equals(state.task())) {
                return null;
            }
            recorder.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                    Optional.of(task), Optional.empty(), "Stored task state", state));
            return state;
        }
    }

    /** A passing retry experiment also needs an attributed failure before each replacement grant. */
    private static InvariantResult checkFailures(List<ReliabilityEvent> events, InvariantResult result) {
        if (result.status() != PASS) {
            return result;
        }
        var evidence = new HashSet<>(result.evidenceEventIds());
        UUID terminal = result.evidenceEventIds().getLast();
        Claim pending = null;
        boolean sawFailure = false;
        for (var event : events) {
            // INV-006 cites each distinct grant once, regardless of repeated observations.
            if (event.type() == CLAIM_ACQUIRED && evidence.contains(event.eventId())) {
                if (pending != null) {
                    break;
                }
                pending = event.claim().orElseThrow();
            } else if (event.type() == WORKER_FAILED && pending != null && pending.equals(event.claim().orElse(null))) {
                evidence.add(event.eventId());
                sawFailure = true;
                pending = null;
            }
            if (event.eventId().equals(terminal)) {
                boolean exhausted = event.taskSnapshot().orElseThrow().state() != TaskState.SUCCEEDED;
                boolean lastGrantFailed = pending == null;
                if (sawFailure && lastGrantFailed == exhausted) {
                    return new InvariantResult(result.invariant(), PASS, result.explanation(),
                            events.stream().map(ReliabilityEvent::eventId).filter(evidence::contains).toList());
                }
                break;
            }
        }
        return new InvariantResult(result.invariant(), INCONCLUSIVE,
                "The worker failures leading to retry or exhaustion were not confirmed for the expected grants.",
                result.evidenceEventIds());
    }
}
