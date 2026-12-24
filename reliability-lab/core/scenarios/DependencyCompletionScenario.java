package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.invariants.DependencyCompletionEvaluator;
import core.invariants.InvariantResult;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.ScenarioRun;
import core.model.TaskDependency;
import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Duration;
import java.time.Instant;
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
import static core.failures.FailureType.BLOCK_COMPLETION;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.model.OperationResult.Outcome.ACCEPTED;
import static core.model.TaskState.*;

/** Exercise INV-007 for one success dependency already configured on the target. */
public final class DependencyCompletionScenario {
    public static final String ID = "dependency-completion";

    private DependencyCompletionScenario() {}

    public static Scenario create(TaskHandle prerequisite, TaskHandle downstream, Duration timeout) {
        return create(new TaskDependency(downstream, prerequisite, 1), timeout);
    }

    /** The adapter must report the configured relationship. Each wait has its own timeout. */
    public static Scenario create(TaskDependency dependency, Duration timeout) {
        Objects.requireNonNull(dependency, "dependency");
        Objects.requireNonNull(timeout, "timeout");
        if (dependency.prerequisiteCount() != 1 || !timeout.isPositive()) {
            throw new IllegalArgumentException("Supply one prerequisite and a positive timeout");
        }
        return new Scenario(ID, "Check downstream execution before and after prerequisite success.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, COMPLETION_SUBMISSION, EVIDENCE_COLLECTION),
                Set.of(BLOCK_COMPLETION),
                (run, adapter, recorder, controls) ->
                        new Experiment(run, adapter, dependency, timeout).execute(recorder, controls),
                DependencyCompletionEvaluator.INVARIANT,
                (events, supported) -> evaluate(events, dependency, supported));
    }

    private static final class Experiment {
        private final ScenarioRun run;
        private final SystemAdapter adapter;
        private final TaskHandle prerequisite;
        private final TaskHandle downstream;
        private final Duration timeout;
        private final Map<UUID, ReliabilityEvent> history = new LinkedHashMap<>();
        private final Set<UUID> imported = new HashSet<>();
        private final Set<Claim> observed = new HashSet<>();
        private boolean conflictingIds;

        private Experiment(ScenarioRun run, SystemAdapter adapter, TaskDependency dependency, Duration timeout) {
            this.run = run;
            this.adapter = adapter;
            prerequisite = dependency.prerequisite();
            downstream = dependency.downstream();
            this.timeout = timeout;
        }

        private void execute(EventRecorder recorder, FailureInjector controls) throws InterruptedException {
            if (!submit(prerequisite, recorder) || !submit(downstream, recorder)) {
                return;
            }
            var grant = await(prerequisite);
            if (running(read(prerequisite), grant)) {
                var block = controls.inject(BLOCK_COMPLETION, new FailureTarget(run, grant.orElseThrow()));
                await(downstream);
                read(downstream);
                // A running observation after an early grant proves the prerequisite was unfinished.
                var held = read(prerequisite);
                block.close();
                if (running(held, grant)) {
                    complete(grant.orElseThrow());
                    read(prerequisite);
                }
            }
            if (observed.stream().noneMatch(c -> downstream.equals(c.task()))) {
                await(downstream);
            }
            read(prerequisite);
            // Keep direct observations if the adapter's evidence has ambiguous identities.
            if (conflictingIds) {
                history.keySet().removeAll(imported);
            }
            history.values().forEach(recorder::record);
        }

        private boolean submit(TaskHandle task, EventRecorder recorder) {
            if (adapter.submitTask(run, task).outcome() != ACCEPTED) {
                return false;
            }
            recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                    Optional.of(task), Optional.empty(), "Submission confirmed"));
            return true;
        }

        private static boolean running(TaskSnapshot state, Optional<Claim> grant) {
            return grant.isPresent() && state != null && state.state() == RUNNING && state.activeClaim().equals(grant);
        }

        private Optional<Claim> await(TaskHandle task) throws InterruptedException {
            var grant = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task()));
            collect();
            if (grant.isPresent() && observed.add(grant.get())) {
                record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                        Optional.of(task), grant, "Grant observed by awaitClaim"));
            }
            return grant;
        }

        private TaskSnapshot read(TaskHandle task) {
            var state = adapter.observeTask(run, task);
            collect();
            if (state == null || !task.equals(state.task())) {
                return null;
            }
            record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                    Optional.of(task), Optional.empty(), "Stored task state", state));
            return state;
        }

        private void complete(Claim grant) throws InterruptedException {
            var success = new TaskSnapshot(prerequisite, SUCCEEDED, Optional.empty(), Map.of(), Optional.empty());
            var request = new CompletionRequest(UUID.randomUUID(), success);
            record(ReliabilityEvent.completion(run, COMPLETION_SUBMITTED, Instant.now(), grant, request,
                    Optional.empty(), "Request prerequisite success"));
            adapter.submitCompletion(run, grant, request, timeout);
            collect();
        }

        private void collect() {
            for (var event : adapter.eventsForRun(run)) {
                if (!event.belongsTo(run)) {
                    continue;
                }
                var task = event.task().orElse(null);
                boolean relevant = switch (event.type()) {
                    case DEPENDENCY_DECLARED -> downstream.equals(task);
                    case CLAIM_ACQUIRED -> downstream.equals(task) || prerequisite.equals(task);
                    case TASK_COMPLETED, TASK_SNAPSHOT_OBSERVED, COMPLETION_RECEIVED,
                            COMPLETION_ACCEPTED, COMPLETION_REJECTED -> prerequisite.equals(task);
                    default -> false;
                };
                if (relevant) {
                    imported.add(event.eventId());
                    record(event);
                    if (event.type() == CLAIM_ACQUIRED) {
                        event.claim().ifPresent(observed::add);
                    }
                }
            }
        }

        private void record(ReliabilityEvent event) {
            var prior = history.putIfAbsent(event.eventId(), event);
            conflictingIds |= prior != null && !prior.equals(event);
        }
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskDependency expected, boolean supported) {
        var result = new DependencyCompletionEvaluator().evaluate(events, ID, expected.downstream(), supported);
        if (result.status() != PASS) {
            return result;
        }
        // A pending read only demonstrates blocking if the prerequisite was still running afterwards.
        UUID pending = null;
        for (var event : events) {
            if (event.type() != TASK_SNAPSHOT_OBSERVED) {
                continue;
            }
            var state = event.taskSnapshot().orElseThrow();
            if (expected.downstream().equals(state.task()) && state.state() == PENDING && state.activeClaim().isEmpty()) {
                pending = event.eventId();
            }
            if (pending != null && expected.prerequisite().equals(state.task()) && state.state() == RUNNING) {
                var ids = new HashSet<>(result.evidenceEventIds());
                ids.add(pending);
                return new InvariantResult(result.invariant(), PASS, result.explanation(),
                        events.stream().map(ReliabilityEvent::eventId).filter(ids::contains).toList());
            }
        }
        return new InvariantResult(result.invariant(), INCONCLUSIVE,
                "The probe did not establish that the downstream task was pending while its prerequisite ran.",
                result.evidenceEventIds());
    }
}
