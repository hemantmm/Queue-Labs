package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.invariants.ConcurrentCompletionEvaluator;
import core.invariants.InvariantResult;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.Executors;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.OperationResult.Outcome.ACCEPTED;

/** Race two terminal updates on one active grant. Either proposal may win. */
public final class ConcurrentTaskUpdateScenario {
    public static final String ID = "concurrent-task-update";
    private static final Set<TaskState> TERMINAL = Set.of(TaskState.SUCCEEDED, TaskState.FAILED, TaskState.CANCELLED);

    private ConcurrentTaskUpdateScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        return create(new TaskSnapshot(task, TaskState.SUCCEEDED, Optional.empty(),
                        Map.of("result", "completed"), Optional.empty()),
                new TaskSnapshot(task, TaskState.FAILED, Optional.empty(), Map.of(), Optional.of("failed")), timeout);
    }

    /** The target must support concurrent requests. It need not guarantee a single winner. */
    public static Scenario create(TaskSnapshot first, TaskSnapshot second, Duration timeout) {
        return new Scenario(ID, "Race two competing completion requests against one execution.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, COMPLETION_SUBMISSION,
                        CONCURRENT_COMPLETION, EVIDENCE_COLLECTION),
                action(first, second, timeout, SystemAdapter::submitCompletion),
                ConcurrentCompletionEvaluator.INVARIANT, (history, supported) -> evaluate(ID, history, supported));
    }

    @FunctionalInterface
    interface Submission {
        void submit(SystemAdapter adapter, ScenarioRun run, Claim grant, CompletionRequest request, Duration timeout)
                throws InterruptedException;
    }

    static Scenario.Action action(TaskSnapshot first, TaskSnapshot second, Duration timeout, Submission submission) {
        Objects.requireNonNull(timeout, "timeout");
        if (!timeout.isPositive()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        List<TaskSnapshot> proposals = List.of(first, second);
        TaskHandle task = first.task();
        if (!task.equals(second.task()) || first.equals(second)
                || proposals.stream().anyMatch(p -> !TERMINAL.contains(p.state()) || p.activeClaim().isPresent())) {
            throw new IllegalArgumentException("Supply two distinct terminal results without active owners for one task");
        }
        return (run, adapter, recorder) -> {
            if (adapter.submitTask(run, task).outcome() != ACCEPTED) {
                return;
            }
            recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                    Optional.of(task), Optional.empty(), "Submission confirmed"));
            var grant = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task()));
            if (grant.isEmpty()) {
                return;
            }
            TaskSnapshot initial = adapter.observeTask(run, task);
            if (initial == null || !task.equals(initial.task()) || initial.state() != TaskState.RUNNING
                    || !initial.activeClaim().equals(grant)) {
                return;
            }
            recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                    Optional.of(task), grant, "Active grant confirmed", initial));

            exercise(run, adapter, recorder, grant.get(), proposals, timeout, submission);
        };
    }

    private static void exercise(ScenarioRun run, SystemAdapter adapter, EventRecorder recorder, Claim grant,
                                 List<TaskSnapshot> proposals, Duration timeout, Submission submission)
            throws InterruptedException {
        Set<UUID> seen = new HashSet<>();
        adapter.eventsForRun(run).forEach(e -> seen.add(e.eventId()));
        var requests = proposals.stream().map(p -> new CompletionRequest(UUID.randomUUID(), p)).toList();
        race(run, adapter, recorder, grant, requests, timeout, submission);

        TaskHandle task = grant.task();
        TaskSnapshot stored = adapter.observeTask(run, task);
        var echoes = new HashSet<>(requests);
        for (var event : adapter.eventsForRun(run)) {
            if (!event.belongsTo(run) || !task.equals(event.task().orElse(null)) || !seen.add(event.eventId())) {
                continue;
            }
            switch (event.type()) {
                case COMPLETION_SUBMITTED -> {
                    // Each local submission can have one adapter echo. Preserve additional attempts.
                    if (!grant.equals(event.claim().orElse(null)) || !echoes.remove(event.completionRequest().orElse(null))) {
                        recorder.record(event);
                    }
                }
                case COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED, CLAIM_ACQUIRED,
                        OWNERSHIP_REVOKED, TASK_COMPLETED, TASK_SNAPSHOT_OBSERVED -> recorder.record(event);
                default -> { }
            }
        }
        if (stored != null && task.equals(stored.task())) {
            recorder.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                    Optional.of(task), Optional.empty(), "Final stored state", stored));
        }
    }

    private static void race(ScenarioRun run, SystemAdapter adapter, EventRecorder recorder, Claim grant,
                             List<CompletionRequest> requests, Duration timeout, Submission submission)
            throws InterruptedException {
        var ready = new CountDownLatch(requests.size());
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var completed = new ExecutorCompletionService<Void>(pool);
            try {
                for (var request : requests) {
                    completed.submit(() -> {
                        ready.countDown();
                        ready.await();
                        recorder.record(ReliabilityEvent.completion(run, COMPLETION_SUBMITTED, Instant.now(),
                                grant, request, Optional.empty(),
                                "Submit terminal proposal " + request.proposedResult().state()));
                        submission.submit(adapter, run, grant, request, timeout);
                        return null;
                    });
                }
                // Observe the first failure even when its peer is still waiting in the adapter.
                for (int i = 0; i < requests.size(); i++) {
                    completed.take().get();
                }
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

    static InvariantResult evaluate(String scenarioId, List<ReliabilityEvent> history, boolean supported) {
        var grant = history.stream().filter(e -> e.type() == CLAIM_ACQUIRED).findFirst()
                .flatMap(ReliabilityEvent::claim);
        if (grant.isEmpty()) {
            return new InvariantResult(ConcurrentCompletionEvaluator.INVARIANT, INCONCLUSIVE,
                    "No confirmed active execution to race.", List.of());
        }
        var result = new ConcurrentCompletionEvaluator(TERMINAL).evaluate(history, scenarioId, grant.get(), supported);
        if (result.status() != PASS) {
            return result;
        }
        // INV-005 compares stored data. This experiment also requires release of the active grant.
        if (history.stream().flatMap(e -> e.taskSnapshot().stream())
                .anyMatch(s -> TERMINAL.contains(s.state()) && s.activeClaim().isPresent())) {
            return new InvariantResult(result.invariant(), FAIL,
                    "A terminal task retained an active owner.", result.evidenceEventIds());
        }
        if (history.getLast().type() != TASK_SNAPSHOT_OBSERVED) {
            return new InvariantResult(result.invariant(), INCONCLUSIVE,
                    "An independent final task observation is missing.", result.evidenceEventIds());
        }
        return result;
    }
}
