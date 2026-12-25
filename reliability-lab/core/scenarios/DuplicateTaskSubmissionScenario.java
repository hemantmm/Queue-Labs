package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.events.ReliabilityEvent.SubmissionResult;
import core.events.ReliabilityEvent.TaskExecution;
import core.invariants.Invariant;
import core.invariants.InvariantResult;
import core.model.Claim;
import core.model.OperationResult;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.events.EventType.*;
import static core.invariants.InvariantStatus.*;
import static core.model.OperationResult.Outcome.*;
import static core.model.TaskState.*;

/** One logical task key per run. Submission IDs are tracing metadata only. */
public final class DuplicateTaskSubmissionScenario {
    public static final String ID = "duplicate-task-submission";
    public static final Invariant INVARIANT = new Invariant("INV-008", "Submission idempotency",
            "Repeated submissions resolve to one execution and preserve its terminal result.");

    private DuplicateTaskSubmissionScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        return create(task, 2, timeout);
    }

    /** Count includes the initial call. Timeout bounds each claim observation. */
    public static Scenario create(TaskHandle task, int count, Duration timeout) {
        return scenario(task, count, timeout, false);
    }

    public static Scenario concurrent(TaskHandle task, Duration timeout) {
        return scenario(task, 2, timeout, true);
    }

    private static Scenario scenario(TaskHandle task, int count, Duration timeout, boolean concurrent) {
        Objects.requireNonNull(task, "task");
        if (count < 2 || !Objects.requireNonNull(timeout, "timeout").isPositive()) {
            throw new IllegalArgumentException("Require at least two submissions and a positive timeout");
        }
        var required = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, EVIDENCE_COLLECTION);
        if (concurrent) required.add(CONCURRENT_SUBMISSION);
        return new Scenario(ID, "Resubmit one task and check its execution identity and stored state.", required,
                (run, adapter, recorder) -> new Experiment(run, adapter, task).execute(recorder, count, timeout, concurrent),
                INVARIANT, (events, supported) -> evaluate(events, task, count));
    }

    private static final class Experiment {
        private final ScenarioRun run;
        private final SystemAdapter adapter;
        private final TaskHandle task;
        private final Map<UUID, ReliabilityEvent> seen = new HashMap<>();
        private final EventRecorder history = new EventRecorder();
        private final Set<UUID> disputed = new HashSet<>();

        Experiment(ScenarioRun run, SystemAdapter adapter, TaskHandle task) {
            this.run = run;
            this.adapter = adapter;
            this.task = task;
        }

        void execute(EventRecorder recorder, int count, Duration timeout, boolean concurrent)
                throws InterruptedException {
            if (concurrent) {
                race();
                observe(timeout);
            } else {
                for (int i = 0; i < count; i++) {
                    submit();
                    observe(timeout);
                }
            }
            // Later polls can invalidate an earlier observation. Publish only undisputed IDs.
            history.events().stream().filter(e -> !disputed.contains(e.eventId())).forEach(recorder::record);
            if (!disputed.isEmpty()) {
                recorder.record(ReliabilityEvent.create(run, EVENT_ID_COLLISION, Instant.now(),
                        Optional.of(task), Optional.empty(), "Excluded disputed event IDs " + disputed));
            }
        }

        private synchronized void add(ReliabilityEvent event, boolean local) {
            var prior = seen.putIfAbsent(event.eventId(), event);
            if (prior != null) {
                if (!prior.equals(event)) disputed.add(event.eventId());
                return;
            }
            // Only the caller records attempts and return values. Check IDs before filtering.
            if (local || switch (event.type()) {
                case TASK_EXECUTION_OBSERVED, CLAIM_ACQUIRED, OWNERSHIP_REVOKED,
                     TASK_COMPLETED, TASK_SNAPSHOT_OBSERVED, EVENT_ID_COLLISION -> true;
                default -> false;
            }) history.record(event);
        }

        private void submit() throws InterruptedException {
            var call = ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                    Optional.of(task), Optional.empty(), "Submitting logical task");
            add(call, true);
            var result = adapter.submitTask(run, task, call.eventId());
            if (result == null) result = new OperationResult(INDETERMINATE, Optional.of("No response"));
            add(ReliabilityEvent.submission(run, task, Instant.now(), new SubmissionResult(call.eventId(), result)), true);
        }

        private void observe(Duration timeout) throws InterruptedException {
            var grant = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task()));
            collect();
            if (grant.isPresent()) {
                add(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                        Optional.of(task), grant, "Observed ownership grant"), true);
            }
            var stored = adapter.observeTask(run, task);
            if (stored != null && task.equals(stored.task())) {
                add(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                        Optional.of(task), Optional.empty(), "Read stored task", stored), true);
            }
            collect();
        }

        private void collect() {
            for (var event : adapter.eventsForRun(run)) {
                if (event.belongsTo(run) && task.equals(event.task().orElse(null))) add(event, false);
            }
        }

        private void race() throws InterruptedException {
            var ready = new CountDownLatch(2);
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                var done = new ExecutorCompletionService<Void>(pool);
                try {
                    for (int i = 0; i < 2; i++) {
                        done.submit(() -> {
                            ready.countDown();
                            ready.await();
                            submit();
                            return null;
                        });
                    }
                    done.take().get();
                    done.take().get();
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
    }

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskHandle task, int count) {
        var history = events.stream().filter(e -> e.task().equals(Optional.of(task))).toList();
        var ids = history.stream().map(ReliabilityEvent::eventId).toList();
        var calls = new HashSet<UUID>();
        var results = new HashMap<UUID, OperationResult.Outcome>();
        var resolved = new HashSet<UUID>();
        var executions = new HashSet<String>();
        var grants = new HashMap<String, Claim>();
        var revoked = new HashSet<String>();
        TaskSnapshot terminal = null;
        TaskSnapshot last = null;
        boolean completed = false;
        boolean uncertain = false;
        for (var event : history) {
            switch (event.type()) {
                case EVENT_ID_COLLISION -> uncertain = true;
                case TASK_COMPLETED -> completed = true;
                case TASK_SUBMITTED -> calls.add(event.eventId());
                case TASK_SUBMISSION_RESULT -> {
                    var result = (SubmissionResult) event.submission().orElseThrow();
                    uncertain |= !calls.contains(result.submissionId());
                    uncertain |= results.putIfAbsent(result.submissionId(), result.result().outcome()) != null;
                    last = null;
                }
                case TASK_EXECUTION_OBSERVED -> {
                    var binding = (TaskExecution) event.submission().orElseThrow();
                    if (!calls.contains(binding.submissionId())) {
                        uncertain = true;
                        continue;
                    }
                    resolved.add(binding.submissionId());
                    executions.add(binding.taskExecutionId());
                    if (executions.size() > 1) {
                        return new InvariantResult(INVARIANT, FAIL, "Distinct executions for one task.", ids);
                    }
                }
                case CLAIM_ACQUIRED, OWNERSHIP_REVOKED -> {
                    var claim = event.claim().orElse(null);
                    if (claim == null) {
                        uncertain = true;
                    } else if (event.type() == OWNERSHIP_REVOKED) {
                        revoked.add(claim.ownershipId());
                    } else {
                        var prior = grants.putIfAbsent(claim.ownershipId(), claim);
                        uncertain |= prior != null && !prior.equals(claim);
                    }
                }
                default -> { }
            }
            var snapshot = event.taskSnapshot().orElse(null);
            if (event.type() == TASK_SNAPSHOT_OBSERVED) last = snapshot;
            if (snapshot == null || snapshot.state() == UNKNOWN) continue;
            if (completed && (snapshot.state() == PENDING || snapshot.state() == RUNNING)) {
                return new InvariantResult(INVARIANT, FAIL, "Completed task became non-terminal.", ids);
            }
            if (terminal != null && !terminal.equals(snapshot)) {
                return new InvariantResult(INVARIANT, FAIL, "Stored terminal result changed.", ids);
            }
            if (snapshot.activeClaim().map(c -> revoked.contains(c.ownershipId())).orElse(false)) {
                return new InvariantResult(INVARIANT, FAIL, "A revoked grant is active again.", ids);
            }
            if (snapshot.state() == SUCCEEDED || snapshot.state() == FAILED || snapshot.state() == CANCELLED) {
                if (snapshot.activeClaim().isPresent()) {
                    return new InvariantResult(INVARIANT, FAIL, "Terminal task retains active ownership.", ids);
                }
                terminal = snapshot;
            }
        }
        // The final evidence poll can reveal completion after the last stored-state read.
        if (completed && last != null && (last.state() == PENDING || last.state() == RUNNING)) {
            return new InvariantResult(INVARIANT, FAIL, "Final non-terminal state conflicts with completion.", ids);
        }
        if (uncertain || calls.size() != count || !results.keySet().equals(calls)
                || !results.containsValue(ACCEPTED) || results.containsValue(INDETERMINATE)
                || results.entrySet().stream().anyMatch(e -> e.getValue() == ACCEPTED && !resolved.contains(e.getKey()))) {
            return new InvariantResult(INVARIANT, INCONCLUSIVE, "Submission outcomes or execution identities are uncertain.", ids);
        }
        // A new grant can be a legitimate handoff. Unresolved grants alone prove no duplicate.
        var outstanding = new HashMap<>(grants);
        revoked.forEach(outstanding::remove);
        if (grants.isEmpty() || outstanding.size() > 1 || last == null || last.state() == UNKNOWN
                || last.state() == PENDING
                || (last.state() == RUNNING && last.activeClaim().filter(outstanding::containsValue).isEmpty())) {
            return new InvariantResult(INVARIANT, INCONCLUSIVE, "Missing or inconsistent grant or final state.", ids);
        }
        return new InvariantResult(INVARIANT, PASS, "Submissions resolved to one consistent execution.", ids);
    }
}
