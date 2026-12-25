package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.invariants.InvariantResult;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.HashMap;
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
import static core.invariants.ConcurrentCompletionEvaluator.INVARIANT;
import static core.invariants.InvariantStatus.*;
import static core.model.OperationResult.Outcome.ACCEPTED;
import static core.model.TaskState.*;

/** Independent requests to cancel one running task under its original grant. */
public final class DuplicateTaskCancellationScenario {
    public static final String ID = "duplicate-task-cancellation";

    private DuplicateTaskCancellationScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        return create(task, 2, timeout);
    }

    /** Includes the first cancellation. Each call gets its own request ID and timeout. */
    public static Scenario create(TaskHandle task, int attempts, Duration timeout) {
        return scenario(task, attempts, timeout, false);
    }

    public static Scenario concurrent(TaskHandle task, Duration timeout) {
        return scenario(task, 2, timeout, true);
    }

    private static Scenario scenario(TaskHandle task, int attempts, Duration timeout, boolean concurrent) {
        Objects.requireNonNull(timeout, "timeout");
        if (attempts < 2 || !timeout.isPositive()) {
            throw new IllegalArgumentException("Require at least two cancellations and a positive timeout");
        }
        var proposal = new TaskSnapshot(task, CANCELLED, Optional.empty(), Map.of(), Optional.empty());
        var required = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                CANCELLATION_SUBMISSION, EVIDENCE_COLLECTION);
        if (concurrent) required.add(CONCURRENT_COMPLETION);

        return new Scenario(ID, "Cancel the same task repeatedly and verify one stable cancellation.", required,
                (run, adapter, recorder) -> {
                    if (adapter.submitTask(run, task).outcome() != ACCEPTED) return;
                    recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                            Optional.of(task), Optional.empty(), "Task accepted"));
                    var grant = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task()));
                    if (grant.isEmpty()) return;
                    var initial = adapter.observeTask(run, task);
                    if (initial == null || initial.state() != RUNNING || !initial.activeClaim().equals(grant)) return;
                    recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                            Optional.of(task), grant, "Active grant confirmed", initial));
                    new Experiment(run, adapter, grant.get(), proposal, timeout).execute(recorder, attempts, concurrent);
                }, INVARIANT, (events, supported) -> evaluate(events, proposal, attempts, concurrent));
    }

    private record Experiment(ScenarioRun run, SystemAdapter adapter, Claim grant,
                              TaskSnapshot proposal, Duration timeout) {
        void execute(EventRecorder recorder, int attempts, boolean concurrent) throws InterruptedException {
            var history = new EventRecorder();
            var seen = new HashMap<UUID, ReliabilityEvent>();
            var disputed = new HashSet<UUID>();
            collect(history, seen, disputed);
            int rounds = concurrent ? 1 : attempts;
            for (int i = 0; i < rounds; i++) {
                if (concurrent) race(history);
                else cancel(history);
                var stored = adapter.observeTask(run, grant.task());
                collect(history, seen, disputed);
                // An earlier adapter observation cannot replace an unavailable independent read.
                boolean valid = stored != null && grant.task().equals(stored.task());
                history.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                        Optional.of(grant.task()), Optional.empty(),
                        valid ? "Stored task after cancellation" : "No usable task observation",
                        valid ? stored : new TaskSnapshot(grant.task(), UNKNOWN, Optional.empty(), Map.of(), Optional.empty())));
            }
            // A later poll can invalidate a previously observed ID.
            history.events().stream().filter(e -> !disputed.contains(e.eventId())).forEach(recorder::record);
        }

        private void collect(EventRecorder history, Map<UUID, ReliabilityEvent> seen, Set<UUID> disputed) {
            for (var event : adapter.eventsForRun(run)) {
                if (!event.belongsTo(run) || !grant.task().equals(event.task().orElse(null))) continue;
                var prior = seen.putIfAbsent(event.eventId(), event);
                if (prior != null) {
                    if (!prior.equals(event) && disputed.add(event.eventId())) {
                        history.record(ReliabilityEvent.create(run, EVENT_ID_COLLISION, Instant.now(),
                                Optional.of(grant.task()), Optional.empty(), "Excluded disputed ID " + event.eventId()));
                    }
                    continue;
                }
                switch (event.type()) {
                    case COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED, TASK_COMPLETED,
                         TASK_SNAPSHOT_OBSERVED, CLAIM_ACQUIRED, OWNERSHIP_REVOKED, EVENT_ID_COLLISION ->
                            history.record(event);
                    default -> { }
                }
            }
        }

        private void cancel(EventRecorder history) throws InterruptedException {
            var request = new CompletionRequest(UUID.randomUUID(), proposal);
            history.record(ReliabilityEvent.completion(run, COMPLETION_SUBMITTED, Instant.now(),
                    grant, request, Optional.empty(), "Request cancellation"));
            adapter.submitCancellation(run, grant, request, timeout);
        }

        private void race(EventRecorder history) throws InterruptedException {
            var ready = new CountDownLatch(2);
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                var done = new ExecutorCompletionService<Void>(pool);
                try {
                    for (int i = 0; i < 2; i++) {
                        done.submit(() -> {
                            ready.countDown();
                            ready.await();
                            cancel(history);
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

    private static InvariantResult evaluate(List<ReliabilityEvent> events, TaskSnapshot proposal,
                                            int attempts, boolean concurrent) {
        var history = events.stream().filter(e -> e.task().equals(Optional.of(proposal.task()))).toList();
        var ids = history.stream().map(ReliabilityEvent::eventId).toList();
        var owner = history.stream().filter(e -> e.type() == CLAIM_ACQUIRED).findFirst()
                .flatMap(ReliabilityEvent::claim);
        var submitted = new HashSet<UUID>();
        var received = new HashSet<UUID>();
        var decided = new HashSet<UUID>();
        boolean ambiguous = owner.isEmpty();
        boolean accepted = false;
        UUID transition = null;
        TaskSnapshot terminal = null;
        TaskSnapshot lastRead = null;

        for (var event : history) {
            switch (event.type()) {
                case EVENT_ID_COLLISION -> ambiguous = true;
                case CLAIM_ACQUIRED -> ambiguous |= !event.claim().equals(owner);
                case OWNERSHIP_REVOKED -> ambiguous |= !event.claim().equals(owner) || received.isEmpty();
                case COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED -> {
                    var request = event.completionRequest().orElse(null);
                    if (request == null || !event.claim().equals(owner) || !proposal.equals(request.proposedResult())) {
                        ambiguous = true;
                        break;
                    }
                    UUID id = request.requestId();
                    if (event.type() == COMPLETION_SUBMITTED) {
                        if (!concurrent && !submitted.isEmpty()) {
                            ambiguous |= !accepted || transition == null || !decided.equals(submitted)
                                    || lastRead == null || lastRead.state() != CANCELLED;
                        }
                        ambiguous |= !submitted.add(id);
                        lastRead = null;
                    } else if (event.type() == COMPLETION_RECEIVED) {
                        ambiguous |= !submitted.contains(id) || !received.add(id);
                        if (concurrent) ambiguous |= !decided.isEmpty() || transition != null || terminal != null;
                    } else {
                        ambiguous |= !received.contains(id) || !decided.add(id);
                        accepted |= event.type() == COMPLETION_ACCEPTED;
                        lastRead = null;
                    }
                }
                case TASK_COMPLETED -> {
                    if (owner.isEmpty() || !event.claim().map(Claim::ownershipId).equals(owner.map(Claim::ownershipId))) {
                        ambiguous = true;
                    } else if (transition != null) {
                        return new InvariantResult(INVARIANT, FAIL, "Two terminal transitions for one grant.",
                                List.of(transition, event.eventId()));
                    } else {
                        // TASK_COMPLETED has no request ID. A later acceptance cannot explain this transition.
                        ambiguous |= !accepted || !event.claim().equals(owner);
                        transition = event.eventId();
                    }
                }
                case TASK_SNAPSHOT_OBSERVED -> lastRead = event.taskSnapshot().orElseThrow();
                default -> { }
            }

            var stored = event.taskSnapshot().orElse(null);
            if (stored == null || stored.state() == UNKNOWN) continue;
            boolean finished = stored.state() == CANCELLED || stored.state() == SUCCEEDED || stored.state() == FAILED;
            if ((terminal != null && !terminal.equals(stored)) || (transition != null && !finished)) {
                return new InvariantResult(INVARIANT, FAIL, "Stored terminal state or data changed.", ids);
            }
            if (finished) {
                if (stored.activeClaim().isPresent()) {
                    return new InvariantResult(INVARIANT, FAIL, "Terminal task retained active ownership.", ids);
                }
                if (terminal == null) {
                    ambiguous |= received.isEmpty() || event.type() == COMPLETION_RECEIVED;
                    terminal = stored;
                }
            } else if (stored.activeClaim().isPresent() && !stored.activeClaim().equals(owner)) {
                ambiguous = true;
            }
        }

        if (ambiguous || submitted.size() != attempts || !received.equals(submitted) || !decided.equals(submitted)
                || !accepted || transition == null || terminal == null || terminal.state() != CANCELLED
                || !terminal.equals(lastRead)) {
            return new InvariantResult(INVARIANT, INCONCLUSIVE,
                    "Need correlated decisions, one confirmed transition and a final cancelled task.", ids);
        }
        return new InvariantResult(INVARIANT, PASS, "Repeated cancellations preserved one terminal result.", ids);
    }
}
