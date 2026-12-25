package core.scenarios;

import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.invariants.InvariantResult;
import core.invariants.StaleResultOverwriteEvaluator;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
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

/** INV-005 applied to repeated deliveries, followed by a distinct conflicting proposal. */
public final class DuplicateCompletionScenario {
    public static final String ID = "duplicate-completion";

    private DuplicateCompletionScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        return create(task, 2, timeout);
    }

    /** The delivery count includes the first submission. Each adapter call has its own timeout. */
    public static Scenario create(TaskHandle task, int deliveries, Duration timeout) {
        return scenario(task, deliveries, timeout, false);
    }

    /** Race two copies. Without delivery IDs, overlapping responses cannot establish a pass. */
    public static Scenario concurrent(TaskHandle task, Duration timeout) {
        return scenario(task, 2, timeout, true);
    }

    private static Scenario scenario(TaskHandle task, int deliveries, Duration timeout, boolean concurrent) {
        var original = new TaskSnapshot(task, SUCCEEDED, Optional.empty(),
                Map.of("result", "original"), Optional.empty());
        var conflict = new TaskSnapshot(task, FAILED, Optional.empty(), Map.of(), Optional.of("conflicting result"));
        return replay(new Replay(ID, "Replay one completion and challenge its stored result.", original, conflict),
                deliveries, timeout, concurrent);
    }

    /** Immutable proposals are shared across runs. Each run allocates its own request identities. */
    record Replay(String id, String description, TaskSnapshot original, TaskSnapshot conflict) {}

    static Scenario replay(Replay replay, int deliveries, Duration timeout, boolean concurrent) {
        var task = replay.original().task();
        Objects.requireNonNull(timeout, "timeout");
        if (deliveries < 2 || !timeout.isPositive()) {
            throw new IllegalArgumentException("Require at least two deliveries and a positive timeout");
        }
        if (!task.equals(replay.conflict().task()) || replay.original().equals(replay.conflict())
                || replay.conflict().state() == CANCELLED) {
            throw new IllegalArgumentException("Require a distinct conflicting worker completion for the same task");
        }
        var required = EnumSet.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION,
                COMPLETION_SUBMISSION, EVIDENCE_COLLECTION);
        if (replay.original().state() == CANCELLED) {
            required.add(CANCELLATION_SUBMISSION);
        }
        if (concurrent) {
            required.add(CONCURRENT_COMPLETION);
        }
        return new Scenario(replay.id(), replay.description(), required,
                (run, adapter, recorder) -> {
                    if (adapter.submitTask(run, task).outcome() != ACCEPTED) {
                        return;
                    }
                    recorder.record(ReliabilityEvent.create(run, TASK_SUBMITTED, Instant.now(),
                            Optional.of(task), Optional.empty(), "Submission confirmed"));
                    var grant = adapter.awaitClaim(run, task, timeout).filter(c -> task.equals(c.task()));
                    if (grant.isEmpty()) {
                        return;
                    }
                    var initial = adapter.observeTask(run, task);
                    if (initial == null || !task.equals(initial.task()) || initial.state() != RUNNING
                            || !initial.activeClaim().equals(grant)) {
                        return;
                    }
                    recorder.record(ReliabilityEvent.create(run, CLAIM_ACQUIRED, Instant.now(),
                            Optional.of(task), grant, "Active grant confirmed", initial));
                    new Experiment(run, adapter, grant.get(), timeout).execute(recorder, replay, deliveries, concurrent);
                }, INVARIANT, (events, supported) -> evaluate(events, replay, deliveries, concurrent));
    }

    private static final class Experiment {
        private final ScenarioRun run;
        private final SystemAdapter adapter;
        private final Claim grant;
        private final Duration timeout;
        private final Map<UUID, ReliabilityEvent> seen = new HashMap<>();
        private final EventRecorder history = new EventRecorder();
        private final Set<UUID> conflictingIds = new HashSet<>();

        private Experiment(ScenarioRun run, SystemAdapter adapter, Claim grant, Duration timeout) {
            this.run = run;
            this.adapter = adapter;
            this.grant = grant;
            this.timeout = timeout;
        }

        private void execute(EventRecorder recorder, Replay replay, int deliveries, boolean concurrent)
                throws InterruptedException {
            var original = new CompletionRequest(UUID.randomUUID(), replay.original());
            collect();
            if (concurrent) {
                race(original);
                observe();
            } else {
                for (int i = 0; i < deliveries; i++) {
                    send(original);
                    observe();
                }
            }
            var conflict = new CompletionRequest(UUID.randomUUID(), replay.conflict());
            send(conflict);
            observe();
            // A later read can invalidate an ID already staged by an earlier delivery.
            history.events().stream().filter(e -> !conflictingIds.contains(e.eventId())).forEach(recorder::record);
        }

        private void send(CompletionRequest request) throws InterruptedException {
            boolean cancellation = request.proposedResult().state() == CANCELLED;
            history.record(ReliabilityEvent.completion(run, COMPLETION_SUBMITTED, Instant.now(),
                    grant, request, Optional.empty(), cancellation ? "Deliver cancellation" : "Deliver completion"));
            if (cancellation) {
                adapter.submitCancellation(run, grant, request, timeout);
            } else {
                adapter.submitCompletion(run, grant, request, timeout);
            }
        }

        private void observe() {
            TaskSnapshot stored = adapter.observeTask(run, grant.task());
            collect();
            if (stored != null && grant.task().equals(stored.task())) {
                history.record(ReliabilityEvent.create(run, TASK_SNAPSHOT_OBSERVED, Instant.now(),
                        Optional.of(grant.task()), Optional.empty(), "Stored state after delivery", stored));
            }
        }

        private void collect() {
            for (var event : adapter.eventsForRun(run)) {
                if (!event.belongsTo(run) || !grant.task().equals(event.task().orElse(null))) {
                    continue;
                }
                var prior = seen.putIfAbsent(event.eventId(), event);
                if (prior != null) {
                    if (!prior.equals(event) && conflictingIds.add(event.eventId())) {
                        history.record(ReliabilityEvent.create(run, EVENT_ID_COLLISION, Instant.now(),
                                Optional.of(grant.task()), Optional.empty(),
                                "Excluded conflicting observations for event " + event.eventId()));
                    }
                    continue;
                }
                switch (event.type()) {
                    case COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED,
                            TASK_COMPLETED, TASK_SNAPSHOT_OBSERVED, CLAIM_ACQUIRED, OWNERSHIP_REVOKED,
                            EVENT_ID_COLLISION ->
                            history.record(event);
                    default -> { }
                }
            }
        }

        private void race(CompletionRequest request) throws InterruptedException {
            var ready = new CountDownLatch(2);
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                var done = new ExecutorCompletionService<Void>(pool);
                try {
                    for (int i = 0; i < 2; i++) {
                        done.submit(() -> {
                            ready.countDown();
                            ready.await();
                            send(request);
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

    private static InvariantResult evaluate(List<ReliabilityEvent> events, Replay replay, int deliveries,
                                            boolean concurrent) {
        var ids = events.stream().map(ReliabilityEvent::eventId).toList();
        var stale = new StaleResultOverwriteEvaluator().evaluate(events, true);
        if (stale.status() == FAIL) {
            return new InvariantResult(INVARIANT, FAIL, stale.explanation(), stale.evidenceEventIds());
        }

        // Overlapping copies share a single observation window. Serial calls have one window each.
        var starts = new ArrayList<Integer>();
        int submissions = 0;
        TaskSnapshot terminal = null;
        Claim owner = null;
        boolean ambiguous = false;
        boolean collision = false;
        record Grant(TaskHandle task, String ownershipId) {}
        var firstCompletionByGrant = new HashMap<Grant, UUID>();
        int completions = 0;
        for (int i = 0; i < events.size(); i++) {
            var event = events.get(i);
            switch (event.type()) {
                case EVENT_ID_COLLISION -> collision = true;
                case CLAIM_ACQUIRED -> {
                    if (owner == null) {
                        owner = event.claim().orElse(null);
                    } else {
                        ambiguous |= !event.claim().equals(Optional.of(owner));
                    }
                }
                case OWNERSHIP_REVOKED -> ambiguous = true;
                case COMPLETION_SUBMITTED -> {
                    submissions++;
                    if (!concurrent || submissions != 2) {
                        starts.add(i);
                    }
                }
                case TASK_COMPLETED -> {
                    if (event.claim().isPresent()) {
                        var claim = event.claim().get();
                        var grant = new Grant(claim.task(), claim.ownershipId());
                        var first = firstCompletionByGrant.putIfAbsent(grant, event.eventId());
                        if (first != null && !first.equals(event.eventId())) {
                            return new InvariantResult(INVARIANT, FAIL,
                                    "The same ownership grant completed the task twice.",
                                    List.of(first, event.eventId()));
                        }
                    }
                    completions++;
                    ambiguous |= starts.size() != 1 || !event.claim().equals(Optional.ofNullable(owner));
                }
                case COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED -> ambiguous |= starts.isEmpty();
                default -> { }
            }
            var state = event.taskSnapshot().orElse(null);
            if (state == null || state.state() == UNKNOWN) {
                continue;
            }
            if (state.activeClaim().isPresent() && !state.activeClaim().get().equals(owner)) {
                ambiguous = true;
            }
            boolean finished = state.state() == SUCCEEDED || state.state() == FAILED || state.state() == CANCELLED;
            if ((terminal != null && !terminal.equals(state)) || (completions > 0 && !finished)) {
                return new InvariantResult(INVARIANT, FAIL, "Stored task data changed after completion.", ids);
            }
            if (finished) {
                ambiguous |= starts.isEmpty() || (starts.size() == 1 && event.type() == COMPLETION_RECEIVED);
                if (state.activeClaim().isPresent()) {
                    return new InvariantResult(INVARIANT, FAIL, "A terminal task retained active ownership.", ids);
                }
                terminal = state;
            }
        }

        var uncertain = new InvariantResult(INVARIANT, INCONCLUSIVE,
                "One terminal transition and a receipt, decision and stored result for each delivery are required.", ids);
        if (owner == null || submissions != deliveries + 1) {
            return uncertain;
        }
        var original = events.get(starts.getFirst()).completionRequest().orElse(null);
        boolean complete = !ambiguous && completions == 1;
        boolean accepted = false;
        boolean originalCompleted = false;
        for (int i = 0; i < starts.size(); i++) {
            boolean conflict = i == starts.size() - 1;
            int end = conflict ? events.size() : starts.get(i + 1);
            var window = events.subList(starts.get(i), end);
            var request = window.getFirst().completionRequest().orElse(null);
            if (request == null) {
                return uncertain;
            }
            complete &= request.proposedResult().equals(conflict ? replay.conflict() : replay.original());
            if (conflict ? request.requestId().equals(original.requestId())
                    || request.proposedResult().equals(original.proposedResult()) : !request.equals(original)) {
                return uncertain;
            }
            if (!conflict && request.proposedResult().equals(replay.original())) {
                originalCompleted |= confirmsTransition(window, owner, replay.original());
            }
            var decision = decision(window, owner, request, concurrent && !conflict);
            if (decision == null) {
                complete = false;
                continue;
            }
            if (!conflict && decision.type() == COMPLETION_ACCEPTED) {
                accepted = true;
            }
            if (conflict && (accepted || originalCompleted) && decision.type() == COMPLETION_ACCEPTED) {
                return new InvariantResult(INVARIANT, FAIL, "The target accepted conflicting terminal results.", ids);
            }
            var last = window.getLast();
            var stored = last.type() == TASK_SNAPSHOT_OBSERVED ? last.taskSnapshot().orElse(null) : null;
            if (!ambiguous && accepted && stored != null && stored.state() != UNKNOWN
                    && !original.proposedResult().equals(stored)) {
                return new InvariantResult(INVARIANT, FAIL, "The stored result contradicts the accepted request.", ids);
            }
            complete &= original.proposedResult().equals(stored);
            if (i == 0 || conflict) {
                complete &= decision.type() == (conflict ? COMPLETION_REJECTED : COMPLETION_ACCEPTED);
            }
        }
        if (collision) {
            return new InvariantResult(INVARIANT, INCONCLUSIVE,
                    "Conflicting observations shared an event ID and were excluded.", ids);
        }
        if (concurrent) {
            return new InvariantResult(INVARIANT, INCONCLUSIVE,
                    "The shared request ID cannot identify individual overlapping deliveries.", ids);
        }
        if (!complete) {
            return uncertain;
        }
        return new InvariantResult(INVARIANT, PASS,
                "The repeated request preserved one terminal result and the conflicting request was rejected.", ids);
    }

    /** The transition can carry its own state or be confirmed by a subsequent read in this delivery. */
    private static boolean confirmsTransition(List<ReliabilityEvent> window, Claim owner, TaskSnapshot expected) {
        if (!owner.task().equals(expected.task())) {
            return false;
        }
        boolean transitioned = false;
        for (var event : window) {
            if (!owner.task().equals(event.task().orElse(null))) {
                continue;
            }
            if (event.type() == CLAIM_ACQUIRED || event.type() == OWNERSHIP_REVOKED) {
                transitioned = false;
                continue;
            }
            if (event.type() == TASK_COMPLETED) {
                transitioned = event.claim().map(Claim::ownershipId).filter(owner.ownershipId()::equals).isPresent();
            } else if (event.type() != TASK_SNAPSHOT_OBSERVED) {
                continue;
            } else if (event.claim().isPresent() && !event.claim().get().ownershipId().equals(owner.ownershipId())) {
                transitioned = false;
            }
            if (transitioned && event.taskSnapshot().filter(s -> s.state() == expected.state()).isPresent()) {
                return true;
            }
        }
        return false;
    }

    /** A race can establish acceptance of the proposal without identifying which copy won. */
    private static ReliabilityEvent decision(List<ReliabilityEvent> window, Claim owner, CompletionRequest request,
                                            boolean overlap) {
        int receipts = 0;
        int decisions = 0;
        ReliabilityEvent outcome = null;
        for (var event : window) {
            switch (event.type()) {
                case COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED -> {
                    if (!event.claim().equals(Optional.of(owner)) || !event.completionRequest().equals(Optional.of(request))) {
                        return null;
                    }
                    if (event.type() == COMPLETION_RECEIVED) {
                        receipts++;
                    } else if (event.type() != COMPLETION_SUBMITTED) {
                        if (++decisions > receipts) {
                            return null;
                        }
                        if (outcome == null || event.type() == COMPLETION_ACCEPTED) {
                            outcome = event;
                        }
                    }
                }
                case TASK_COMPLETED -> {
                    if (receipts == 0) {
                        return null;
                    }
                }
                default -> { }
            }
        }
        return receipts == (overlap ? 2 : 1) && decisions == receipts ? outcome : null;
    }
}
