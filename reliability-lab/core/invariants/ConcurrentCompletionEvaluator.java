package core.invariants;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.CompletionRequest;
import core.model.TaskSnapshot;
import core.model.TaskState;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import static core.events.EventType.COMPLETION_ACCEPTED;
import static core.invariants.InvariantStatus.FAIL;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.invariants.InvariantStatus.UNSUPPORTED;

/** Evaluates INV-005 for two competing completion requests on one task execution. */
public final class ConcurrentCompletionEvaluator {
    public static final Invariant INVARIANT = new Invariant("INV-005",
            "Concurrent updates preserve valid execution state",
            "Competing completions must preserve one consistent terminal state, output, and error.");

    private final Set<TaskState> terminalStates;

    public ConcurrentCompletionEvaluator() {
        this(Set.of(TaskState.SUCCEEDED, TaskState.FAILED, TaskState.CANCELLED));
    }

    /**
     * Adapters map target states to TaskState. Within a single execution, terminal data
     * is final, other known states are non-terminal, and UNKNOWN supplies no state evidence.
     */
    public ConcurrentCompletionEvaluator(Set<TaskState> terminalStates) {
        this.terminalStates = Set.copyOf(terminalStates);
        if (this.terminalStates.isEmpty() || this.terminalStates.contains(TaskState.UNKNOWN)) {
            throw new IllegalArgumentException("Supply at least one terminal state and exclude UNKNOWN");
        }
    }

    /**
     * Both requests must be received before either outcome or observed completion in recording order.
     * A snapshot on the last outcome or a subsequent observation supplies the final stored data.
     */
    public InvariantResult evaluate(List<ReliabilityEvent> history, String scenarioId, Claim claim,
                                    boolean concurrentCompletionSupported) {
        Objects.requireNonNull(history, "history");
        Objects.requireNonNull(scenarioId, "scenarioId");
        Objects.requireNonNull(claim, "claim");
        if (scenarioId.isBlank()) {
            throw new IllegalArgumentException("scenarioId must not be blank");
        }
        if (!concurrentCompletionSupported) {
            return new InvariantResult(INVARIANT, UNSUPPORTED,
                    "The target cannot exercise concurrent completion requests.", List.of());
        }

        Race race = new Race(claim);
        for (ReliabilityEvent event : history) {
            if (scenarioId.equals(event.scenarioId()) && event.task().filter(claim.task()::equals).isPresent()) {
                race.observe(event);
            }
        }
        return race.result();
    }

    private static boolean sameData(TaskSnapshot first, TaskSnapshot second) {
        return first.state() == second.state() && first.outputs().equals(second.outputs())
                && first.error().equals(second.error());
    }

    private final class Race {
        private final Claim claim;
        private final List<UUID> evidence = new ArrayList<>();
        private final Map<UUID, CompletionRequest> submitted = new HashMap<>();
        private final Set<UUID> received = new HashSet<>();
        private final Map<UUID, EventType> outcomes = new HashMap<>();
        private boolean acquired;
        private boolean initialStateConfirmed;
        private boolean ambiguous;
        private boolean completed;
        private TaskSnapshot terminalData;
        private TaskSnapshot finalSnapshot;
        private String violation;

        private Race(Claim claim) {
            this.claim = claim;
        }

        private boolean matchesGrant(Claim observed) {
            return claim.ownershipId().equals(observed.ownershipId());
        }

        private void observe(ReliabilityEvent event) {
            boolean sameGrant = event.claim().filter(this::matchesGrant).isPresent();
            if (event.type() == EventType.CLAIM_ACQUIRED && sameGrant) {
                acquired = true;
            }
            if (!acquired) {
                return;
            }
            switch (event.type()) {
                case CLAIM_ACQUIRED -> ambiguous |= !sameGrant;
                case OWNERSHIP_REVOKED -> {
                    if (!sameGrant) {
                        return;
                    }
                    ambiguous = true;
                }
                case COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED -> {
                    if (!sameGrant || event.completionRequest().isEmpty()) {
                        ambiguous = true;
                    } else {
                        observeRequest(event.type(), event.completionRequest().get());
                    }
                }
                case TASK_COMPLETED, TASK_SNAPSHOT_OBSERVED -> {
                    if (event.claim().isPresent() && !sameGrant) {
                        ambiguous = true;
                    }
                    completed |= event.type() == EventType.TASK_COMPLETED;
                }
                default -> {
                    return;
                }
            }
            evidence.add(event.eventId());
            event.taskSnapshot().ifPresent(snapshot -> observeSnapshot(snapshot, event.type()));
        }

        private void observeRequest(EventType stage, CompletionRequest request) {
            UUID id = request.requestId();
            if (stage == EventType.COMPLETION_SUBMITTED) {
                CompletionRequest previous = submitted.putIfAbsent(id, request);
                if (previous != null || !initialStateConfirmed || completed
                        || !terminalStates.contains(request.proposedResult().state())) {
                    ambiguous = true;
                }
                return;
            }
            if (!request.equals(submitted.get(id))) {
                ambiguous = true;
                return;
            }
            if (stage == EventType.COMPLETION_RECEIVED) {
                if (completed || !outcomes.isEmpty() || !received.add(id)) {
                    ambiguous = true;
                }
            } else if (!received.contains(id) || outcomes.putIfAbsent(id, stage) != null) {
                ambiguous = true;
            }
        }

        private void observeSnapshot(TaskSnapshot snapshot, EventType stage) {
            if (snapshot.activeClaim().isPresent() && !matchesGrant(snapshot.activeClaim().get())) {
                ambiguous = true;
            }
            if (outcomes.size() == 2) {
                finalSnapshot = snapshot;
            }
            if (snapshot.state() == TaskState.UNKNOWN) {
                return;
            }
            if (terminalStates.contains(snapshot.state())) {
                // Receipt snapshots show stored data before the target processes the request.
                if (stage == EventType.COMPLETION_RECEIVED) {
                    ambiguous = true;
                }
                if (terminalData != null && !sameData(terminalData, snapshot)) {
                    violation = "Stored state, outputs, or error changed after the task became terminal.";
                }
                terminalData = snapshot;
                completed = true;
            } else if (completed) {
                violation = "The task regressed from a terminal state to a non-terminal state.";
            } else if (submitted.isEmpty()) {
                initialStateConfirmed = snapshot.activeClaim().filter(this::matchesGrant).isPresent();
            }
        }

        private InvariantResult result() {
            if (ambiguous || submitted.size() != 2 || received.size() != 2 || outcomes.size() != 2) {
                return new InvariantResult(INVARIANT, INCONCLUSIVE,
                        "The initial execution, overlapping receipts, or distinct request outcomes are uncertain.",
                        evidence);
            }
            List<CompletionRequest> proposals = List.copyOf(submitted.values());
            if (sameData(proposals.getFirst().proposedResult(), proposals.getLast().proposedResult())) {
                return new InvariantResult(INVARIANT, INCONCLUSIVE,
                        "The competing requests proposed indistinguishable results.", evidence);
            }
            List<CompletionRequest> accepted = proposals.stream()
                    .filter(request -> outcomes.get(request.requestId()) == COMPLETION_ACCEPTED).toList();
            if (accepted.size() == 2) {
                return new InvariantResult(INVARIANT, FAIL, "The target accepted conflicting terminal results.", evidence);
            }
            if (violation != null) {
                return new InvariantResult(INVARIANT, FAIL, violation, evidence);
            }
            if (accepted.isEmpty() || finalSnapshot == null || finalSnapshot.state() == TaskState.UNKNOWN) {
                return new InvariantResult(INVARIANT, INCONCLUSIVE,
                        "A winning completion and its final stored data could not be established.", evidence);
            }
            if (!sameData(accepted.getFirst().proposedResult(), finalSnapshot)) {
                return new InvariantResult(INVARIANT, FAIL,
                        "The final stored state, outputs, or error disagree with the accepted completion.", evidence);
            }
            return new InvariantResult(INVARIANT, PASS,
                    "One request won and the stored terminal data matches its proposed result.", evidence);
        }
    }
}
