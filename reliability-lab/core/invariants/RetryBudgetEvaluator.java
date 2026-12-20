package core.invariants;

import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static core.invariants.InvariantStatus.FAIL;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.invariants.InvariantStatus.UNSUPPORTED;

/** Evaluates INV-006 for one task in a scenario, in recording order. */
public final class RetryBudgetEvaluator {
    public static final Invariant INVARIANT = new Invariant("INV-006", "Retries respect the configured attempt budget",
            "The initial execution and its retries must fit within the configured maximum attempt count.");

    public enum AttemptNumbering {
        ZERO_BASED(0),
        ONE_BASED(1);

        private final int first;

        AttemptNumbering(int first) {
            this.first = first;
        }
    }

    public enum AttemptCounting {
        /** Each new ownership grant consumes an attempt, even when its number is reused. */
        PER_GRANT,
        /** Reacquisition of the same numbered attempt continues that attempt. */
        PER_ATTEMPT_NUMBER
    }

    /**
     * maxAttempts includes the initial execution. For a budget of three, valid numbers
     * are 0 through 2 or 1 through 3. Adapters map target exhaustion states to TaskState.
     */
    public record AttemptBudget(int maxAttempts, AttemptNumbering numbering, AttemptCounting counting,
                                Set<TaskState> exhaustionStates) {
        public AttemptBudget {
            if (maxAttempts < 1) {
                throw new IllegalArgumentException("maxAttempts must be positive");
            }
            Objects.requireNonNull(numbering, "numbering");
            Objects.requireNonNull(counting, "counting");
            exhaustionStates = Set.copyOf(exhaustionStates);
            if (exhaustionStates.isEmpty()
                    || !Set.of(TaskState.FAILED, TaskState.CANCELLED).containsAll(exhaustionStates)) {
                throw new IllegalArgumentException("Supply terminal failure or cancellation states for exhaustion");
            }
        }
    }

    /**
     * Only CLAIM_ACQUIRED establishes a grant. A pass requires a complete grant
     * history followed by stored success or exhaustion evidence for the last grant.
     * An absent budget indicates that the retry configuration could not be established.
     */
    public InvariantResult evaluate(List<ReliabilityEvent> history, String scenarioId, TaskHandle task,
                                    Optional<AttemptBudget> budget, boolean retryBudgetSupported) {
        Objects.requireNonNull(history, "history");
        Objects.requireNonNull(scenarioId, "scenarioId");
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(budget, "budget");
        if (scenarioId.isBlank()) {
            throw new IllegalArgumentException("scenarioId must not be blank");
        }
        if (!retryBudgetSupported) {
            return new InvariantResult(INVARIANT, UNSUPPORTED,
                    "The target cannot exercise or expose retry-budget behavior.", List.of());
        }
        if (budget.isEmpty()) {
            return new InvariantResult(INVARIANT, INCONCLUSIVE, "The configured attempt budget is unknown.", List.of());
        }

        AttemptHistory attempts = new AttemptHistory(budget.get());
        for (ReliabilityEvent event : history) {
            if (scenarioId.equals(event.scenarioId()) && event.task().filter(task::equals).isPresent()) {
                attempts.observe(event);
            }
        }
        return attempts.result();
    }

    private static final class AttemptHistory {
        private final AttemptBudget budget;
        private final Map<UUID, ReliabilityEvent> observations = new HashMap<>();
        private final Map<String, Claim> grants = new HashMap<>();
        private final Set<Integer> numbers = new HashSet<>();
        private final List<UUID> evidence = new ArrayList<>();
        private Claim lastGrant;
        private TaskState lastState = TaskState.UNKNOWN;
        private boolean incomplete;
        private boolean exceeded;

        private AttemptHistory(AttemptBudget budget) {
            this.budget = budget;
        }

        private void observe(ReliabilityEvent event) {
            if (exceeded) {
                return;
            }
            ReliabilityEvent previous = observations.putIfAbsent(event.eventId(), event);
            if (previous != null) {
                incomplete |= !previous.equals(event);
                return;
            }
            switch (event.type()) {
                case CLAIM_ACQUIRED -> observeGrant(event);
                case TASK_COMPLETED, TASK_SNAPSHOT_OBSERVED -> observeStoredState(event);
                default -> { }
            }
        }

        private void observeGrant(ReliabilityEvent event) {
            Claim claim = event.claim().orElse(null);
            if (claim == null || claim.attempt() < budget.numbering().first) {
                incomplete = true;
                evidence.add(event.eventId());
                return;
            }
            Claim previous = grants.putIfAbsent(claim.ownershipId(), claim);
            if (previous != null) {
                if (!previous.equals(claim)) {
                    incomplete = true;
                    evidence.add(event.eventId());
                }
                return;
            }

            evidence.add(event.eventId());
            int index = claim.attempt() - budget.numbering().first;
            if (index > numbers.size() || (lastGrant != null && claim.attempt() < lastGrant.attempt())) {
                incomplete = true;
            }
            numbers.add(claim.attempt());
            lastGrant = claim;
            lastState = TaskState.UNKNOWN;
            exceeded = index >= budget.maxAttempts() || attemptCount() > budget.maxAttempts();
        }

        private int attemptCount() {
            return budget.counting() == AttemptCounting.PER_GRANT ? grants.size() : numbers.size();
        }

        private void observeStoredState(ReliabilityEvent event) {
            if (lastGrant == null || event.taskSnapshot().isEmpty()) {
                return;
            }
            if (event.claim().isPresent() && !event.claim().get().ownershipId().equals(lastGrant.ownershipId())) {
                return;
            }
            TaskSnapshot snapshot = event.taskSnapshot().get();
            evidence.add(event.eventId());
            lastState = snapshot.activeClaim().isEmpty() ? snapshot.state() : TaskState.UNKNOWN;
        }

        private InvariantResult result() {
            if (exceeded) {
                return new InvariantResult(INVARIANT, FAIL,
                        "Grant %s for attempt number %d exceeded the budget of %d attempts."
                                .formatted(lastGrant.ownershipId(), lastGrant.attempt(), budget.maxAttempts()), evidence);
            }
            if (incomplete || lastGrant == null) {
                return new InvariantResult(INVARIANT, INCONCLUSIVE,
                        "The granted attempts could not be established consistently.", evidence);
            }
            if (lastState == TaskState.SUCCEEDED) {
                return new InvariantResult(INVARIANT, PASS, "The task succeeded within its attempt budget.", evidence);
            }
            if (attemptCount() == budget.maxAttempts() && budget.exhaustionStates().contains(lastState)) {
                return new InvariantResult(INVARIANT, PASS,
                        "The task reached its configured exhaustion state after the permitted attempts.", evidence);
            }
            return new InvariantResult(INVARIANT, INCONCLUSIVE,
                    "The history establishes neither successful completion nor terminal budget exhaustion.", evidence);
        }
    }
}
