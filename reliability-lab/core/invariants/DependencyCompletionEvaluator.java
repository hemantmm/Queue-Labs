package core.invariants;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.TaskDependency;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static core.invariants.InvariantStatus.FAIL;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.invariants.InvariantStatus.UNSUPPORTED;

/** Evaluates INV-007 for a downstream task whose declared prerequisites must all succeed. */
public final class DependencyCompletionEvaluator {
    public static final Invariant INVARIANT = new Invariant("INV-007",
            "Downstream tasks respect dependency completion",
            "Every required prerequisite must succeed before the downstream task receives its first execution grant.");

    /**
     * Supply the scenario history, including prerequisite observations. Declarations must
     * cover the configured set before the first grant. All sequencing uses recording order.
     */
    public InvariantResult evaluate(List<ReliabilityEvent> history, String scenarioId, TaskHandle downstream,
                                    boolean dependencySupported) {
        Objects.requireNonNull(history, "history");
        Objects.requireNonNull(scenarioId, "scenarioId");
        Objects.requireNonNull(downstream, "downstream");
        if (scenarioId.isBlank()) {
            throw new IllegalArgumentException("scenarioId must not be blank");
        }
        if (!dependencySupported) {
            return new InvariantResult(INVARIANT, UNSUPPORTED,
                    "The target cannot exercise or expose these prerequisite relationships.", List.of());
        }

        // Identify the relevant tasks first so earlier completion observations are retained.
        List<ReliabilityEvent> events = List.copyOf(history);
        Map<TaskHandle, Prerequisite> prerequisites = new HashMap<>();
        for (ReliabilityEvent event : events) {
            if (scenarioId.equals(event.scenarioId()) && event.type() == EventType.DEPENDENCY_DECLARED) {
                TaskDependency dependency = event.dependency().orElseThrow();
                if (downstream.equals(dependency.downstream())) {
                    prerequisites.computeIfAbsent(dependency.prerequisite(), ignored -> new Prerequisite());
                }
            }
        }

        Map<UUID, ReliabilityEvent> evidence = new LinkedHashMap<>();
        boolean started = false;
        boolean ambiguous = false;
        for (ReliabilityEvent event : events) {
            if (!scenarioId.equals(event.scenarioId()) || event.task().isEmpty()) {
                continue;
            }
            TaskHandle task = event.task().get();
            boolean relevant = switch (event.type()) {
                case DEPENDENCY_DECLARED, CLAIM_ACQUIRED -> downstream.equals(task);
                case TASK_COMPLETED, TASK_SNAPSHOT_OBSERVED -> prerequisites.containsKey(task);
                default -> false;
            };
            if (!relevant) {
                continue;
            }
            ReliabilityEvent previous = evidence.putIfAbsent(event.eventId(), event);
            if (previous != null) {
                ambiguous |= !previous.equals(event);
                continue;
            }
            if (event.type() == EventType.DEPENDENCY_DECLARED) {
                TaskDependency dependency = event.dependency().orElseThrow();
                ambiguous |= dependency.prerequisiteCount() != prerequisites.size();
                if (!started) {
                    prerequisites.get(dependency.prerequisite()).declared = true;
                }
            } else if (event.type() == EventType.CLAIM_ACQUIRED) {
                ambiguous |= !started && event.claim().isEmpty();
                started |= event.claim().isPresent();
            } else {
                prerequisites.get(task).observe(event, started);
            }
        }

        List<UUID> ids = List.copyOf(evidence.keySet());
        if (ambiguous || prerequisites.isEmpty() || prerequisites.values().stream().anyMatch(p -> !p.declared)) {
            return new InvariantResult(INVARIANT, INCONCLUSIVE,
                    "The dependency declarations or execution observations are incomplete or conflicting.", ids);
        }
        if (!started) {
            return new InvariantResult(INVARIANT, INCONCLUSIVE,
                    "The downstream task has no confirmed execution grant.", ids);
        }
        boolean allSucceeded = true;
        for (Prerequisite prerequisite : prerequisites.values()) {
            if (!prerequisite.conflicting && prerequisite.provesViolation()) {
                return new InvariantResult(INVARIANT, FAIL,
                        "The downstream task started while a prerequisite was unfinished, failed, or cancelled.", ids);
            }
            allSucceeded &= !prerequisite.conflicting && prerequisite.stateAtStart == TaskState.SUCCEEDED;
        }
        if (!allSucceeded) {
            return new InvariantResult(INVARIANT, INCONCLUSIVE,
                    "Successful completion before the grant could not be established for every prerequisite.", ids);
        }
        return new InvariantResult(INVARIANT, PASS,
                "Every declared prerequisite succeeded before the downstream execution grant.", ids);
    }

    private static final class Prerequisite {
        private boolean declared;
        private boolean completedBeforeStart;
        private TaskState stateAtStart = TaskState.UNKNOWN;
        private TaskState terminalState = TaskState.UNKNOWN;
        private boolean unfinishedAtStart;
        private boolean conflicting;

        private void observe(ReliabilityEvent event, boolean started) {
            boolean completion = event.type() == EventType.TASK_COMPLETED;
            TaskState state = event.taskSnapshot().map(TaskSnapshot::state).orElse(TaskState.UNKNOWN);
            if (state == TaskState.RUNNING || state == TaskState.PENDING) {
                conflicting |= completion || completedBeforeStart || terminalState != TaskState.UNKNOWN;
                unfinishedAtStart |= started;
                return;
            }
            if (state != TaskState.UNKNOWN) {
                conflicting |= event.taskSnapshot().flatMap(TaskSnapshot::activeClaim).isPresent();
                conflicting |= terminalState != TaskState.UNKNOWN && terminalState != state;
                terminalState = state;
                if (!started) {
                    stateAtStart = state;
                }
            }
            if (!started) {
                completedBeforeStart |= completion || state != TaskState.UNKNOWN;
            } else if (completion && !completedBeforeStart) {
                // A completion event establishes when the task finished. A later read alone cannot.
                unfinishedAtStart = true;
            }
        }

        private boolean provesViolation() {
            return unfinishedAtStart || stateAtStart == TaskState.FAILED || stateAtStart == TaskState.CANCELLED;
        }
    }
}
