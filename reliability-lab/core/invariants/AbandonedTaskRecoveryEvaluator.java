package core.invariants;

import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Evaluates INV-004 using recorded worker failures, recovery, and availability observations. */
public final class AbandonedTaskRecoveryEvaluator {
    public static final Invariant INVARIANT = new Invariant("INV-004",
            "Abandoned recoverable tasks eventually become available again",
            "Another worker must be able to acquire a recoverable task after its owner fails.");

    /**
     * Evaluates observations in recording order. A worker failure identifies its
     * active ownership grant. A deadline violation requires confirmed unavailability
     * strictly after the cutoff, measured on the clock used for failure and availability observations.
     */
    public InvariantResult evaluate(List<ReliabilityEvent> history, Instant recoveryDeadline, boolean recoverySupported) {
        List<ReliabilityEvent> events = List.copyOf(history);
        Objects.requireNonNull(recoveryDeadline, "recoveryDeadline");
        if (!recoverySupported) {
            return new InvariantResult(INVARIANT, InvariantStatus.UNSUPPORTED,
                    "The target lacks the capability to exercise abandoned-task recovery.", List.of());
        }

        Map<ScenarioTask, TaskHistory> tasks = new HashMap<>();
        List<Recovery> recoveries = new ArrayList<>();
        for (ReliabilityEvent event : events) {
            if (event.task().isPresent()) {
                ScenarioTask scope = new ScenarioTask(event.scenarioId(), event.task().get());
                tasks.computeIfAbsent(scope, ignored -> new TaskHistory()).observe(event, recoveryDeadline, recoveries);
            }
        }

        Set<UUID> evidence = new HashSet<>();
        boolean allRecovered = true;
        for (Recovery recovery : recoveries) {
            if (recovery.status == InvariantStatus.FAIL) {
                return result(InvariantStatus.FAIL, "The abandoned task was confirmed unavailable after the recovery "
                        + "deadline " + recoveryDeadline + ".", events, recovery.evidence);
            }
            evidence.addAll(recovery.evidence);
            allRecovered &= recovery.status == InvariantStatus.PASS;
        }

        if (recoveries.isEmpty()) {
            return result(InvariantStatus.INCONCLUSIVE, "The history contains no attributed failure of an active owner.",
                    events, evidence);
        }
        if (allRecovered) {
            return result(InvariantStatus.PASS, "Another worker acquired each abandoned task under a new ownership grant.",
                    events, evidence);
        }
        return result(InvariantStatus.INCONCLUSIVE, "At least one abandoned task has neither a confirmed replacement "
                + "worker nor confirmed unavailability after the recovery deadline.", events, evidence);
    }

    private static InvariantResult result(InvariantStatus status, String explanation,
                                          List<ReliabilityEvent> events, Set<UUID> evidence) {
        List<UUID> orderedIds = events.stream().map(ReliabilityEvent::eventId).filter(evidence::contains)
                .distinct().toList();
        return new InvariantResult(INVARIANT, status, explanation, orderedIds);
    }

    private record ScenarioTask(String scenarioId, TaskHandle task) {}

    private static final class TaskHistory {
        private ReliabilityEvent currentAcquisition;
        private Recovery pending;

        private void observe(ReliabilityEvent event, Instant recoveryDeadline, List<Recovery> recoveries) {
            Claim claim = event.claim().orElse(null);
            switch (event.type()) {
                case CLAIM_ACQUIRED -> {
                    if (claim != null && !isCurrent(claim)) {
                        if (pending != null && !pending.matchesAbandonedGrant(claim)) {
                            boolean acquiredByAnotherWorker = pending.observeNewGrant(event, claim);
                            if (acquiredByAnotherWorker) {
                                pending = null;
                            }
                        }
                        currentAcquisition = event;
                    }
                }
                case WORKER_FAILED -> {
                    if (pending == null && isCurrent(claim)
                            && currentAcquisition.claim().orElseThrow().workerId().equals(claim.workerId())) {
                        pending = new Recovery(currentAcquisition, event);
                        recoveries.add(pending);
                    }
                }
                case OWNERSHIP_REVOKED -> {
                    if (pending != null && pending.matchesAbandonedGrant(claim)) {
                        pending.evidence.add(event.eventId());
                    }
                    if (isCurrent(claim)) {
                        currentAcquisition = null;
                    }
                }
                case TASK_COMPLETED -> {
                    boolean completedCurrentGrant = isCurrent(claim);
                    if (pending != null && (completedCurrentGrant
                            || (currentAcquisition == null && pending.matchesAbandonedGrant(claim)))) {
                        pending.evidence.add(event.eventId());
                        pending = null;
                    }
                    if (completedCurrentGrant) {
                        currentAcquisition = null;
                    }
                }
                case TASK_UNAVAILABLE -> {
                    if (pending != null && (currentAcquisition == null || isCurrent(pending.abandoned))) {
                        pending.observeUnavailability(event, recoveryDeadline);
                    }
                }
                default -> { }
            }
        }

        private boolean isCurrent(Claim claim) {
            return claim != null && currentAcquisition != null
                    && currentAcquisition.claim().orElseThrow().ownershipId().equals(claim.ownershipId());
        }
    }

    private static final class Recovery {
        private final Claim abandoned;
        private final Instant failureTime;
        private final Set<UUID> evidence = new HashSet<>();
        private InvariantStatus status = InvariantStatus.INCONCLUSIVE;

        private Recovery(ReliabilityEvent acquisition, ReliabilityEvent failure) {
            abandoned = acquisition.claim().orElseThrow();
            failureTime = failure.timestamp();
            evidence.add(acquisition.eventId());
            evidence.add(failure.eventId());
        }

        private boolean matchesAbandonedGrant(Claim claim) {
            return claim != null && abandoned.ownershipId().equals(claim.ownershipId());
        }

        private boolean observeNewGrant(ReliabilityEvent event, Claim replacement) {
            boolean acquiredByAnotherWorker = !abandoned.workerId().equals(replacement.workerId());
            if (status != InvariantStatus.FAIL) {
                evidence.add(event.eventId());
                if (acquiredByAnotherWorker) {
                    status = InvariantStatus.PASS;
                }
            }
            return acquiredByAnotherWorker;
        }

        private void observeUnavailability(ReliabilityEvent event, Instant deadline) {
            Claim observed = event.taskSnapshot().flatMap(TaskSnapshot::activeClaim).orElse(null);
            if (event.claim().filter(claim -> !matchesAbandonedGrant(claim)).isPresent()
                    || (observed != null && !matchesAbandonedGrant(observed))) {
                return;
            }

            evidence.add(event.eventId());
            if (!failureTime.isAfter(deadline) && event.timestamp().isAfter(deadline)) {
                status = InvariantStatus.FAIL;
            }
        }
    }
}
