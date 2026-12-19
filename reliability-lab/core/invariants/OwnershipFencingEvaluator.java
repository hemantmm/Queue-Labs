package core.invariants;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.Claim;
import core.model.TaskHandle;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** Correlates recorded requests and outcomes with observed ownership grants. */
final class OwnershipFencingEvaluator {
    private final Invariant invariant;
    private final String operationName;
    private final String unsupportedExplanation;
    private final Map<EventType, Stage> stages;

    OwnershipFencingEvaluator(Invariant invariant, String operationName, String unsupportedExplanation,
                             EventType submitted, EventType received, EventType accepted, EventType rejected) {
        this.invariant = invariant;
        this.operationName = operationName;
        this.unsupportedExplanation = unsupportedExplanation;
        stages = Map.of(submitted, Stage.SUBMITTED, received, Stage.RECEIVED,
                accepted, Stage.ACCEPTED, rejected, Stage.REJECTED);
    }

    InvariantResult evaluate(List<ReliabilityEvent> history, boolean ownershipFencingSupported) {
        List<ReliabilityEvent> events = List.copyOf(history);
        if (!ownershipFencingSupported) {
            return new InvariantResult(invariant, InvariantStatus.UNSUPPORTED, unsupportedExplanation, List.of());
        }

        Map<ScenarioTask, TaskHistory> tasks = new HashMap<>();
        List<Request> requests = new ArrayList<>();
        for (ReliabilityEvent event : events) {
            if (event.task().isPresent()) {
                ScenarioTask scope = new ScenarioTask(event.scenarioId(), event.task().get());
                tasks.computeIfAbsent(scope, ignored -> new TaskHistory()).observe(event, stages.get(event.type()),
                        requests);
            }
        }

        Set<UUID> evidence = new HashSet<>();
        boolean allRejected = true;
        for (Request request : requests) {
            if (request.stale) {
                if (request.establishesAcceptance()) {
                    return result(InvariantStatus.FAIL, "The target received and accepted a stale %s."
                            .formatted(operationName), events, request.evidence);
                }
                evidence.addAll(request.evidence);
                allRejected &= request.establishesRejection();
            }
        }

        if (evidence.isEmpty()) {
            return new InvariantResult(invariant, InvariantStatus.INCONCLUSIVE,
                    "The history contains no %s evidence for a superseded claim.".formatted(operationName), List.of());
        }
        if (allRejected) {
            return result(InvariantStatus.PASS, ("The target received and rejected each observed stale %s "
                    + "while a replacement claim was active.").formatted(operationName), events, evidence);
        }
        return result(InvariantStatus.INCONCLUSIVE, ("At least one stale %s lacks a confirmed receipt "
                + "and an attributable outcome while a replacement claim was active.")
                .formatted(operationName), events, evidence);
    }

    private InvariantResult result(InvariantStatus status, String explanation,
                                   List<ReliabilityEvent> events, Set<UUID> evidence) {
        List<UUID> orderedIds = events.stream().map(ReliabilityEvent::eventId).filter(evidence::contains)
                .distinct().toList();
        return new InvariantResult(invariant, status, explanation, orderedIds);
    }

    private enum Stage { SUBMITTED, RECEIVED, ACCEPTED, REJECTED }

    private record ScenarioTask(String scenarioId, TaskHandle task) {}

    private record Owner(String ownershipId, UUID acquisitionEventId) {}

    private static final class OwnershipHistory {
        private UUID acquisition;
        private UUID revocation;
        private Request pending;
    }

    private static final class TaskHistory {
        private final Map<String, OwnershipHistory> ownerships = new HashMap<>();
        private Owner currentOwner;

        private void observe(ReliabilityEvent event, Stage stage, List<Request> requests) {
            Claim claim = event.claim().orElse(null);
            if (claim == null) {
                // An ownership change requires evidence identifying the affected claim.
                return;
            }

            String ownershipId = claim.ownershipId();
            OwnershipHistory ownership = ownerships.computeIfAbsent(ownershipId, ignored -> new OwnershipHistory());
            switch (event.type()) {
                case CLAIM_ACQUIRED -> {
                    ownership.acquisition = event.eventId();
                    currentOwner = new Owner(ownershipId, event.eventId());
                }
                case OWNERSHIP_REVOKED, TASK_COMPLETED -> {
                    if (event.type() == EventType.OWNERSHIP_REVOKED) {
                        ownership.revocation = event.eventId();
                    }
                    if (currentOwner != null && currentOwner.ownershipId().equals(ownershipId)) {
                        currentOwner = null;
                    }
                }
                default -> {
                    if (stage != null) {
                        observeRequest(event, stage, ownershipId, ownership, requests);
                    }
                }
            }
        }

        private void observeRequest(ReliabilityEvent event, Stage stage, String ownershipId, OwnershipHistory ownership,
                                    List<Request> requests) {
            if (ownership.pending == null) {
                ownership.pending = new Request();
                requests.add(ownership.pending);
            }
            Owner replacement = null;
            if (currentOwner != null && !currentOwner.ownershipId().equals(ownershipId)
                    && (ownership.acquisition != null || ownership.revocation != null)) {
                replacement = currentOwner;
            }
            Request request = ownership.pending;
            request.observe(event.eventId(), stage, ownership, replacement);
            if (request.outcome != null && !request.ambiguous) {
                ownership.pending = null;
            }
        }
    }

    private static final class Request {
        private final Set<UUID> evidence = new HashSet<>();
        private boolean submitted;
        private boolean received;
        private boolean stale;
        private boolean ambiguous;
        private Owner replacementAtReceipt;
        private Stage outcome;
        private boolean replacementStillActive;

        private void observe(UUID eventId, Stage stage, OwnershipHistory ownership, Owner replacement) {
            evidence.add(eventId);
            switch (stage) {
                case SUBMITTED -> {
                    // Overlapping requests on one claim share the same correlation fields.
                    ambiguous |= submitted || received;
                    submitted = true;
                    citeStaleness(ownership, replacement);
                }
                case RECEIVED -> {
                    ambiguous |= received;
                    received = true;
                    replacementAtReceipt = replacement;
                    citeStaleness(ownership, replacement);
                }
                case ACCEPTED, REJECTED -> {
                    if (!submitted && !received) {
                        citeStaleness(ownership, replacement);
                    }
                    outcome = stage;
                    replacementStillActive = replacementAtReceipt != null && replacement != null
                            && replacementAtReceipt.ownershipId().equals(replacement.ownershipId());
                }
            }
        }

        private void citeStaleness(OwnershipHistory ownership, Owner replacement) {
            if (replacement == null) {
                return;
            }
            stale = true;
            if (ownership.acquisition != null) {
                evidence.add(ownership.acquisition);
            }
            if (ownership.revocation != null) {
                evidence.add(ownership.revocation);
            }
            evidence.add(replacement.acquisitionEventId());
        }

        private boolean establishesAcceptance() {
            return !ambiguous && replacementAtReceipt != null && outcome == Stage.ACCEPTED;
        }

        private boolean establishesRejection() {
            return !ambiguous && replacementStillActive && outcome == Stage.REJECTED;
        }
    }
}
