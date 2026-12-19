package core.invariants;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.model.TaskHandle;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static core.events.EventType.COMPLETION_ACCEPTED;
import static core.events.EventType.COMPLETION_REJECTED;

/** Evaluates INV-001 using recorded ownership and completion observations. */
public final class CurrentOwnerCompletionEvaluator {
    public static final Invariant INVARIANT = new Invariant("INV-001", "Only the current owner can complete a task",
            "A completion received under a superseded ownership claim must be rejected.");

    /**
     * Evaluates the supplied recording order. The caller indicates whether the target
     * supports exercising the ownership-fencing test.
     */
    public InvariantResult evaluate(List<ReliabilityEvent> history, boolean ownershipFencingSupported) {
        List<ReliabilityEvent> events = List.copyOf(history);
        if (!ownershipFencingSupported) {
            return new InvariantResult(INVARIANT, InvariantStatus.UNSUPPORTED,
                    "The target lacks the capability to exercise the ownership-fencing test.", List.of());
        }

        Map<ScenarioTask, TaskHistory> tasks = new HashMap<>();
        List<Completion> completions = new ArrayList<>();
        for (ReliabilityEvent event : events) {
            if (event.task().isPresent()) {
                ScenarioTask scope = new ScenarioTask(event.scenarioId(), event.task().get());
                tasks.computeIfAbsent(scope, ignored -> new TaskHistory()).observe(event, completions);
            }
        }

        Set<UUID> evidence = new HashSet<>();
        boolean allRejected = true;
        for (Completion completion : completions) {
            if (completion.stale) {
                if (completion.establishesAcceptance()) {
                    return result(InvariantStatus.FAIL, "The target received and accepted a stale completion.",
                            events, completion.evidence);
                }
                evidence.addAll(completion.evidence);
                allRejected &= completion.establishesRejection();
            }
        }

        if (evidence.isEmpty()) {
            return new InvariantResult(INVARIANT, InvariantStatus.INCONCLUSIVE,
                    "The history contains no completion evidence for a superseded claim.", List.of());
        }
        if (allRejected) {
            return result(InvariantStatus.PASS, "The target received and rejected each observed stale completion "
                    + "while a replacement claim was active.", events, evidence);
        }
        return result(InvariantStatus.INCONCLUSIVE, "At least one stale completion lacks a confirmed receipt "
                + "and an attributable outcome while a replacement claim was active.", events, evidence);
    }

    private static InvariantResult result(InvariantStatus status, String explanation,
                                          List<ReliabilityEvent> events, Set<UUID> evidence) {
        List<UUID> orderedIds = events.stream().map(ReliabilityEvent::eventId).filter(evidence::contains)
                .distinct().toList();
        return new InvariantResult(INVARIANT, status, explanation, orderedIds);
    }

    private record ScenarioTask(String scenarioId, TaskHandle task) {}

    private record Owner(String ownershipId, UUID acquisitionEventId) {}

    private static final class OwnershipHistory {
        private UUID acquisition;
        private UUID revocation;
        private Completion pending;
    }

    private static final class TaskHistory {
        private final Map<String, OwnershipHistory> ownerships = new HashMap<>();
        private Owner currentOwner;

        private void observe(ReliabilityEvent event, List<Completion> completions) {
            if (event.claim().isEmpty()) {
                // An ownership change requires evidence identifying the affected claim.
                return;
            }

            String ownershipId = event.claim().get().ownershipId();
            OwnershipHistory claim = ownerships.computeIfAbsent(ownershipId, ignored -> new OwnershipHistory());
            switch (event.type()) {
                case CLAIM_ACQUIRED -> {
                    claim.acquisition = event.eventId();
                    currentOwner = new Owner(ownershipId, event.eventId());
                }
                case OWNERSHIP_REVOKED, TASK_COMPLETED -> {
                    if (event.type() == EventType.OWNERSHIP_REVOKED) {
                        claim.revocation = event.eventId();
                    }
                    if (currentOwner != null && currentOwner.ownershipId().equals(ownershipId)) {
                        currentOwner = null;
                    }
                }
                case COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED ->
                        observeCompletion(event, ownershipId, claim, completions);
                default -> { }
            }
        }

        private void observeCompletion(ReliabilityEvent event, String ownershipId, OwnershipHistory claim,
                                       List<Completion> completions) {
            if (claim.pending == null) {
                claim.pending = new Completion();
                completions.add(claim.pending);
            }
            Owner replacement = null;
            if (currentOwner != null && !currentOwner.ownershipId().equals(ownershipId)
                    && (claim.acquisition != null || claim.revocation != null)) {
                replacement = currentOwner;
            }
            Completion completion = claim.pending;
            completion.observe(event, claim, replacement);
            if (completion.outcome != null && !completion.ambiguous) {
                claim.pending = null;
            }
        }
    }

    private static final class Completion {
        private final Set<UUID> evidence = new HashSet<>();
        private boolean submitted;
        private boolean received;
        private boolean stale;
        private boolean ambiguous;
        private Owner replacementAtReceipt;
        private EventType outcome;
        private boolean replacementStillActive;

        private void observe(ReliabilityEvent event, OwnershipHistory claim, Owner replacement) {
            evidence.add(event.eventId());
            switch (event.type()) {
                case COMPLETION_SUBMITTED -> {
                    // Overlapping requests on one claim share the same correlation fields.
                    ambiguous |= submitted || received;
                    submitted = true;
                    citeStaleness(claim, replacement);
                }
                case COMPLETION_RECEIVED -> {
                    ambiguous |= received;
                    received = true;
                    replacementAtReceipt = replacement;
                    citeStaleness(claim, replacement);
                }
                case COMPLETION_ACCEPTED, COMPLETION_REJECTED -> {
                    if (!submitted && !received) {
                        citeStaleness(claim, replacement);
                    }
                    outcome = event.type();
                    replacementStillActive = replacementAtReceipt != null && replacement != null
                            && replacementAtReceipt.ownershipId().equals(replacement.ownershipId());
                }
                default -> throw new IllegalArgumentException("Expected a completion observation");
            }
        }

        private void citeStaleness(OwnershipHistory claim, Owner replacement) {
            if (replacement == null) {
                return;
            }
            stale = true;
            if (claim.acquisition != null) {
                evidence.add(claim.acquisition);
            }
            if (claim.revocation != null) {
                evidence.add(claim.revocation);
            }
            evidence.add(replacement.acquisitionEventId());
        }

        private boolean establishesAcceptance() {
            return !ambiguous && replacementAtReceipt != null && outcome == COMPLETION_ACCEPTED;
        }

        private boolean establishesRejection() {
            return !ambiguous && replacementStillActive && outcome == COMPLETION_REJECTED;
        }
    }
}
