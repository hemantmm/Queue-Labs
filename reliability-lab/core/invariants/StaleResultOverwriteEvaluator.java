package core.invariants;

import core.events.EventType;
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
import java.util.Set;
import java.util.UUID;

import static core.events.EventType.COMPLETION_ACCEPTED;
import static core.events.EventType.COMPLETION_REJECTED;

/**
 * Evaluates INV-003 using ownership, completion outcomes, and recorded task data.
 * Overlapping requests on one ownership grant yield inconclusive evidence because
 * the event model has no identifier shared by the observations of one request.
 */
public final class StaleResultOverwriteEvaluator {
    public static final Invariant INVARIANT = new Invariant("INV-003", "Stale results cannot overwrite completed tasks",
            "A completion under a superseded claim must preserve the completed task's state, outputs, and error.");

    /** Evaluates the supplied recording order with the target capability indicated by the caller. */
    public InvariantResult evaluate(List<ReliabilityEvent> history, boolean overwriteTestSupported) {
        List<ReliabilityEvent> events = List.copyOf(history);
        if (!overwriteTestSupported) {
            return new InvariantResult(INVARIANT, InvariantStatus.UNSUPPORTED,
                    "The target lacks the capability to exercise the stale-result overwrite test.", List.of());
        }

        Map<ScenarioTask, TaskHistory> tasks = new HashMap<>();
        List<Request> requests = new ArrayList<>();
        for (ReliabilityEvent event : events) {
            if (event.task().isPresent()) {
                ScenarioTask scope = new ScenarioTask(event.scenarioId(), event.task().get());
                tasks.computeIfAbsent(scope, ignored -> new TaskHistory()).observe(event, requests);
            }
        }

        Set<UUID> evidence = new HashSet<>();
        boolean allPreserved = true;
        for (Request request : requests) {
            if (request.stale) {
                if (request.status == InvariantStatus.FAIL) {
                    return result(InvariantStatus.FAIL, "Stored task data changed after the stale result was handled.",
                            events, request.evidence);
                }
                evidence.addAll(request.evidence);
                allPreserved &= request.status == InvariantStatus.PASS;
            }
        }

        if (evidence.isEmpty()) {
            return result(InvariantStatus.INCONCLUSIVE,
                    "The history contains no relevant stale completion evidence for a completed task.", events, evidence);
        }
        if (allPreserved) {
            return result(InvariantStatus.PASS, "The target rejected the stale completions and the stored state, "
                    + "outputs, and error matched the completed task observations.", events, evidence);
        }
        return result(InvariantStatus.INCONCLUSIVE, "Evidence is insufficient to establish rejection and preservation "
                + "of the completed task data for every observed stale completion.", events, evidence);
    }

    private static InvariantResult result(InvariantStatus status, String explanation,
                                          List<ReliabilityEvent> events, Set<UUID> evidence) {
        List<UUID> orderedIds = events.stream().map(ReliabilityEvent::eventId).filter(evidence::contains)
                .distinct().toList();
        return new InvariantResult(INVARIANT, status, explanation, orderedIds);
    }

    private static boolean isOutcome(EventType type) {
        return type == COMPLETION_ACCEPTED || type == COMPLETION_REJECTED;
    }

    private static boolean sameTaskData(TaskSnapshot first, TaskSnapshot second) {
        return first.state() == second.state() && first.outputs().equals(second.outputs())
                && first.error().equals(second.error());
    }

    private static boolean isTerminal(TaskSnapshot snapshot) {
        return switch (snapshot.state()) {
            case SUCCEEDED, FAILED, CANCELLED -> true;
            default -> false;
        };
    }

    private record ScenarioTask(String scenarioId, TaskHandle task) {}

    private record CompletedTask(ReliabilityEvent acquisition, ReliabilityEvent completion) {
        private TaskSnapshot terminalSnapshot() {
            return completion.taskSnapshot().filter(StaleResultOverwriteEvaluator::isTerminal).orElse(null);
        }
    }

    private static final class TaskHistory {
        private final Map<String, ReliabilityEvent> acquisitions = new HashMap<>();
        private final Map<String, ReliabilityEvent> revocations = new HashMap<>();
        private final Map<String, Request> pending = new HashMap<>();
        private ReliabilityEvent currentAcquisition;
        private CompletedTask completed;
        private ReliabilityEvent lastOutcome;

        private void observe(ReliabilityEvent event, List<Request> requests) {
            Claim claim = event.claim().orElse(null);
            if (claim == null) {
                if (isOutcome(event.type())) {
                    lastOutcome = event;
                }
                return;
            }

            String ownershipId = claim.ownershipId();
            switch (event.type()) {
                case CLAIM_ACQUIRED -> {
                    acquisitions.put(ownershipId, event);
                    currentAcquisition = event;
                    completed = null;
                }
                case OWNERSHIP_REVOKED -> {
                    revocations.put(ownershipId, event);
                    if (isCurrent(ownershipId)) {
                        currentAcquisition = null;
                    }
                }
                case TASK_COMPLETED -> {
                    if (isCurrent(ownershipId)) {
                        completed = new CompletedTask(currentAcquisition, event);
                        currentAcquisition = null;
                        lastOutcome = null;
                    }
                }
                case COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED ->
                        observeRequest(event, ownershipId, requests);
                default -> { }
            }
        }

        private boolean isCurrent(String ownershipId) {
            return currentAcquisition != null
                    && currentAcquisition.claim().orElseThrow().ownershipId().equals(ownershipId);
        }

        private void observeRequest(ReliabilityEvent event, String ownershipId, List<Request> requests) {
            Request request = pending.computeIfAbsent(ownershipId, ignored -> {
                Request created = new Request();
                requests.add(created);
                return created;
            });
            ReliabilityEvent acquisition = acquisitions.get(ownershipId);
            ReliabilityEvent revocation = revocations.get(ownershipId);
            CompletedTask baseline = null;
            if (completed != null && (acquisition != null || revocation != null)
                    && !completed.acquisition().claim().orElseThrow().ownershipId().equals(ownershipId)) {
                baseline = completed;
            }

            request.evidence.add(event.eventId());
            switch (event.type()) {
                case COMPLETION_SUBMITTED -> {
                    request.ambiguous |= request.submitted || request.receipt != null;
                    request.submitted = true;
                    request.citeBaseline(baseline, acquisition, revocation);
                }
                case COMPLETION_RECEIVED -> {
                    request.ambiguous |= request.receipt != null;
                    request.receipt = event;
                    request.completedAtReceipt = baseline;
                    request.outcomeBeforeReceipt = lastOutcome;
                    request.citeBaseline(baseline, acquisition, revocation);
                }
                case COMPLETION_ACCEPTED, COMPLETION_REJECTED -> {
                    if (!request.submitted && request.receipt == null) {
                        request.citeBaseline(baseline, acquisition, revocation);
                    }
                    request.evaluateOutcome(event, baseline, lastOutcome);
                    lastOutcome = event;
                    if (!request.ambiguous) {
                        pending.remove(ownershipId);
                    }
                }
                default -> throw new IllegalArgumentException("Expected a completion observation");
            }
        }
    }

    private static final class Request {
        private final Set<UUID> evidence = new HashSet<>();
        private boolean submitted;
        private boolean ambiguous;
        private boolean stale;
        private ReliabilityEvent receipt;
        private CompletedTask completedAtReceipt;
        private ReliabilityEvent outcomeBeforeReceipt;
        private InvariantStatus status = InvariantStatus.INCONCLUSIVE;

        private void citeBaseline(CompletedTask completed, ReliabilityEvent acquisition, ReliabilityEvent revocation) {
            if (completed == null) {
                return;
            }
            stale = true;
            if (acquisition != null) {
                evidence.add(acquisition.eventId());
            }
            if (revocation != null) {
                evidence.add(revocation.eventId());
            }
            evidence.add(completed.acquisition().eventId());
            evidence.add(completed.completion().eventId());
        }

        private void evaluateOutcome(ReliabilityEvent outcome, CompletedTask completed, ReliabilityEvent lastOutcome) {
            if (ambiguous || completedAtReceipt == null || completedAtReceipt != completed) {
                return;
            }
            TaskSnapshot baseline = completed.terminalSnapshot();
            TaskSnapshot after = outcome.taskSnapshot().orElse(null);
            if (baseline == null || after == null || after.state() == TaskState.UNKNOWN) {
                return;
            }

            // A competing outcome during handling makes the source of any mutation ambiguous.
            if (lastOutcome != outcomeBeforeReceipt) {
                evidence.add(lastOutcome.eventId());
                return;
            }
            TaskSnapshot before = receipt.taskSnapshot().orElse(baseline);
            if (receipt.taskSnapshot().isEmpty() && lastOutcome != null) {
                evidence.add(lastOutcome.eventId());
                before = lastOutcome.taskSnapshot().orElse(null);
            }
            if (before == null || !isTerminal(before)) {
                return;
            }

            if (!sameTaskData(before, after)) {
                status = InvariantStatus.FAIL;
            } else if (outcome.type() == COMPLETION_REJECTED && sameTaskData(baseline, before)) {
                status = InvariantStatus.PASS;
            }
        }
    }
}
