package core.invariants;

import core.events.ReliabilityEvent;

import java.util.List;

import static core.events.EventType.COMPLETION_ACCEPTED;
import static core.events.EventType.COMPLETION_RECEIVED;
import static core.events.EventType.COMPLETION_REJECTED;
import static core.events.EventType.COMPLETION_SUBMITTED;

/** Evaluates INV-001 using recorded ownership and completion observations. */
public final class CurrentOwnerCompletionEvaluator {
    public static final Invariant INVARIANT = new Invariant("INV-001", "Only the current owner can complete a task",
            "A completion received under a superseded ownership claim must be rejected.");

    private static final OwnershipFencingEvaluator EVALUATOR = new OwnershipFencingEvaluator(INVARIANT, "completion",
            "The target lacks the capability to exercise the ownership-fencing test.",
            COMPLETION_SUBMITTED, COMPLETION_RECEIVED, COMPLETION_ACCEPTED, COMPLETION_REJECTED);

    /**
     * Evaluates the supplied recording order. The caller indicates whether the target
     * supports exercising the ownership-fencing test.
     */
    public InvariantResult evaluate(List<ReliabilityEvent> history, boolean ownershipFencingSupported) {
        return EVALUATOR.evaluate(history, ownershipFencingSupported);
    }
}
