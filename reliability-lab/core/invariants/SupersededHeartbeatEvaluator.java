package core.invariants;

import core.events.ReliabilityEvent;

import java.util.List;

import static core.events.EventType.HEARTBEAT_ACCEPTED;
import static core.events.EventType.HEARTBEAT_RECEIVED;
import static core.events.EventType.HEARTBEAT_REJECTED;
import static core.events.EventType.HEARTBEAT_SUBMITTED;

/** Evaluates INV-002 using recorded ownership and heartbeat observations. */
public final class SupersededHeartbeatEvaluator {
    public static final Invariant INVARIANT = new Invariant("INV-002", "Superseded attempts cannot refresh heartbeat",
            "A heartbeat under a superseded ownership claim must be rejected as a lease or liveness refresh.");

    private static final OwnershipFencingEvaluator EVALUATOR = new OwnershipFencingEvaluator(INVARIANT, "heartbeat",
            "The target lacks the capability to exercise the ownership-fenced heartbeat test.",
            HEARTBEAT_SUBMITTED, HEARTBEAT_RECEIVED, HEARTBEAT_ACCEPTED, HEARTBEAT_REJECTED);

    /**
     * Evaluates the supplied recording order. The caller indicates whether the target
     * supports exercising the ownership-fenced heartbeat test.
     */
    public InvariantResult evaluate(List<ReliabilityEvent> history, boolean ownershipFencingSupported) {
        return EVALUATOR.evaluate(history, ownershipFencingSupported);
    }
}
