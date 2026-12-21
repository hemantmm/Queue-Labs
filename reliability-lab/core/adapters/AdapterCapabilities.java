package core.adapters;

import java.util.Objects;
import java.util.Set;

/** Immutable declaration of the operations and reliability tests available through an adapter. */
public record AdapterCapabilities(Set<Capability> supported) {
    public enum Capability {
        TASK_SUBMISSION,
        TASK_OBSERVATION,
        CLAIM_OBSERVATION,
        EVIDENCE_COLLECTION,

        // Test capabilities describe what can be exercised and observed, regardless of the verdict.
        /** Exercise stale completions and observe receipt and disposition. */
        OWNERSHIP_FENCING,
        /** Exercise stale heartbeats and observe receipt and lease refresh decisions. */
        HEARTBEAT,
        /** Compare stored task data before and after a stale completion. */
        STALE_RESULT_OVERWRITE,
        ABANDONED_TASK_RECOVERY,
        CONCURRENT_COMPLETION,
        RETRY_BUDGETS,
        TASK_DEPENDENCIES
    }

    public AdapterCapabilities {
        supported = Set.copyOf(supported);
    }

    /** Each capability is independent. Omitted capabilities are unsupported. */
    public boolean supports(Capability capability) {
        return supported.contains(Objects.requireNonNull(capability, "capability"));
    }
}
