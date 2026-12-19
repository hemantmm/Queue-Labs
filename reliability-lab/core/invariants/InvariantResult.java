package core.invariants;

import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * The outcome of evaluating an invariant and the IDs of the events cited as evidence.
 * The list preserves its supplied order and can be empty when there are no events to cite.
 */
public record InvariantResult(
        Invariant invariant,
        InvariantStatus status,
        String explanation,
        List<UUID> evidenceEventIds) {
    public InvariantResult {
        Objects.requireNonNull(invariant, "invariant");
        Objects.requireNonNull(status, "status");
        Objects.requireNonNull(explanation, "explanation");
        Objects.requireNonNull(evidenceEventIds, "evidenceEventIds");
        if (explanation.isBlank()) {
            throw new IllegalArgumentException("explanation must not be blank");
        }
        evidenceEventIds = List.copyOf(evidenceEventIds);
    }
}
