package core.invariants;

import java.util.Objects;

/** A correctness guarantee with a stable identifier that the caller assigns uniquely to the rule. */
public record Invariant(String invariantId, String name, String description) {
    public Invariant {
        Objects.requireNonNull(invariantId, "invariantId");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(description, "description");
        if (invariantId.isBlank()) {
            throw new IllegalArgumentException("invariantId must not be blank");
        }
        if (name.isBlank()) {
            throw new IllegalArgumentException("name must not be blank");
        }
        if (description.isBlank()) {
            throw new IllegalArgumentException("description must not be blank");
        }
    }
}
