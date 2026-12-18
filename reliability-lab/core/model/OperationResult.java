package core.model;

import java.util.Objects;
import java.util.Optional;

/** The observed disposition of an operation and any diagnostic detail. */
public record OperationResult(Outcome outcome, Optional<String> detail) {
    public enum Outcome {
        ACCEPTED,
        REJECTED,
        /** Available evidence does not establish whether the operation was accepted. */
        INDETERMINATE
    }

    public OperationResult {
        Objects.requireNonNull(outcome, "outcome");
        Objects.requireNonNull(detail, "detail");
    }
}
