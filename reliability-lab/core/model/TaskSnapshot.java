package core.model;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * A point-in-time observation of a task. Outputs are named values represented as
 * text, which can also hold serialized structured values. Empty fields indicate an
 * observation with no reported claim, outputs, or error, respectively.
 */
public record TaskSnapshot(
        TaskHandle task,
        TaskState state,
        Optional<Claim> activeClaim,
        Map<String, String> outputs,
        Optional<String> error) {
    public TaskSnapshot {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(activeClaim, "activeClaim");
        Objects.requireNonNull(error, "error");
        if (activeClaim.isPresent() && !activeClaim.get().task().equals(task)) {
            throw new IllegalArgumentException("activeClaim must belong to the observed task");
        }
        outputs = Map.copyOf(outputs);
    }
}
