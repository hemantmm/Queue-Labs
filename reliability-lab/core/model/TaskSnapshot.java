package core.model;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * A point-in-time observation of a task. Outputs are named values represented as
 * text, which can also hold serialized structured values. Missing lease evidence
 * leaves lease validity unknown even when an active claim is reported.
 */
public record TaskSnapshot(
        TaskHandle task,
        TaskState state,
        Optional<Claim> activeClaim,
        Map<String, String> outputs,
        Optional<String> error,
        Optional<Lease> lease) {
    /**
     * Target-observed lease state. The opaque revision identifies the lease terms
     * and changes on renewal or modification. Omit the lease when unobservable.
     */
    public record Lease(Claim grant, String revision, Status status) {
        /** INVALIDATED requires target confirmation, never a local timeout. */
        public enum Status { ACTIVE, INVALIDATED }

        public Lease {
            Objects.requireNonNull(grant, "grant");
            Objects.requireNonNull(status, "status");
            if (Objects.requireNonNull(revision, "revision").isBlank()) {
                throw new IllegalArgumentException("lease revision must not be blank");
            }
        }
    }

    public TaskSnapshot(TaskHandle task, TaskState state, Optional<Claim> activeClaim,
                        Map<String, String> outputs, Optional<String> error) {
        this(task, state, activeClaim, outputs, error, Optional.empty());
    }

    public TaskSnapshot {
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(activeClaim, "activeClaim");
        Objects.requireNonNull(error, "error");
        Objects.requireNonNull(lease, "lease");
        if (lease.isPresent() && !lease.get().grant().task().equals(task)) {
            throw new IllegalArgumentException("lease must belong to the observed task");
        }
        if (activeClaim.isPresent() && !activeClaim.get().task().equals(task)) {
            throw new IllegalArgumentException("activeClaim must belong to the observed task");
        }
        outputs = Map.copyOf(outputs);
    }
}
