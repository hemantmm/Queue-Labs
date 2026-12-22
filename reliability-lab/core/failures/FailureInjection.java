package core.failures;

import java.util.Objects;

/** Cleanup handle for one successfully applied control. Use with try-with-resources. */
public final class FailureInjection implements AutoCloseable {
    private final FailureType type;
    private final FailureTarget target;
    private Runnable cleanup;

    public FailureInjection(FailureType type, FailureTarget target, Runnable cleanup) {
        this.type = Objects.requireNonNull(type, "type");
        this.target = Objects.requireNonNull(target, "target");
        this.cleanup = Objects.requireNonNull(cleanup, "cleanup");
    }

    public FailureType type() {
        return type;
    }

    public FailureTarget target() {
        return target;
    }

    /** True only after cleanup has returned successfully. */
    public synchronized boolean isClosed() {
        return cleanup == null;
    }

    /** Propagate cleanup failures and retain the cleanup action for a retry. */
    @Override
    public synchronized void close() {
        if (cleanup != null) {
            cleanup.run();
            cleanup = null;
        }
    }
}
