package core.scenarios;

import core.failures.FailureInjection;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.failures.FailureType;
import core.model.ScenarioRun;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/** One action's declared controls and outstanding cleanup handles. */
public final class RunFailureInjector implements FailureInjector, AutoCloseable {
    /**
     * Retry each failed handle by calling its close method. If the action failed,
     * this exception is suppressed on the action failure. The first cleanup failure
     * is the cause and later failures are suppressed in cleanup order. If the first
     * failure is an Error, it propagates with this recovery information suppressed.
     */
    public static final class CleanupException extends RuntimeException {
        private final List<FailureInjection> failedHandles;

        private CleanupException(Deque<FailureInjection> handles, Throwable cause) {
            super("Failed to release " + handles.size() + " failure control(s)", cause);
            failedHandles = List.copyOf(handles);
        }

        /** Immutable snapshot in cleanup order. A successful retry closes only that handle. */
        public List<FailureInjection> failedHandles() {
            return failedHandles;
        }
    }

    private final ScenarioRun run;
    private final Set<FailureType> declared;
    private final FailureInjector delegate;
    private final Deque<FailureInjection> handles = new ArrayDeque<>();
    private boolean closed;

    RunFailureInjector(ScenarioRun run, Set<FailureType> declared, FailureInjector delegate) {
        this.run = run;
        this.declared = declared;
        this.delegate = delegate;
    }

    @Override
    public Set<FailureType> supportedTypes() {
        return declared;
    }

    @Override
    public synchronized FailureInjection inject(FailureType type, FailureTarget target) throws InterruptedException {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(target, "target");
        if (closed) {
            throw new IllegalStateException("The scenario action has finished");
        }
        if (!run.equals(target.run())) {
            throw new IllegalArgumentException("Failure target belongs to another run");
        }
        if (!declared.contains(type)) {
            throw new UnsupportedOperationException("Undeclared failure type " + type);
        }
        FailureInjection handle = delegate.inject(type, target);
        handles.push(handle);
        return handle;
    }

    @Override
    public void close() {
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
        }
        List<Throwable> failures = new ArrayList<>();
        for (var iterator = handles.iterator(); iterator.hasNext();) {
            FailureInjection handle = iterator.next();
            try {
                handle.close();
                iterator.remove();
            } catch (RuntimeException | Error failure) {
                failures.add(failure);
            }
        }
        if (failures.isEmpty()) {
            return;
        }
        Throwable first = failures.getFirst();
        CleanupException cleanup = new CleanupException(handles, first instanceof Error ? null : first);
        for (int i = 1; i < failures.size(); i++) {
            if (failures.get(i) != first) {
                cleanup.addSuppressed(failures.get(i));
            }
        }
        if (first instanceof Error error) {
            error.addSuppressed(cleanup);
            throw error;
        }
        throw cleanup;
    }
}
