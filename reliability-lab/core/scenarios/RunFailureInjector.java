package core.scenarios;

import core.failures.FailureInjection;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.failures.FailureType;
import core.model.ScenarioRun;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Objects;
import java.util.Set;

/** One action's declared controls and outstanding cleanup handles. */
final class RunFailureInjector implements FailureInjector, AutoCloseable {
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
        Throwable first = null;
        while (!handles.isEmpty()) {
            try {
                handles.pop().close();
            } catch (RuntimeException | Error failure) {
                if (first == null) {
                    first = failure;
                } else if (first != failure) {
                    first.addSuppressed(failure);
                }
            }
        }
        if (first instanceof RuntimeException failure) {
            throw failure;
        }
        if (first instanceof Error error) {
            throw error;
        }
    }
}
