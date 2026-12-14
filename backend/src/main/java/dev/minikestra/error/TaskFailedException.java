package dev.minikestra.error;

/** A task attempt failed. {@code retryable} is false for deterministic mistakes such as a bad template. */
public final class TaskFailedException extends Exception {

    private final boolean retryable;

    public TaskFailedException(String message, boolean retryable) {
        super(message);
        this.retryable = retryable;
    }

    public TaskFailedException(String message, boolean retryable, Throwable cause) {
        super(message, cause);
        this.retryable = retryable;
    }

    public boolean retryable() {
        return retryable;
    }
}
