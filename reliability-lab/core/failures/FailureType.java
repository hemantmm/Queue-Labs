package core.failures;

/** Independent, reversible controls over a single ownership grant. */
public enum FailureType {
    /** Suspend task processing without assuming that heartbeats stop. */
    PAUSE_EXECUTION,
    /** Prevent the target grant's heartbeats from reaching the execution system. */
    SUPPRESS_HEARTBEATS,
    /** Prevent the target grant from delivering a completion report. */
    BLOCK_COMPLETION
}
