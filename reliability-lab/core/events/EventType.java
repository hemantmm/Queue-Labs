package core.events;

/** Events observable across different task execution systems. */
public enum EventType {
    TASK_SUBMITTED,
    CLAIM_ACQUIRED,
    WORKER_FAILED,
    OWNERSHIP_REVOKED,
    TASK_REASSIGNED,
    COMPLETION_SUBMITTED,
    COMPLETION_ACCEPTED,
    COMPLETION_REJECTED,
    HEARTBEAT_RECEIVED,
    TASK_COMPLETED
}
