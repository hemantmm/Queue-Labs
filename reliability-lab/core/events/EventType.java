package core.events;

/** Events observable across different task execution systems. */
public enum EventType {
    TASK_SUBMITTED,
    /** The disposition returned by one submission call. */
    TASK_SUBMISSION_RESULT,
    /** A target execution independently associated with one submission. */
    TASK_EXECUTION_OBSERVED,
    CLAIM_ACQUIRED,
    WORKER_FAILED,
    OWNERSHIP_REVOKED,
    TASK_REASSIGNED,
    /** The lab issued one independently identified reassignment request. */
    REASSIGNMENT_SUBMITTED,
    /** Target began an attempt against the original grant. A replay may observe a new owner at start. */
    REASSIGNMENT_STARTED,
    /**
     * Target finished the attempt, including when ownership stayed unchanged. The event
     * claim identifies the original grant. The snapshot identifies the resulting owner
     * and may report the independently checked lease of either grant.
     */
    REASSIGNMENT_FINISHED,
    COMPLETION_SUBMITTED,
    /** Receipt of the completion request by the execution system is confirmed. */
    COMPLETION_RECEIVED,
    COMPLETION_ACCEPTED,
    COMPLETION_REJECTED,
    /** A heartbeat request was sent to the execution system. */
    HEARTBEAT_SUBMITTED,
    /** Receipt of the heartbeat request by the execution system is confirmed. */
    HEARTBEAT_RECEIVED,
    /** The execution system accepted the heartbeat as a lease refresh. */
    HEARTBEAT_ACCEPTED,
    /** The execution system explicitly rejected the heartbeat. */
    HEARTBEAT_REJECTED,
    /** The lab requested a check of one active lease revision. */
    LEASE_EXPIRY_CHECK_SUBMITTED,
    /** Target began checking expiry of the claim's active lease revision shown in the snapshot. */
    LEASE_EXPIRY_CHECK_STARTED,
    /**
     * Target finished that check. The snapshot shows the surviving active lease or
     * the invalidated revision on the checked grant. A losing check may observe a new owner.
     */
    LEASE_EXPIRY_CHECK_FINISHED,
    TASK_COMPLETED,
    /**
     * Target evidence confirms that a task eligible for recovery is unavailable for acquisition.
     * An attached claim identifies the ownership blocking acquisition.
     */
    TASK_UNAVAILABLE,
    /** An independent observation of stored task data. */
    TASK_SNAPSHOT_OBSERVED,
    /** The downstream task requires successful completion of the declared prerequisite. */
    DEPENDENCY_DECLARED,
    /** Different observations shared an ID. The collector excluded all versions of that ID. */
    EVENT_ID_COLLISION
}
