package dev.minikestra.domain;

import java.util.Collection;

/**
 * Folds task statuses into one execution status. Call this after {@link DagAdvance#toSkip}
 * so leftover CREATED tasks are not mistaken for work that is still going to run.
 */
public final class ExecutionStateMachine {

    private ExecutionStateMachine() {}

    public static ExecutionStatus derive(Collection<TaskStatus> statuses) {
        if (statuses.isEmpty()) {
            return ExecutionStatus.FAILED;
        }
        boolean running = false;
        boolean created = false;
        boolean retrying = false;
        boolean allSuccess = true;
        boolean allCreated = true;
        for (TaskStatus status : statuses) {
            switch (status) {
                case RUNNING -> running = true;
                case CREATED -> created = true;
                case RETRYING -> retrying = true;
                case SUCCESS, FAILED, SKIPPED -> {
                }
            }
            if (status != TaskStatus.SUCCESS) {
                allSuccess = false;
            }
            if (status != TaskStatus.CREATED) {
                allCreated = false;
            }
        }
        if (running) {
            return ExecutionStatus.RUNNING;
        }
        if (created) {
            return allCreated ? ExecutionStatus.CREATED : ExecutionStatus.RUNNING;
        }
        if (retrying) {
            return ExecutionStatus.RETRYING;
        }
        if (allSuccess) {
            return ExecutionStatus.SUCCESS;
        }
        return ExecutionStatus.FAILED;
    }
}
