package dev.minikestra.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.junit.jupiter.api.Test;

class ExecutionStateMachineTest {

    @Test
    void foldsTaskStatusesIntoAnExecutionStatus() {
        assertThat(ExecutionStateMachine.derive(List.of(TaskStatus.CREATED, TaskStatus.CREATED)))
                .isEqualTo(ExecutionStatus.CREATED);
        assertThat(ExecutionStateMachine.derive(List.of(TaskStatus.SUCCESS, TaskStatus.CREATED)))
                .isEqualTo(ExecutionStatus.RUNNING);
        assertThat(ExecutionStateMachine.derive(List.of(TaskStatus.RUNNING, TaskStatus.CREATED)))
                .isEqualTo(ExecutionStatus.RUNNING);
        assertThat(ExecutionStateMachine.derive(List.of(TaskStatus.SUCCESS, TaskStatus.RETRYING)))
                .isEqualTo(ExecutionStatus.RETRYING);
        assertThat(ExecutionStateMachine.derive(List.of(TaskStatus.FAILED, TaskStatus.RETRYING)))
                .isEqualTo(ExecutionStatus.RETRYING);
        assertThat(ExecutionStateMachine.derive(List.of(TaskStatus.SUCCESS, TaskStatus.SUCCESS)))
                .isEqualTo(ExecutionStatus.SUCCESS);
        assertThat(ExecutionStateMachine.derive(List.of(TaskStatus.FAILED, TaskStatus.SKIPPED)))
                .isEqualTo(ExecutionStatus.FAILED);
    }
}
