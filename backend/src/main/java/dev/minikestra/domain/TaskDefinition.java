package dev.minikestra.domain;

import java.time.Duration;
import java.util.List;

public sealed interface TaskDefinition extends TaskNode
        permits LogTask, DelayTask, ShellTask, HttpTask {

    Duration timeout();

    RetrySpec retry();

    TaskType type();
}
