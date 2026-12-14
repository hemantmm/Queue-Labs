package dev.minikestra.domain;

import java.util.List;
import java.util.Map;

public record WorkflowDefinition(
        String id,
        String description,
        String schedule,
        Map<String, InputSpec> inputs,
        List<TaskDefinition> tasks
) {}
