package core.model;

import java.util.Objects;
import java.util.UUID;

/**
 * The scenario ID identifies the experiment definition. The execution ID identifies
 * one invocation. Adapters must preserve both when correlating observations, including
 * delayed events that arrive after another invocation has started.
 */
public record ScenarioRun(String scenarioId, UUID executionId) {
    public ScenarioRun {
        Objects.requireNonNull(scenarioId, "scenarioId");
        Objects.requireNonNull(executionId, "executionId");
        if (scenarioId.isBlank()) {
            throw new IllegalArgumentException("scenarioId must not be blank");
        }
    }

    public static ScenarioRun start(String scenarioId) {
        return new ScenarioRun(scenarioId, UUID.randomUUID());
    }
}
