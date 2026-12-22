package core.events;

import core.model.ScenarioRun;
import core.model.TaskHandle;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * A thread-safe, in-memory history of observations. Events are stored as supplied
 * in recording order, independent of their timestamps. Queries return immutable snapshots.
 */
public final class EventRecorder {
    private final List<ReliabilityEvent> history = new ArrayList<>();

    public synchronized void record(ReliabilityEvent event) {
        history.add(Objects.requireNonNull(event, "event"));
    }

    public synchronized List<ReliabilityEvent> events() {
        return List.copyOf(history);
    }

    /** The history for a single execution, excluding observations with unknown provenance. */
    public synchronized List<ReliabilityEvent> eventsForRun(ScenarioRun run) {
        Objects.requireNonNull(run, "run");
        return history.stream().filter(event -> event.belongsTo(run)).toList();
    }

    /** Scenario-wide history, including all runs and standalone observations. */
    public synchronized List<ReliabilityEvent> eventsForScenario(String scenarioId) {
        Objects.requireNonNull(scenarioId, "scenarioId");
        if (scenarioId.isBlank()) {
            throw new IllegalArgumentException("scenarioId must not be blank");
        }

        return history.stream()
                .filter(event -> scenarioId.equals(event.scenarioId()))
                .toList();
    }

    public synchronized List<ReliabilityEvent> eventsForTask(TaskHandle taskHandle) {
        Objects.requireNonNull(taskHandle, "taskHandle");

        return history.stream()
                .filter(event -> taskHandle.equals(event.task().orElse(null)))
                .toList();
    }
}
