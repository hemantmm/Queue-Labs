package core.scenarios;

import core.events.ReliabilityEvent;
import core.invariants.InvariantResult;
import core.model.ScenarioRun;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Each observation has a unique ID and may be cited once, in recording order. */
public record ScenarioResult(
        ScenarioRun run,
        List<ReliabilityEvent> events,
        InvariantResult invariantResult) {
    public ScenarioResult {
        Objects.requireNonNull(run, "run");
        events = List.copyOf(events);
        Objects.requireNonNull(invariantResult, "invariantResult");

        List<UUID> cited = invariantResult.evidenceEventIds();
        if (new HashSet<>(cited).size() != cited.size()) {
            throw new IllegalArgumentException("Evidence citations must have unique event IDs");
        }
        Set<UUID> observed = new HashSet<>();
        int next = 0;
        for (ReliabilityEvent event : events) {
            if (!event.belongsTo(run)) {
                throw new IllegalArgumentException("All events must belong to the scenario run");
            }
            if (!observed.add(event.eventId())) {
                throw new IllegalArgumentException("Duplicate event ID in scenario history " + event.eventId());
            }
            if (next < cited.size() && event.eventId().equals(cited.get(next))) {
                next++;
            }
        }
        if (next != cited.size()) {
            throw new IllegalArgumentException("Cited events must appear in the recorded history in order");
        }
    }

    public String scenarioId() {
        return run.scenarioId();
    }

    public UUID executionId() {
        return run.executionId();
    }
}
