package core.scenarios;

import core.events.ReliabilityEvent;
import core.invariants.InvariantResult;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/** Each observation has a unique ID and may be cited once, in recording order. */
public record ScenarioResult(
        String scenarioId,
        List<ReliabilityEvent> events,
        InvariantResult invariantResult) {
    public ScenarioResult {
        Objects.requireNonNull(scenarioId, "scenarioId");
        events = List.copyOf(events);
        Objects.requireNonNull(invariantResult, "invariantResult");
        if (scenarioId.isBlank()) {
            throw new IllegalArgumentException("scenarioId must not be blank");
        }

        List<UUID> cited = invariantResult.evidenceEventIds();
        if (new HashSet<>(cited).size() != cited.size()) {
            throw new IllegalArgumentException("Evidence citations must have unique event IDs");
        }
        Set<UUID> observed = new HashSet<>();
        int next = 0;
        for (ReliabilityEvent event : events) {
            if (!scenarioId.equals(event.scenarioId())) {
                throw new IllegalArgumentException("All events must belong to the scenario");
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
}
