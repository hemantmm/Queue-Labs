package core.scenarios;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.invariants.CurrentOwnerCompletionEvaluator;
import core.invariants.InvariantResult;
import core.invariants.InvariantStatus;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ScenarioResultTest {
    private static final String ID = StaleWorkerCompletionScenario.ID;

    @Test
    void snapshotsTheWholeHistoryEvenWhenOnlySomeEventsAreCited() {
        ReliabilityEvent first = event(ID);
        ReliabilityEvent last = event(ID);
        List<ReliabilityEvent> history = List.of(first, event(ID), last);
        List<ReliabilityEvent> source = new ArrayList<>(history);
        InvariantResult verdict = inconclusive(first.eventId(), last.eventId());

        ScenarioResult result = new ScenarioResult(ID, source, verdict);
        source.clear();

        assertEquals(history, result.events());
        assertEquals(verdict, result.invariantResult());
        assertThrows(UnsupportedOperationException.class, () -> result.events().clear());
    }

    @Test
    void rejectsEventsFromAnotherScenarioEvenWhenUncited() {
        List<ReliabilityEvent> mixed = List.of(event(ID), event("another-scenario"));
        assertThrows(IllegalArgumentException.class, () -> new ScenarioResult(ID, mixed, inconclusive()));
    }

    @Test
    void rejectsDifferentObservationsSharingAnEventIdEvenWhenUncited() {
        ReliabilityEvent first = event(ID);
        ReliabilityEvent second = new ReliabilityEvent(first.eventId(), ID, EventType.TASK_SUBMITTED,
                Instant.EPOCH, Optional.empty(), Optional.empty(), "Task submitted");

        assertThrows(IllegalArgumentException.class,
                () -> new ScenarioResult(ID, List.of(first, second), inconclusive()));
    }

    @Test
    void rejectsDuplicateEvidenceCitations() {
        ReliabilityEvent observation = event(ID);
        InvariantResult repeated = inconclusive(observation.eventId(), observation.eventId());

        assertThrows(IllegalArgumentException.class,
                () -> new ScenarioResult(ID, List.of(observation), repeated));
    }

    @Test
    void rejectsMissingOrOutOfOrderEvidence() {
        ReliabilityEvent first = event(ID);
        ReliabilityEvent last = event(ID);
        List<ReliabilityEvent> history = List.of(first, last);

        assertThrows(IllegalArgumentException.class,
                () -> new ScenarioResult(ID, history, inconclusive(UUID.randomUUID())));
        assertThrows(IllegalArgumentException.class,
                () -> new ScenarioResult(ID, history, inconclusive(last.eventId(), first.eventId())));
    }

    @Test
    void validatesRequiredFieldsAndHistoryEntries() {
        InvariantResult verdict = inconclusive();
        List<ReliabilityEvent> withNull = new ArrayList<>();
        withNull.add(null);

        assertThrows(NullPointerException.class, () -> new ScenarioResult(null, List.of(), verdict));
        assertThrows(IllegalArgumentException.class, () -> new ScenarioResult(" ", List.of(), verdict));
        assertThrows(NullPointerException.class, () -> new ScenarioResult(ID, null, verdict));
        assertThrows(NullPointerException.class, () -> new ScenarioResult(ID, withNull, verdict));
        assertThrows(NullPointerException.class, () -> new ScenarioResult(ID, List.of(), null));
    }

    private static ReliabilityEvent event(String scenarioId) {
        return ReliabilityEvent.create(scenarioId, EventType.WORKER_FAILED, Instant.EPOCH,
                Optional.empty(), Optional.empty(), "Worker stopped");
    }

    private static InvariantResult inconclusive(UUID... cited) {
        return new InvariantResult(CurrentOwnerCompletionEvaluator.INVARIANT, InvariantStatus.INCONCLUSIVE,
                "Completion outcome unknown.", List.of(cited));
    }
}
