package core.scenarios;

import core.events.EventType;
import core.events.ReliabilityEvent;
import core.invariants.CurrentOwnerCompletionEvaluator;
import core.invariants.InvariantResult;
import core.invariants.InvariantStatus;
import core.model.ScenarioRun;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ScenarioResultTest {
    private static final ScenarioRun RUN = ScenarioRun.start(StaleWorkerCompletionScenario.ID);

    @Test
    void snapshotsTheWholeHistoryEvenWhenOnlySomeEventsAreCited() {
        ReliabilityEvent first = event(RUN);
        ReliabilityEvent last = event(RUN);
        List<ReliabilityEvent> history = List.of(first, event(RUN), last);
        List<ReliabilityEvent> source = new ArrayList<>(history);
        InvariantResult verdict = inconclusive(first.eventId(), last.eventId());

        ScenarioResult result = new ScenarioResult(RUN, source, verdict);
        source.clear();

        assertEquals(history, result.events());
        assertEquals(verdict, result.invariantResult());
        assertThrows(UnsupportedOperationException.class, () -> result.events().clear());
    }

    @Test
    void rejectsUnscopedEvidenceAndOtherRunsOfTheSameScenario() {
        ReliabilityEvent foreign = event(ScenarioRun.start(RUN.scenarioId()));
        ReliabilityEvent unscoped = ReliabilityEvent.create(RUN.scenarioId(), EventType.WORKER_FAILED,
                Instant.EPOCH, Optional.empty(), Optional.empty(), "Unknown run");

        assertThrows(IllegalArgumentException.class,
                () -> new ScenarioResult(RUN, List.of(foreign), inconclusive(foreign.eventId())));
        assertThrows(IllegalArgumentException.class,
                () -> new ScenarioResult(RUN, List.of(unscoped), inconclusive()));
    }

    @Test
    void rejectsEventsFromAnotherScenarioEvenWhenUncited() {
        List<ReliabilityEvent> mixed = List.of(event(RUN), event(new ScenarioRun("other", RUN.executionId())));
        assertThrows(IllegalArgumentException.class, () -> new ScenarioResult(RUN, mixed, inconclusive()));
    }

    @Test
    void rejectsDifferentObservationsSharingAnEventIdEvenWhenUncited() {
        ReliabilityEvent first = event(RUN);
        ReliabilityEvent second = new ReliabilityEvent(first.eventId(), RUN.scenarioId(), EventType.TASK_SUBMITTED,
                Instant.EPOCH, Optional.empty(), Optional.empty(), "Task submitted",
                Optional.empty(), Optional.empty(), Optional.empty(), Optional.of(RUN.executionId()));

        assertThrows(IllegalArgumentException.class,
                () -> new ScenarioResult(RUN, List.of(first, second), inconclusive()));
    }

    @Test
    void rejectsDuplicateEvidenceCitations() {
        ReliabilityEvent observation = event(RUN);
        InvariantResult repeated = inconclusive(observation.eventId(), observation.eventId());

        assertThrows(IllegalArgumentException.class,
                () -> new ScenarioResult(RUN, List.of(observation), repeated));
    }

    @Test
    void rejectsMissingOrOutOfOrderEvidence() {
        ReliabilityEvent first = event(RUN);
        ReliabilityEvent last = event(RUN);
        List<ReliabilityEvent> history = List.of(first, last);

        assertThrows(IllegalArgumentException.class,
                () -> new ScenarioResult(RUN, history, inconclusive(UUID.randomUUID())));
        assertThrows(IllegalArgumentException.class,
                () -> new ScenarioResult(RUN, history, inconclusive(last.eventId(), first.eventId())));
    }

    @Test
    void validatesRequiredFieldsAndHistoryEntries() {
        InvariantResult verdict = inconclusive();
        List<ReliabilityEvent> withNull = new ArrayList<>();
        withNull.add(null);

        assertThrows(NullPointerException.class, () -> new ScenarioResult(null, List.of(), verdict));
        assertThrows(NullPointerException.class, () -> new ScenarioResult(RUN, null, verdict));
        assertThrows(NullPointerException.class, () -> new ScenarioResult(RUN, withNull, verdict));
        assertThrows(NullPointerException.class, () -> new ScenarioResult(RUN, List.of(), null));
    }

    private static ReliabilityEvent event(ScenarioRun run) {
        return ReliabilityEvent.create(run, EventType.WORKER_FAILED, Instant.EPOCH,
                Optional.empty(), Optional.empty(), "Worker stopped");
    }

    private static InvariantResult inconclusive(UUID... cited) {
        return new InvariantResult(CurrentOwnerCompletionEvaluator.INVARIANT, InvariantStatus.INCONCLUSIVE,
                "Completion outcome unknown.", List.of(cited));
    }
}
