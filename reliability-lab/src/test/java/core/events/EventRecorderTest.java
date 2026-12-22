package core.events;

import core.model.Claim;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventRecorderTest {
    private static final String SCENARIO_ID = "worker-recovery";
    private static final String OTHER_SCENARIO_ID = "worker-restart";
    private static final TaskHandle TASK = new TaskHandle("task-1");
    private static final TaskHandle OTHER_TASK = new TaskHandle("task-2");
    private static final Instant TIMESTAMP = Instant.parse("2026-01-15T11:30:00Z");

    private final EventRecorder recorder = new EventRecorder();

    @Test
    void runQueryPreservesRecordingOrderAcrossInterleavedObservations() {
        ScenarioRun run = ScenarioRun.start(SCENARIO_ID);
        ScenarioRun other = ScenarioRun.start(SCENARIO_ID);
        ReliabilityEvent first = ReliabilityEvent.create(run, EventType.TASK_SUBMITTED, TIMESTAMP,
                Optional.of(TASK), Optional.empty(), "Submitted");
        ReliabilityEvent last = ReliabilityEvent.create(run, EventType.WORKER_FAILED, TIMESTAMP.minusSeconds(1),
                Optional.empty(), Optional.empty(), "Stopped");
        recorder.record(first);
        recorder.record(completionSubmitted(SCENARIO_ID, TASK, TIMESTAMP));
        recorder.record(ReliabilityEvent.create(other, EventType.TASK_SUBMITTED, TIMESTAMP,
                Optional.of(TASK), Optional.empty(), "Different execution"));
        recorder.record(last);

        List<ReliabilityEvent> events = recorder.eventsForRun(run);
        assertEquals(List.of(first, last), events);
        assertEquals(4, recorder.eventsForScenario(SCENARIO_ID).size());
        assertTrue(recorder.eventsForRun(new ScenarioRun(OTHER_SCENARIO_ID, run.executionId())).isEmpty());
        assertThrows(UnsupportedOperationException.class, events::clear);
        assertThrows(NullPointerException.class, () -> recorder.eventsForRun(null));
    }

    @Test
    void recordsTheSuppliedObservation() {
        ReliabilityEvent submitted = completionSubmitted(SCENARIO_ID, TASK, TIMESTAMP);

        recorder.record(submitted);

        assertEquals(List.of(submitted), recorder.events());
    }

    @ParameterizedTest
    @EnumSource(value = EventType.class, names = {"HEARTBEAT_ACCEPTED", "HEARTBEAT_REJECTED"})
    void recordsHeartbeatSubmissionReceiptAndOutcomeAsSeparateObservations(EventType outcomeType) {
        Claim claim = new Claim(TASK, "grant-1", "worker-1", 0);
        ReliabilityEvent submitted = ReliabilityEvent.create(SCENARIO_ID, EventType.HEARTBEAT_SUBMITTED, TIMESTAMP,
                Optional.of(TASK), Optional.of(claim), "Heartbeat sent");
        ReliabilityEvent received = ReliabilityEvent.create(SCENARIO_ID, EventType.HEARTBEAT_RECEIVED, TIMESTAMP,
                Optional.of(TASK), Optional.of(claim), "Execution system received the heartbeat");
        ReliabilityEvent outcome = ReliabilityEvent.create(SCENARIO_ID, outcomeType, TIMESTAMP,
                Optional.of(TASK), Optional.of(claim), outcomeType.name());

        recorder.record(submitted);
        assertEquals(List.of(submitted), recorder.events());

        recorder.record(received);
        assertEquals(List.of(submitted, received), recorder.events());

        recorder.record(outcome);
        List<ReliabilityEvent> expected = List.of(submitted, received, outcome);
        assertEquals(expected, recorder.events());
        assertEquals(expected, recorder.eventsForScenario(SCENARIO_ID));
        assertEquals(expected, recorder.eventsForTask(TASK));
    }

    @Test
    void preservesRecordingOrderAcrossOutOfOrderTimestamps() {
        ReliabilityEvent first = completionSubmitted(SCENARIO_ID, TASK, TIMESTAMP);
        ReliabilityEvent second = completionSubmitted(SCENARIO_ID, TASK, TIMESTAMP.minusSeconds(10));
        ReliabilityEvent third = completionSubmitted(SCENARIO_ID, TASK, TIMESTAMP.plusSeconds(2));

        recorder.record(first);
        recorder.record(second);
        recorder.record(third);

        List<ReliabilityEvent> expected = List.of(first, second, third);
        assertEquals(expected, recorder.events());
        assertEquals(expected, recorder.eventsForScenario(SCENARIO_ID));
        assertEquals(expected, recorder.eventsForTask(TASK));
    }

    @Test
    void retrievesEventsForOneScenario() {
        ReliabilityEvent submitted = completionSubmitted(SCENARIO_ID, TASK, TIMESTAMP);
        ReliabilityEvent unrelated = completionSubmitted(OTHER_SCENARIO_ID, TASK, TIMESTAMP);
        ReliabilityEvent workerFailed = ReliabilityEvent.create(SCENARIO_ID, EventType.WORKER_FAILED, TIMESTAMP,
                Optional.empty(), Optional.empty(), "Worker exited");

        recorder.record(submitted);
        recorder.record(unrelated);
        recorder.record(workerFailed);

        assertEquals(List.of(submitted, workerFailed), recorder.eventsForScenario(SCENARIO_ID));
    }

    @Test
    void retrievesEventsForOneTaskAcrossScenarios() {
        ReliabilityEvent first = completionSubmitted(SCENARIO_ID, TASK, TIMESTAMP);
        ReliabilityEvent unrelated = completionSubmitted(SCENARIO_ID, OTHER_TASK, TIMESTAMP);
        ReliabilityEvent workerFailed = ReliabilityEvent.create(SCENARIO_ID, EventType.WORKER_FAILED, TIMESTAMP,
                Optional.empty(), Optional.empty(), "Worker exited");
        ReliabilityEvent last = completionSubmitted(OTHER_SCENARIO_ID, TASK, TIMESTAMP);

        recorder.record(first);
        recorder.record(unrelated);
        recorder.record(workerFailed);
        recorder.record(last);

        assertEquals(List.of(first, last), recorder.eventsForTask(new TaskHandle("task-1")));
    }

    @Test
    void returnsEmptyHistoryInitiallyAndEmptyResultsForUnmatchedQueries() {
        assertTrue(recorder.events().isEmpty());
        recorder.record(completionSubmitted(SCENARIO_ID, TASK, TIMESTAMP));

        assertTrue(recorder.eventsForScenario(OTHER_SCENARIO_ID).isEmpty());
        assertTrue(recorder.eventsForTask(OTHER_TASK).isEmpty());
    }

    @Test
    void returnsImmutableSnapshotsOfAllQueries() {
        ReliabilityEvent first = completionSubmitted(SCENARIO_ID, TASK, TIMESTAMP);
        ReliabilityEvent later = completionSubmitted(SCENARIO_ID, TASK, TIMESTAMP.plusSeconds(1));
        recorder.record(first);
        List<List<ReliabilityEvent>> snapshots = List.of(
                recorder.events(), recorder.eventsForScenario(SCENARIO_ID), recorder.eventsForTask(TASK));

        recorder.record(later);

        for (List<ReliabilityEvent> snapshot : snapshots) {
            assertThrows(UnsupportedOperationException.class, () -> snapshot.add(later));
            assertEquals(List.of(first), snapshot);
        }
        assertEquals(List.of(first, later), recorder.events());
    }

    @Test
    void rejectsNullEventsAndInvalidQueryArguments() {
        assertThrows(NullPointerException.class, () -> recorder.record(null));
        assertThrows(NullPointerException.class, () -> recorder.eventsForScenario(null));
        assertThrows(IllegalArgumentException.class, () -> recorder.eventsForScenario(""));
        assertThrows(IllegalArgumentException.class, () -> recorder.eventsForScenario(" \t"));
        assertThrows(NullPointerException.class, () -> recorder.eventsForTask(null));
        assertTrue(recorder.events().isEmpty());
    }

    @Test
    void recordsConcurrentObservationsWithoutLosingEvents() throws Exception {
        int writerCount = 4;
        int eventsPerWriter = 100;
        CyclicBarrier start = new CyclicBarrier(writerCount);
        List<ReliabilityEvent> expected = new ArrayList<>();

        try (ExecutorService executor = Executors.newFixedThreadPool(writerCount)) {
            List<Future<List<ReliabilityEvent>>> writers = new ArrayList<>();
            for (int writer = 0; writer < writerCount; writer++) {
                String scenarioId = "concurrent-scenario-" + writer;
                writers.add(executor.submit(() -> {
                    List<ReliabilityEvent> recorded = new ArrayList<>();
                    start.await(10, TimeUnit.SECONDS);
                    for (int eventNumber = 0; eventNumber < eventsPerWriter; eventNumber++) {
                        ReliabilityEvent event = completionSubmitted(scenarioId, TASK, TIMESTAMP);
                        recorder.record(event);
                        recorded.add(event);
                    }
                    assertEquals(recorded, recorder.eventsForScenario(scenarioId));
                    return recorded;
                }));
            }
            for (Future<List<ReliabilityEvent>> writer : writers) {
                expected.addAll(writer.get(10, TimeUnit.SECONDS));
            }
        }

        List<ReliabilityEvent> history = recorder.events();
        assertEquals(writerCount * eventsPerWriter, history.size());
        assertEquals(new HashSet<>(expected), new HashSet<>(history));
    }

    private static ReliabilityEvent completionSubmitted(String scenarioId, TaskHandle task, Instant timestamp) {
        return ReliabilityEvent.create(scenarioId, EventType.COMPLETION_SUBMITTED, timestamp,
                Optional.of(task), Optional.empty(), "Completion request submitted");
    }
}
