package core.events;

import core.model.Claim;
import core.model.CompletionRequest;
import core.model.ScenarioRun;
import core.model.TaskDependency;
import core.model.TaskHandle;
import core.model.TaskSnapshot;
import core.model.TaskState;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReliabilityEventTest {
    private static final UUID EVENT_ID = UUID.fromString("9de5ff15-5a2b-4d54-88ea-387ad4a575a0");
    private static final String SCENARIO_ID = "worker-recovery";
    private static final Instant TIMESTAMP = Instant.parse("2026-01-15T11:30:00Z");
    private static final EventType TYPE = EventType.CLAIM_ACQUIRED;
    private static final String DETAIL = "Worker acquired ownership";

    private final TaskHandle task = new TaskHandle("task-1");
    private final Claim claim = new Claim(task, "grant-41", "worker-1", 0);

    @Test
    void runAwareFactoriesPreserveExecutionAndPayloads() {
        ScenarioRun run = ScenarioRun.start(SCENARIO_ID);
        TaskSnapshot snapshot = new TaskSnapshot(task, TaskState.SUCCEEDED, Optional.empty(), Map.of(), Optional.empty());
        CompletionRequest request = new CompletionRequest(UUID.randomUUID(), snapshot);
        TaskDependency dependency = new TaskDependency(task, new TaskHandle("upstream"), 1);
        ReliabilityEvent acquired = ReliabilityEvent.create(run, TYPE, TIMESTAMP,
                Optional.empty(), Optional.of(claim), DETAIL);
        ReliabilityEvent observed = ReliabilityEvent.create(run, EventType.TASK_SNAPSHOT_OBSERVED, TIMESTAMP,
                Optional.empty(), Optional.empty(), "Stored state", snapshot);
        ReliabilityEvent completion = ReliabilityEvent.completion(run, EventType.COMPLETION_ACCEPTED, TIMESTAMP,
                claim, request, Optional.of(snapshot), "Accepted");
        ReliabilityEvent declared = ReliabilityEvent.dependencyDeclared(run, TIMESTAMP, dependency, "Prerequisite");

        for (ReliabilityEvent event : List.of(acquired, observed, completion, declared)) {
            assertTrue(event.belongsTo(run));
            assertEquals(Optional.of(run.executionId()), event.executionId());
            assertEquals(Optional.of(task), event.task());
        }
        assertEquals(Optional.of(snapshot), observed.taskSnapshot());
        assertEquals(Optional.of(snapshot), completion.taskSnapshot());
        assertEquals(Optional.of(request), completion.completionRequest());
        assertEquals(Optional.of(dependency), declared.dependency());
    }

    @Test
    void preservesAllRecordedFields() {
        ReliabilityEvent event = new ReliabilityEvent(EVENT_ID, SCENARIO_ID, TYPE, TIMESTAMP,
                Optional.of(new TaskHandle("task-1")), Optional.of(claim), DETAIL);

        assertEquals(EVENT_ID, event.eventId());
        assertEquals(SCENARIO_ID, event.scenarioId());
        assertTrue(event.executionId().isEmpty());
        assertEquals(TYPE, event.type());
        assertEquals(TIMESTAMP, event.timestamp());
        assertEquals(Optional.of(task), event.task());
        assertEquals(Optional.of(claim), event.claim());
        assertEquals(DETAIL, event.detail());
        assertTrue(event.taskSnapshot().isEmpty());
        assertTrue(event.completionRequest().isEmpty());
        assertTrue(event.dependency().isEmpty());
    }

    @Test
    void recordsBothEndsOfADependencyInTheDeclaringScenario() {
        TaskDependency dependency = new TaskDependency(task, new TaskHandle("upstream"), 2);
        ReliabilityEvent event = ReliabilityEvent.dependencyDeclared(SCENARIO_ID, TIMESTAMP, dependency, DETAIL);

        assertEquals(EventType.DEPENDENCY_DECLARED, event.type());
        assertEquals(SCENARIO_ID, event.scenarioId());
        assertEquals(Optional.of(task), event.task());
        assertEquals(Optional.of(dependency), event.dependency());
    }

    @Test
    void rejectsInvalidDependencyDefinitions() {
        TaskHandle upstream = new TaskHandle("upstream");
        assertThrows(NullPointerException.class, () -> new TaskDependency(null, upstream, 1));
        assertThrows(NullPointerException.class, () -> new TaskDependency(task, null, 1));
        assertThrows(IllegalArgumentException.class, () -> new TaskDependency(task, task, 1));
        assertThrows(IllegalArgumentException.class, () -> new TaskDependency(task, upstream, 0));
    }

    @Test
    void requiresDependencyPayloadsToMatchTheEventTypeAndDownstreamTask() {
        TaskHandle upstream = new TaskHandle("upstream");
        TaskDependency dependency = new TaskDependency(task, upstream, 1);
        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.create(SCENARIO_ID,
                EventType.DEPENDENCY_DECLARED, TIMESTAMP, Optional.of(task), Optional.empty(), DETAIL));
        assertThrows(IllegalArgumentException.class, () -> new ReliabilityEvent(EVENT_ID, SCENARIO_ID, TYPE,
                TIMESTAMP, Optional.of(task), Optional.empty(), DETAIL, Optional.empty(), Optional.empty(),
                Optional.of(dependency)));
        assertThrows(IllegalArgumentException.class, () -> new ReliabilityEvent(EVENT_ID, SCENARIO_ID,
                EventType.DEPENDENCY_DECLARED, TIMESTAMP, Optional.of(upstream), Optional.empty(), DETAIL,
                Optional.empty(), Optional.empty(), Optional.of(dependency)));
    }

    @Test
    void assignsDistinctIdsToNewEventsWithIdenticalObservations() {
        ReliabilityEvent first = ReliabilityEvent.create(SCENARIO_ID, TYPE, TIMESTAMP,
                Optional.of(task), Optional.of(claim), DETAIL);
        ReliabilityEvent second = ReliabilityEvent.create(SCENARIO_ID, TYPE, TIMESTAMP,
                Optional.of(task), Optional.of(claim), DETAIL);

        assertNotEquals(first.eventId(), second.eventId());
        assertEquals(TIMESTAMP, first.timestamp());
        assertEquals(TIMESTAMP, second.timestamp());
    }

    @Test
    void allowsWorkerEventsWithoutTaskOrClaimContext() {
        ReliabilityEvent event = ReliabilityEvent.create(SCENARIO_ID, EventType.WORKER_FAILED, TIMESTAMP,
                Optional.empty(), Optional.empty(), "Worker exited");

        assertTrue(event.task().isEmpty());
        assertTrue(event.claim().isEmpty());
    }

    @Test
    void allowsTaskEventsWithoutAClaim() {
        ReliabilityEvent event = ReliabilityEvent.create(SCENARIO_ID, EventType.TASK_SUBMITTED, TIMESTAMP,
                Optional.of(task), Optional.empty(), "Task submitted");

        assertEquals(Optional.of(task), event.task());
        assertTrue(event.claim().isEmpty());
    }

    @Test
    void recordsCompletionReceiptWithItsTaskAndClaim() {
        ReliabilityEvent event = ReliabilityEvent.create(SCENARIO_ID, EventType.COMPLETION_RECEIVED, TIMESTAMP,
                Optional.of(task), Optional.of(claim), "Execution system received the completion request");

        assertEquals(EventType.COMPLETION_RECEIVED, event.type());
        assertEquals(Optional.of(task), event.task());
        assertEquals(Optional.of(claim), event.claim());
    }

    @ParameterizedTest
    @EnumSource(value = EventType.class, names = {"HEARTBEAT_SUBMITTED", "HEARTBEAT_RECEIVED",
            "HEARTBEAT_ACCEPTED", "HEARTBEAT_REJECTED"})
    void representsEachHeartbeatObservationWithItsTaskAndClaim(EventType heartbeatType) {
        ReliabilityEvent event = ReliabilityEvent.create(SCENARIO_ID, heartbeatType, TIMESTAMP,
                Optional.of(task), Optional.of(claim), heartbeatType.name());

        assertEquals(heartbeatType, event.type());
        assertEquals(Optional.of(task), event.task());
        assertEquals(Optional.of(claim), event.claim());
    }

    @Test
    void keepsTheCompletionProposalSeparateFromTheObservedResult() {
        TaskSnapshot proposed = new TaskSnapshot(task, TaskState.FAILED, Optional.empty(),
                Map.of(), Optional.of("request error"));
        TaskSnapshot observed = new TaskSnapshot(task, TaskState.SUCCEEDED, Optional.empty(),
                Map.of("result", "winner"), Optional.empty());
        CompletionRequest request = new CompletionRequest(UUID.randomUUID(), proposed);
        ReliabilityEvent event = ReliabilityEvent.completion(SCENARIO_ID, EventType.COMPLETION_REJECTED,
                TIMESTAMP, claim, request, Optional.of(observed), "Rejected competing completion");

        assertEquals(Optional.of(request), event.completionRequest());
        assertEquals(Optional.of(observed), event.taskSnapshot());
        assertEquals(Optional.of(task), event.task());
    }

    @Test
    void rejectsMissingOrInconsistentCompletionEvidence() {
        TaskSnapshot proposed = new TaskSnapshot(task, TaskState.SUCCEEDED, Optional.empty(),
                Map.of("result", "winner"), Optional.empty());
        CompletionRequest request = new CompletionRequest(UUID.randomUUID(), proposed);
        Claim unrelated = new Claim(new TaskHandle("other-task"), "other-grant", "worker-2", 0);

        assertThrows(NullPointerException.class, () -> new CompletionRequest(null, proposed));
        assertThrows(NullPointerException.class, () -> new CompletionRequest(UUID.randomUUID(), null));
        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.completion(SCENARIO_ID,
                EventType.COMPLETION_RECEIVED, TIMESTAMP, unrelated, request, Optional.empty(), DETAIL));
        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.completion(SCENARIO_ID,
                EventType.HEARTBEAT_ACCEPTED, TIMESTAMP, claim, request, Optional.empty(), DETAIL));
        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.create(SCENARIO_ID,
                EventType.TASK_SNAPSHOT_OBSERVED, TIMESTAMP, Optional.of(task), Optional.empty(), DETAIL));
    }

    @Test
    void preservesTheSnapshotAndDerivesTheTaskWhenOmitted() {
        TaskSnapshot snapshot = new TaskSnapshot(task, TaskState.SUCCEEDED, Optional.empty(),
                Map.of("result", "worker-b"), Optional.empty());
        ReliabilityEvent event = ReliabilityEvent.create(SCENARIO_ID, EventType.TASK_COMPLETED, TIMESTAMP,
                Optional.empty(), Optional.empty(), "Stored task result observed", snapshot);

        assertEquals(Optional.of(task), event.task());
        assertEquals(Optional.of(snapshot), event.taskSnapshot());
    }

    @Test
    void rejectsSnapshotsForDifferentTasks() {
        TaskSnapshot snapshot = new TaskSnapshot(new TaskHandle("task-2"), TaskState.SUCCEEDED, Optional.empty(),
                Map.of(), Optional.empty());

        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.create(SCENARIO_ID,
                EventType.TASK_COMPLETED, TIMESTAMP, Optional.of(task), Optional.empty(), DETAIL, snapshot));
        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.create(SCENARIO_ID,
                EventType.TASK_COMPLETED, TIMESTAMP, Optional.empty(), Optional.of(claim), DETAIL, snapshot));
    }

    @Test
    void derivesTheTaskFromTheClaimWhenOmitted() {
        ReliabilityEvent event = ReliabilityEvent.create(SCENARIO_ID, TYPE, TIMESTAMP,
                Optional.empty(), Optional.of(claim), DETAIL);

        assertEquals(Optional.of(task), event.task());
        assertEquals(Optional.of(claim), event.claim());
    }

    @Test
    void rejectsAClaimForADifferentTask() {
        TaskHandle otherTask = new TaskHandle("task-2");

        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.create(SCENARIO_ID, TYPE, TIMESTAMP,
                Optional.of(otherTask), Optional.of(claim), DETAIL));
    }

    @Test
    void rejectsNullFields() {
        assertThrows(NullPointerException.class, () -> new ReliabilityEvent(null, SCENARIO_ID, TYPE, TIMESTAMP,
                Optional.empty(), Optional.empty(), DETAIL));
        assertThrows(NullPointerException.class, () -> new ReliabilityEvent(EVENT_ID, null, TYPE, TIMESTAMP,
                Optional.empty(), Optional.empty(), DETAIL));
        assertThrows(NullPointerException.class, () -> new ReliabilityEvent(EVENT_ID, SCENARIO_ID, null, TIMESTAMP,
                Optional.empty(), Optional.empty(), DETAIL));
        assertThrows(NullPointerException.class, () -> new ReliabilityEvent(EVENT_ID, SCENARIO_ID, TYPE, null,
                Optional.empty(), Optional.empty(), DETAIL));
        assertThrows(NullPointerException.class, () -> new ReliabilityEvent(EVENT_ID, SCENARIO_ID, TYPE, TIMESTAMP,
                null, Optional.empty(), DETAIL));
        assertThrows(NullPointerException.class, () -> new ReliabilityEvent(EVENT_ID, SCENARIO_ID, TYPE, TIMESTAMP,
                Optional.empty(), null, DETAIL));
        assertThrows(NullPointerException.class, () -> new ReliabilityEvent(EVENT_ID, SCENARIO_ID, TYPE, TIMESTAMP,
                Optional.empty(), Optional.empty(), null));
        assertThrows(NullPointerException.class, () -> new ReliabilityEvent(EVENT_ID, SCENARIO_ID, TYPE, TIMESTAMP,
                Optional.empty(), Optional.empty(), DETAIL, null));
    }

    @Test
    void rejectsBlankScenarioIdsAndDetails() {
        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.create(" ", TYPE, TIMESTAMP,
                Optional.empty(), Optional.empty(), DETAIL));
        assertThrows(IllegalArgumentException.class, () -> ReliabilityEvent.create(SCENARIO_ID, TYPE, TIMESTAMP,
                Optional.empty(), Optional.empty(), "\t"));
    }
}
