package core.model;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TaskSnapshotTest {
    private final TaskHandle task = new TaskHandle("task-1");

    @Test
    void recordsTheObservedStateAndActiveClaim() {
        Claim claim = new Claim(new TaskHandle("task-1"), "grant-42", "worker-1", 0);
        TaskSnapshot snapshot = new TaskSnapshot(task, TaskState.RUNNING, Optional.of(claim),
                Map.of("result", "worker output"), Optional.empty());

        assertEquals(task, snapshot.task());
        assertEquals(TaskState.RUNNING, snapshot.state());
        assertEquals(Optional.of(claim), snapshot.activeClaim());
        assertEquals(Map.of("result", "worker output"), snapshot.outputs());
        assertTrue(snapshot.error().isEmpty());
    }

    @Test
    void recordsAnErrorWithNoActiveClaimOrOutputs() {
        TaskSnapshot snapshot = new TaskSnapshot(task, TaskState.FAILED, Optional.empty(),
                Map.of(), Optional.of("worker reported failure"));

        assertEquals(TaskState.FAILED, snapshot.state());
        assertTrue(snapshot.activeClaim().isEmpty());
        assertTrue(snapshot.outputs().isEmpty());
        assertEquals(Optional.of("worker reported failure"), snapshot.error());
    }

    @Test
    void holdsAnImmutableCopyOfTheObservedOutputs() {
        Map<String, String> outputs = new HashMap<>();
        outputs.put("result", "original");
        TaskSnapshot snapshot = new TaskSnapshot(task, TaskState.SUCCEEDED, Optional.empty(),
                outputs, Optional.empty());

        outputs.put("result", "updated");

        assertEquals(Map.of("result", "original"), snapshot.outputs());
        assertThrows(UnsupportedOperationException.class, () -> snapshot.outputs().put("other", "value"));
    }

    @Test
    void rejectsAnActiveClaimForAnotherTask() {
        Claim claim = new Claim(new TaskHandle("task-2"), "grant-42", "worker-1", 0);

        assertThrows(IllegalArgumentException.class, () -> new TaskSnapshot(task, TaskState.RUNNING,
                Optional.of(claim), Map.of(), Optional.empty()));
    }
}
