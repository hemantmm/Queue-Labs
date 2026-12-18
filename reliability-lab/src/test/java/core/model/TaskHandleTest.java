package core.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TaskHandleTest {
    @Test
    void identifiesTheSameTaskAcrossObservations() {
        TaskHandle task = new TaskHandle("workflow-4/task-9");

        assertEquals("workflow-4/task-9", task.taskId());
        assertEquals(task, new TaskHandle("workflow-4/task-9"));
        assertNotEquals(task, new TaskHandle("workflow-4/task-10"));
    }

    @Test
    void requiresANonBlankId() {
        assertThrows(NullPointerException.class, () -> new TaskHandle(null));
        assertThrows(IllegalArgumentException.class, () -> new TaskHandle(" "));
    }
}
