package core.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ClaimTest {
    private final TaskHandle task = new TaskHandle("task-1");

    @Test
    void distinguishesTwoGrantsToTheSameWorkerOnTheSameAttempt() {
        Claim stale = new Claim(task, "grant-41", "worker-1", 0);
        Claim current = new Claim(task, "grant-42", "worker-1", 0);

        assertEquals(stale.task(), current.task());
        assertEquals(stale.workerId(), current.workerId());
        assertEquals(stale.attempt(), current.attempt());
        assertNotEquals(stale.ownershipId(), current.ownershipId());
        assertNotEquals(stale, current);
    }

    @Test
    void preservesTheSameGrantWhenObservedAgain() {
        Claim original = new Claim(task, "grant-41", "worker-1", 0);
        Claim observed = new Claim(new TaskHandle("task-1"), "grant-41", "worker-1", 0);

        assertEquals("grant-41", observed.ownershipId());
        assertEquals(original, observed);
    }

    @Test
    void requiresATaskAndNonBlankOwnershipAndWorkerIds() {
        assertThrows(NullPointerException.class, () -> new Claim(null, "grant-41", "worker-1", 0));
        assertThrows(NullPointerException.class, () -> new Claim(task, null, "worker-1", 0));
        assertThrows(NullPointerException.class, () -> new Claim(task, "grant-41", null, 0));
        assertThrows(IllegalArgumentException.class, () -> new Claim(task, " ", "worker-1", 0));
        assertThrows(IllegalArgumentException.class, () -> new Claim(task, "grant-41", " ", 0));
    }

    @Test
    void rejectsNegativeAttempts() {
        assertThrows(IllegalArgumentException.class, () -> new Claim(task, "grant-41", "worker-1", -1));
    }
}
