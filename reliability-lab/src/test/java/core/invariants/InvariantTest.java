package core.invariants;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class InvariantTest {
    private static final String ID = "INV-099";
    private static final String NAME = "Task state is observable";
    private static final String DESCRIPTION = "A submitted task can be located by its handle.";

    @Test
    void preservesTheInvariantDefinition() {
        Invariant invariant = new Invariant(ID, NAME, DESCRIPTION);

        assertEquals(ID, invariant.invariantId());
        assertEquals(NAME, invariant.name());
        assertEquals(DESCRIPTION, invariant.description());
    }

    @Test
    void rejectsNullFields() {
        assertThrows(NullPointerException.class, () -> new Invariant(null, NAME, DESCRIPTION));
        assertThrows(NullPointerException.class, () -> new Invariant(ID, null, DESCRIPTION));
        assertThrows(NullPointerException.class, () -> new Invariant(ID, NAME, null));
    }

    @Test
    void rejectsBlankFields() {
        assertThrows(IllegalArgumentException.class, () -> new Invariant("", NAME, DESCRIPTION));
        assertThrows(IllegalArgumentException.class, () -> new Invariant(ID, " ", DESCRIPTION));
        assertThrows(IllegalArgumentException.class, () -> new Invariant(ID, NAME, "\t"));
    }
}
