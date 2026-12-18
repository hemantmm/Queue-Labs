package core.model;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static core.model.OperationResult.Outcome.ACCEPTED;
import static core.model.OperationResult.Outcome.INDETERMINATE;
import static core.model.OperationResult.Outcome.REJECTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OperationResultTest {
    @Test
    void distinguishesAllThreeOutcomesWithoutDiagnostics() {
        OperationResult accepted = new OperationResult(ACCEPTED, Optional.empty());
        OperationResult rejected = new OperationResult(REJECTED, Optional.empty());
        OperationResult indeterminate = new OperationResult(INDETERMINATE, Optional.empty());

        assertEquals(ACCEPTED, accepted.outcome());
        assertEquals(REJECTED, rejected.outcome());
        assertEquals(INDETERMINATE, indeterminate.outcome());
        assertNotEquals(accepted, rejected);
        assertNotEquals(accepted, indeterminate);
        assertNotEquals(rejected, indeterminate);
        assertTrue(accepted.detail().isEmpty());
    }

    @Test
    void preservesDiagnosticDetailForAnIndeterminateOutcome() {
        OperationResult result = new OperationResult(INDETERMINATE, Optional.of("response timed out"));

        assertEquals(Optional.of("response timed out"), result.detail());
    }

    @Test
    void requiresAnOutcomeAndUsesAnOptionalForDetail() {
        assertThrows(NullPointerException.class, () -> new OperationResult(null, Optional.empty()));
        assertThrows(NullPointerException.class, () -> new OperationResult(ACCEPTED, null));
    }
}
