package core.invariants;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InvariantResultTest {
    private static final Invariant INVARIANT = new Invariant("INV-099", "Task state is observable",
            "A submitted task can be located by its handle.");
    private static final String EXPLANATION = "The task submission was observed.";
    private static final UUID FIRST_EVENT_ID = UUID.fromString("9de5ff15-5a2b-4d54-88ea-387ad4a575a0");
    private static final UUID SECOND_EVENT_ID = UUID.fromString("15ed0698-f987-4968-a772-dd9139065d4f");

    @ParameterizedTest
    @EnumSource(InvariantStatus.class)
    void preservesFieldsForEachStatus(InvariantStatus status) {
        List<UUID> evidence = List.of(FIRST_EVENT_ID, SECOND_EVENT_ID);

        InvariantResult result = new InvariantResult(INVARIANT, status, EXPLANATION, evidence);

        assertEquals(INVARIANT, result.invariant());
        assertEquals(status, result.status());
        assertEquals(EXPLANATION, result.explanation());
        assertEquals(evidence, result.evidenceEventIds());
    }

    @ParameterizedTest
    @EnumSource(value = InvariantStatus.class, names = {"INCONCLUSIVE", "UNSUPPORTED"})
    void allowsAResultWithoutEvidence(InvariantStatus status) {
        InvariantResult result = new InvariantResult(INVARIANT, status, "No observations are available.", List.of());

        assertTrue(result.evidenceEventIds().isEmpty());
    }

    @Test
    void keepsAnImmutableCopyOfTheEvidenceIds() {
        List<UUID> evidence = new ArrayList<>(List.of(FIRST_EVENT_ID));
        InvariantResult result = new InvariantResult(INVARIANT, InvariantStatus.PASS, EXPLANATION, evidence);

        evidence.set(0, SECOND_EVENT_ID);

        assertEquals(List.of(FIRST_EVENT_ID), result.evidenceEventIds());
        assertThrows(UnsupportedOperationException.class, () -> result.evidenceEventIds().add(SECOND_EVENT_ID));
    }

    @Test
    void rejectsNullFieldsAndEvidenceIds() {
        assertThrows(NullPointerException.class, () -> new InvariantResult(null, InvariantStatus.PASS,
                EXPLANATION, List.of()));
        assertThrows(NullPointerException.class, () -> new InvariantResult(INVARIANT, null, EXPLANATION, List.of()));
        assertThrows(NullPointerException.class, () -> new InvariantResult(INVARIANT, InvariantStatus.PASS,
                null, List.of()));
        assertThrows(NullPointerException.class, () -> new InvariantResult(INVARIANT, InvariantStatus.PASS,
                EXPLANATION, null));
        assertThrows(NullPointerException.class, () -> new InvariantResult(INVARIANT, InvariantStatus.PASS,
                EXPLANATION, Collections.singletonList(null)));
    }

    @Test
    void rejectsABlankExplanation() {
        assertThrows(IllegalArgumentException.class, () -> new InvariantResult(INVARIANT, InvariantStatus.PASS,
                " \t", List.of(FIRST_EVENT_ID)));
    }
}
