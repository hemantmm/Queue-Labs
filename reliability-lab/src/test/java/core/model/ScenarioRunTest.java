package core.model;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ScenarioRunTest {
    @Test
    void independentRunsHaveDistinctIdsAndCanBeReconstructed() {
        ScenarioRun run = ScenarioRun.start("recovery");
        assertNotEquals(run.executionId(), ScenarioRun.start("recovery").executionId());
        assertEquals(run, new ScenarioRun("recovery", run.executionId()));
    }

    @Test
    void requiresBothIdentifiers() {
        assertThrows(NullPointerException.class, () -> ScenarioRun.start(null));
        assertThrows(NullPointerException.class, () -> new ScenarioRun("recovery", null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "\t"})
    void rejectsBlankScenarioIds(String id) {
        assertThrows(IllegalArgumentException.class, () -> ScenarioRun.start(id));
    }
}
