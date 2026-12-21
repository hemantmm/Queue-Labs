package core.adapters;

import core.adapters.AdapterCapabilities.Capability;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
import core.invariants.CurrentOwnerCompletionEvaluator;
import core.invariants.InvariantStatus;
import core.model.TaskHandle;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static core.adapters.AdapterCapabilities.Capability.CLAIM_OBSERVATION;
import static core.adapters.AdapterCapabilities.Capability.EVIDENCE_COLLECTION;
import static core.adapters.AdapterCapabilities.Capability.OWNERSHIP_FENCING;
import static core.adapters.AdapterCapabilities.Capability.TASK_OBSERVATION;
import static core.adapters.AdapterCapabilities.Capability.TASK_SUBMISSION;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SystemAdapterTest {
    private static final String SCENARIO = "worker-recovery";
    private static final TaskHandle TASK = new TaskHandle("task-1");

    private static SystemAdapter defaultsWith(Capability... advertised) {
        AdapterCapabilities capabilities = new AdapterCapabilities(Set.of(advertised));
        return () -> capabilities;
    }

    @Test
    void optionalOperationsExplicitlyReportMissingSupport() {
        SystemAdapter adapter = defaultsWith();

        assertThrows(UnsupportedOperationException.class, () -> adapter.submitTask(SCENARIO, TASK));
        assertThrows(UnsupportedOperationException.class, () -> adapter.observeTask(TASK));
        assertThrows(UnsupportedOperationException.class, () -> adapter.awaitClaim(TASK, Duration.ofSeconds(1)));
        assertThrows(UnsupportedOperationException.class, () -> adapter.eventsForScenario(SCENARIO));
    }

    @Test
    void advertisingAnOperationRequiresOverridingItsDefault() {
        assertThrows(IllegalStateException.class, () -> defaultsWith(TASK_SUBMISSION).submitTask(SCENARIO, TASK));
        assertThrows(IllegalStateException.class, () -> defaultsWith(TASK_OBSERVATION).observeTask(TASK));
        assertThrows(IllegalStateException.class,
                () -> defaultsWith(CLAIM_OBSERVATION).awaitClaim(TASK, Duration.ofSeconds(1)));
        assertThrows(IllegalStateException.class, () -> defaultsWith(EVIDENCE_COLLECTION).eventsForScenario(SCENARIO));
    }

    @Test
    void rejectsNullArgumentsBeforeCheckingSupport() {
        SystemAdapter adapter = defaultsWith();

        assertThrows(NullPointerException.class, () -> adapter.submitTask(null, TASK));
        assertThrows(NullPointerException.class, () -> adapter.submitTask(SCENARIO, null));
        assertThrows(NullPointerException.class, () -> adapter.observeTask(null));
        assertThrows(NullPointerException.class, () -> adapter.awaitClaim(null, Duration.ofSeconds(1)));
        assertThrows(NullPointerException.class, () -> adapter.awaitClaim(TASK, null));
        assertThrows(NullPointerException.class, () -> adapter.eventsForScenario(null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "\t"})
    void rejectsBlankScenarioIdsBeforeCheckingSupport(String scenarioId) {
        SystemAdapter adapter = defaultsWith();

        assertThrows(IllegalArgumentException.class, () -> adapter.submitTask(scenarioId, TASK));
        assertThrows(IllegalArgumentException.class, () -> adapter.eventsForScenario(scenarioId));
    }

    @Test
    void requiresAStrictlyPositiveClaimTimeout() {
        SystemAdapter adapter = defaultsWith();

        assertThrows(IllegalArgumentException.class, () -> adapter.awaitClaim(TASK, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> adapter.awaitClaim(TASK, Duration.ofNanos(-1)));
        assertThrows(UnsupportedOperationException.class, () -> adapter.awaitClaim(TASK, Duration.ofNanos(1)));
        assertThrows(IllegalArgumentException.class, () -> defaultsWith(CLAIM_OBSERVATION).awaitClaim(TASK, Duration.ZERO));
    }

    @Test
    void anAdapterCanExposeOnlyRecordedEvidence() {
        EventRecorder recorder = new EventRecorder();
        SystemAdapter adapter = new SystemAdapter() {
            @Override
            public AdapterCapabilities capabilities() {
                return new AdapterCapabilities(Set.of(EVIDENCE_COLLECTION));
            }

            @Override
            public List<ReliabilityEvent> eventsForScenario(String scenarioId) {
                return recorder.eventsForScenario(scenarioId);
            }
        };
        ReliabilityEvent submitted = ReliabilityEvent.create(SCENARIO, EventType.TASK_SUBMITTED, Instant.EPOCH,
                Optional.of(TASK), Optional.empty(), "Task submitted");
        recorder.record(submitted);

        assertTrue(adapter.capabilities().supports(EVIDENCE_COLLECTION));
        assertEquals(List.of(submitted), adapter.eventsForScenario(SCENARIO));
        assertThrows(UnsupportedOperationException.class, () -> adapter.submitTask(SCENARIO, TASK));
    }

    @Test
    void capabilityReportingDistinguishesUnsupportedTestsFromMissingEvidence() {
        CurrentOwnerCompletionEvaluator evaluator = new CurrentOwnerCompletionEvaluator();
        AdapterCapabilities unsupported = new AdapterCapabilities(Set.of(EVIDENCE_COLLECTION));
        AdapterCapabilities supported = new AdapterCapabilities(Set.of(EVIDENCE_COLLECTION, OWNERSHIP_FENCING));

        assertEquals(InvariantStatus.UNSUPPORTED,
                evaluator.evaluate(List.of(), unsupported.supports(OWNERSHIP_FENCING)).status());
        assertEquals(InvariantStatus.INCONCLUSIVE,
                evaluator.evaluate(List.of(), supported.supports(OWNERSHIP_FENCING)).status());
    }
}
