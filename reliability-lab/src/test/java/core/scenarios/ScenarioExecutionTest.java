package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
import core.invariants.CurrentOwnerCompletionEvaluator;
import core.model.Claim;
import core.model.TaskHandle;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static core.adapters.AdapterCapabilities.Capability.EVIDENCE_COLLECTION;
import static core.adapters.AdapterCapabilities.Capability.OWNERSHIP_FENCING;
import static core.events.EventType.CLAIM_ACQUIRED;
import static core.events.EventType.COMPLETION_ACCEPTED;
import static core.events.EventType.COMPLETION_RECEIVED;
import static core.events.EventType.COMPLETION_REJECTED;
import static core.events.EventType.OWNERSHIP_REVOKED;
import static core.invariants.InvariantStatus.FAIL;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.PASS;
import static core.invariants.InvariantStatus.UNSUPPORTED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class ScenarioExecutionTest {
    private static final String ID = StaleWorkerCompletionScenario.ID;
    private static final String DESCRIPTION = "Check how the target handles a stale completion.";
    private static final Set<Capability> REQUIRED = Set.of(EVIDENCE_COLLECTION, OWNERSHIP_FENCING);
    private static final Scenario.Action COLLECT = (id, adapter, recorder) ->
            adapter.eventsForScenario(id).forEach(recorder::record);
    private static final Scenario.Evaluator EVALUATE = new CurrentOwnerCompletionEvaluator()::evaluate;

    // Test-only example of the execution contract.
    private final ScenarioExecution execution = (scenario, adapter) -> {
        boolean supported = scenario.isSupportedBy(adapter.capabilities());
        EventRecorder recorder = new EventRecorder();
        if (supported) {
            scenario.action().perform(scenario.scenarioId(), adapter, recorder);
        }
        List<ReliabilityEvent> history = recorder.eventsForScenario(scenario.scenarioId());
        return new ScenarioResult(scenario.scenarioId(), history, scenario.evaluator().evaluate(history, supported));
    };

    @Test
    void sameScenarioAndEvaluatorUseEachAdaptersOwnEvidenceInRecordingOrder() throws InterruptedException {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, EVALUATE);
        List<ReliabilityEvent> rejected = history(COMPLETION_REJECTED);
        List<ReliabilityEvent> accepted = history(COMPLETION_ACCEPTED);

        ScenarioResult first = execution.execute(scenario, target(rejected));
        ScenarioResult second = execution.execute(scenario, target(accepted));

        assertEquals(ID, first.scenarioId());
        assertEquals(CurrentOwnerCompletionEvaluator.INVARIANT, first.invariantResult().invariant());
        assertEquals(PASS, first.invariantResult().status());
        assertEquals(rejected, first.events());
        assertEquals(rejected.stream().map(ReliabilityEvent::eventId).toList(),
                first.invariantResult().evidenceEventIds());
        assertEquals(FAIL, second.invariantResult().status());
        assertEquals(accepted, second.events());
    }

    @Test
    void missingCapabilitySkipsActionAndReportsUnsupported() throws InterruptedException {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED,
                (id, adapter, recorder) -> fail("Unsupported action ran"), EVALUATE);
        SystemAdapter adapter = () -> new AdapterCapabilities(Set.of(OWNERSHIP_FENCING));

        ScenarioResult result = execution.execute(scenario, adapter);

        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(result.events().isEmpty());
    }

    @Test
    void supportedRunWithoutObservationsIsInconclusive() throws InterruptedException {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, EVALUATE);
        ScenarioResult result = execution.execute(scenario, target(List.of()));

        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertTrue(result.events().isEmpty());
    }

    @Test
    void interruptionPropagatesWithoutEvaluation() {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED,
                (id, adapter, recorder) -> { throw new InterruptedException(); },
                (history, supported) -> fail("Interrupted run was evaluated"));

        assertThrows(InterruptedException.class, () -> execution.execute(scenario, target(List.of())));
    }

    @Test
    void requirementsAreImmutableAndOnlyExplicitCapabilitiesAreRequired() {
        Set<Capability> required = EnumSet.copyOf(REQUIRED);
        Scenario scenario = new Scenario(ID, DESCRIPTION, required, COLLECT, EVALUATE);
        required.clear();

        assertEquals(REQUIRED, scenario.requiredCapabilities());
        assertThrows(UnsupportedOperationException.class, () -> scenario.requiredCapabilities().clear());
        assertFalse(scenario.isSupportedBy(new AdapterCapabilities(Set.of(EVIDENCE_COLLECTION))));
        assertFalse(scenario.isSupportedBy(new AdapterCapabilities(Set.of(OWNERSHIP_FENCING))));
        assertTrue(scenario.isSupportedBy(new AdapterCapabilities(REQUIRED)));
        assertTrue(scenario.isSupportedBy(new AdapterCapabilities(EnumSet.allOf(Capability.class))));
        assertThrows(NullPointerException.class, () -> scenario.isSupportedBy(null));
    }

    @Test
    void rejectsIncompleteScenarioDefinitions() {
        assertThrows(NullPointerException.class, () -> new Scenario(null, DESCRIPTION, REQUIRED, COLLECT, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, null, REQUIRED, COLLECT, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, DESCRIPTION, null, COLLECT, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, DESCRIPTION, REQUIRED, null, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, null));
        assertThrows(IllegalArgumentException.class, () -> new Scenario(" ", DESCRIPTION, REQUIRED, COLLECT, EVALUATE));
        assertThrows(IllegalArgumentException.class, () -> new Scenario(ID, "\t", REQUIRED, COLLECT, EVALUATE));
    }

    private static SystemAdapter target(List<ReliabilityEvent> events) {
        EventRecorder observations = new EventRecorder();
        events.forEach(observations::record);
        return new SystemAdapter() {
            @Override
            public AdapterCapabilities capabilities() {
                return new AdapterCapabilities(REQUIRED);
            }

            @Override
            public List<ReliabilityEvent> eventsForScenario(String scenarioId) {
                return observations.eventsForScenario(scenarioId);
            }
        };
    }

    private static List<ReliabilityEvent> history(EventType outcome) {
        TaskHandle task = new TaskHandle("task-1");
        Claim original = new Claim(task, "grant-1", "worker-a", 0);
        Claim replacement = new Claim(task, "grant-2", "worker-b", 1);
        return List.of(event(CLAIM_ACQUIRED, original, 5), event(OWNERSHIP_REVOKED, original, 4),
                event(CLAIM_ACQUIRED, replacement, 3), event(COMPLETION_RECEIVED, original, 2),
                event(outcome, original, 1));
    }

    private static ReliabilityEvent event(EventType type, Claim claim, int second) {
        return ReliabilityEvent.create(ID, type, Instant.ofEpochSecond(second),
                Optional.empty(), Optional.of(claim), type.name());
    }
}
