package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.EventType;
import core.events.ReliabilityEvent;
import core.invariants.CurrentOwnerCompletionEvaluator;
import core.invariants.InvariantResult;
import core.invariants.SupersededHeartbeatEvaluator;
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
import static core.invariants.CurrentOwnerCompletionEvaluator.INVARIANT;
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

    private final ScenarioExecution execution = new DefaultScenarioExecution();

    @Test
    void validatesInputsBeforeRunningTheAction() {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, EVALUATE);
        SystemAdapter untouched = () -> fail("Adapter accessed for a null scenario");

        assertThrows(NullPointerException.class, () -> execution.execute(null, untouched));
        assertThrows(NullPointerException.class, () -> execution.execute(scenario, null));
        assertThrows(NullPointerException.class, () -> execution.execute(scenario, () -> null));
    }

    @Test
    void readsCapabilitiesOncePerRunAndLeavesEvidenceCollectionToTheAction() throws InterruptedException {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, EVALUATE);
        var adapter = new SystemAdapter() {
            int capabilityReads;
            int evidenceReads;

            @Override
            public AdapterCapabilities capabilities() {
                return new AdapterCapabilities(++capabilityReads == 1 ? REQUIRED : Set.of());
            }

            @Override
            public List<ReliabilityEvent> eventsForScenario(String scenarioId) {
                assertEquals(ID, scenarioId);
                evidenceReads++;
                return List.of();
            }
        };

        assertEquals(INCONCLUSIVE, execution.execute(scenario, adapter).invariantResult().status());
        assertEquals(1, adapter.capabilityReads);
        assertEquals(1, adapter.evidenceReads);
        assertEquals(UNSUPPORTED, execution.execute(scenario, adapter).invariantResult().status());
        assertEquals(2, adapter.capabilityReads);
        assertEquals(1, adapter.evidenceReads);
    }

    @Test
    void isolatesRepeatedRunsAndExcludesOtherScenariosBeforeEvaluation() throws InterruptedException {
        List<ReliabilityEvent> expected = history(COMPLETION_REJECTED);
        Scenario.Action record = (id, adapter, recorder) -> {
            assertTrue(recorder.events().isEmpty());
            recorder.record(ReliabilityEvent.create("other", CLAIM_ACQUIRED, Instant.EPOCH,
                    Optional.empty(), Optional.empty(), "Unrelated claim"));
            expected.forEach(recorder::record);
        };
        Scenario scenario = new Scenario(ID, DESCRIPTION, Set.of(OWNERSHIP_FENCING), record, INVARIANT,
                (history, supported) -> {
                    assertEquals(expected, history);
                    return EVALUATE.evaluate(history, supported);
                });
        SystemAdapter adapter = () -> new AdapterCapabilities(Set.of(OWNERSHIP_FENCING));

        assertEquals(expected, execution.execute(scenario, adapter).events());
        assertEquals(expected, execution.execute(scenario, adapter).events());
    }

    @Test
    void sameScenarioAndEvaluatorUseEachAdaptersOwnEvidenceInRecordingOrder() throws InterruptedException {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, EVALUATE);
        List<ReliabilityEvent> rejected = history(COMPLETION_REJECTED);
        List<ReliabilityEvent> accepted = history(COMPLETION_ACCEPTED);

        ScenarioResult first = execution.execute(scenario, target(rejected));
        ScenarioResult second = execution.execute(scenario, target(accepted));

        assertEquals(ID, first.scenarioId());
        assertEquals(INVARIANT, first.invariantResult().invariant());
        assertEquals(PASS, first.invariantResult().status());
        assertEquals(rejected, first.events());
        assertEquals(rejected.stream().map(ReliabilityEvent::eventId).toList(),
                first.invariantResult().evidenceEventIds());
        assertEquals(FAIL, second.invariantResult().status());
        assertEquals(accepted, second.events());
    }

    @Test
    void missingCapabilitySkipsActionAndEvaluator() throws InterruptedException {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED,
                (id, adapter, recorder) -> fail("Unsupported action ran"), INVARIANT,
                (history, supported) -> fail("Unsupported experiment was evaluated"));
        SystemAdapter adapter = () -> new AdapterCapabilities(Set.of(OWNERSHIP_FENCING));

        ScenarioResult result = execution.execute(scenario, adapter);

        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(result.invariantResult().explanation().contains(EVIDENCE_COLLECTION.name()));
        assertTrue(result.events().isEmpty());
    }

    @Test
    void missingCapabilityOverridesAnEvaluatorThatWouldPassWithoutSupport() throws InterruptedException {
        Scenario.Evaluator alwaysPass = (history, supported) -> new InvariantResult(
                INVARIANT, PASS, "Always passes", List.of());
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, alwaysPass);
        SystemAdapter adapter = () -> new AdapterCapabilities(Set.of(OWNERSHIP_FENCING));

        assertEquals(PASS, alwaysPass.evaluate(List.of(), false).status());
        ScenarioResult result = execution.execute(scenario, adapter);

        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertEquals(INVARIANT, result.invariantResult().invariant());
        assertTrue(result.invariantResult().evidenceEventIds().isEmpty());
        assertTrue(result.events().isEmpty());
    }

    @Test
    void supportedRunWithoutObservationsIsInconclusive() throws InterruptedException {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, EVALUATE);
        ScenarioResult result = execution.execute(scenario, target(List.of()));

        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertTrue(result.events().isEmpty());
    }

    @Test
    void rejectsAnEvaluatorBoundToADifferentInvariant() {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT,
                new SupersededHeartbeatEvaluator()::evaluate);

        assertThrows(IllegalStateException.class, () -> scenario.evaluate(new AdapterCapabilities(REQUIRED), List.of()));
    }

    @Test
    void interruptionPropagatesWithoutEvaluation() {
        Scenario scenario = new Scenario(ID, DESCRIPTION, REQUIRED,
                (id, adapter, recorder) -> { throw new InterruptedException(); }, INVARIANT,
                (history, supported) -> fail("Interrupted run was evaluated"));

        assertThrows(InterruptedException.class, () -> execution.execute(scenario, target(List.of())));
    }

    @Test
    void requirementsAreImmutableAndOnlyExplicitCapabilitiesAreRequired() {
        Set<Capability> required = EnumSet.copyOf(REQUIRED);
        Scenario scenario = new Scenario(ID, DESCRIPTION, required, COLLECT, INVARIANT, EVALUATE);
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
        assertThrows(NullPointerException.class, () -> new Scenario(null, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, null, REQUIRED, COLLECT, INVARIANT, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, DESCRIPTION, null, COLLECT, INVARIANT, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, DESCRIPTION, REQUIRED, null, INVARIANT, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, null, EVALUATE));
        assertThrows(NullPointerException.class, () -> new Scenario(ID, DESCRIPTION, REQUIRED, COLLECT, INVARIANT, null));
        assertThrows(IllegalArgumentException.class,
                () -> new Scenario(" ", DESCRIPTION, REQUIRED, COLLECT, INVARIANT, EVALUATE));
        assertThrows(IllegalArgumentException.class, () -> new Scenario(ID, "\t", REQUIRED, COLLECT, INVARIANT, EVALUATE));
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
