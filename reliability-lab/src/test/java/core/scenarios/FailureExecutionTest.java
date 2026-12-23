package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.SystemAdapter;
import core.failures.FailureInjection;
import core.failures.FailureInjector;
import core.failures.FailureTarget;
import core.failures.FailureType;
import core.invariants.CurrentOwnerCompletionEvaluator;
import core.model.ScenarioRun;
import core.model.TaskHandle;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static core.adapters.AdapterCapabilities.Capability.OWNERSHIP_FENCING;
import static core.failures.FailureType.BLOCK_COMPLETION;
import static core.failures.FailureType.PAUSE_EXECUTION;
import static core.invariants.CurrentOwnerCompletionEvaluator.INVARIANT;
import static core.invariants.InvariantStatus.INCONCLUSIVE;
import static core.invariants.InvariantStatus.UNSUPPORTED;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class FailureExecutionTest {
    private static final SystemAdapter ADAPTER = () -> new AdapterCapabilities(Set.of(OWNERSHIP_FENCING));
    private static final Scenario.Evaluator NEVER = (events, supported) -> fail("Unexpected evaluation");
    private static final Scenario.ControlledAction SKIP = (run, adapter, recorder, controls) -> fail("Action ran");
    private final List<String> log = new ArrayList<>();

    private static Scenario scenario(Set<FailureType> types, Scenario.ControlledAction action,
                                     Scenario.Evaluator evaluator) {
        return new Scenario("recovery", "Exercise recovery", Set.of(OWNERSHIP_FENCING),
                types, action, INVARIANT, evaluator);
    }

    private static FailureTarget target(ScenarioRun run) {
        return new FailureTarget(run, new TaskHandle("task"), "grant");
    }

    private DefaultScenarioExecution runner() {
        return new DefaultScenarioExecution(FailureInjector.of(Map.of(
                PAUSE_EXECUTION, target -> {
                    log.add("pause");
                    return () -> log.add("resume");
                },
                BLOCK_COMPLETION, target -> {
                    log.add("block");
                    return () -> log.add("release");
                })));
    }

    @Test
    void actionControlsTimingAndRunnerCleansUpInReverseOrderBeforeEvaluation() throws InterruptedException {
        var required = EnumSet.of(PAUSE_EXECUTION, BLOCK_COMPLETION);
        Scenario scenario = scenario(required, (run, adapter, recorder, controls) -> {
            log.add("start");
            controls.inject(PAUSE_EXECUTION, target(run));
            controls.inject(BLOCK_COMPLETION, target(run));
            log.add("end");
        }, (history, supported) -> {
            log.add("evaluate");
            return new CurrentOwnerCompletionEvaluator().evaluate(history, supported);
        });
        required.clear();
        assertThrows(UnsupportedOperationException.class, () -> scenario.requiredFailureTypes().clear());

        ScenarioResult result = runner().execute(scenario, ADAPTER);

        assertEquals(List.of("start", "pause", "block", "end", "release", "resume", "evaluate"), log);
        assertEquals(INCONCLUSIVE, result.invariantResult().status());
        assertTrue(result.events().isEmpty());
    }

    @Test
    void missingInjectorSkipsActionAndEvaluator() throws InterruptedException {
        Scenario scenario = scenario(Set.of(PAUSE_EXECUTION), SKIP, NEVER);
        ScenarioResult result = new DefaultScenarioExecution().execute(scenario, ADAPTER);

        assertEquals(UNSUPPORTED, result.invariantResult().status());
        assertTrue(result.invariantResult().explanation().contains(PAUSE_EXECUTION.name()));
        assertTrue(result.events().isEmpty());
    }

    @Test
    void partialSupportCannotStartAnExperiment() throws InterruptedException {
        FailureInjector injector = FailureInjector.of(Map.of(PAUSE_EXECUTION, t -> fail("Unexpected injection")));
        Scenario scenario = scenario(Set.of(PAUSE_EXECUTION, BLOCK_COMPLETION), SKIP, NEVER);
        var runner = new DefaultScenarioExecution(injector);

        ScenarioResult partial = runner.execute(scenario, ADAPTER);
        assertEquals(UNSUPPORTED, partial.invariantResult().status());
        assertTrue(partial.invariantResult().explanation().contains(BLOCK_COMPLETION.name()));
        assertFalse(partial.invariantResult().explanation().contains(PAUSE_EXECUTION.name()));

        ScenarioResult both = runner.execute(scenario, () -> new AdapterCapabilities(Set.of()));
        assertEquals(UNSUPPORTED, both.invariantResult().status());
        assertTrue(both.invariantResult().explanation().contains(OWNERSHIP_FENCING.name()));
        assertTrue(both.invariantResult().explanation().contains(BLOCK_COMPLETION.name()));
    }

    @Test
    void failureCapabilitiesAreReadOncePerRunAndAdapterRequirementsStillApply() throws InterruptedException {
        var injector = new FailureInjector() {
            int reads;

            @Override
            public Set<FailureType> supportedTypes() {
                reads++;
                return reads <= 2 ? Set.of(PAUSE_EXECUTION) : Set.of();
            }

            @Override
            public FailureInjection inject(FailureType type, FailureTarget target) {
                return fail("Unexpected injection");
            }
        };
        var runner = new DefaultScenarioExecution(injector);
        Scenario scenario = scenario(Set.of(PAUSE_EXECUTION), (run, adapter, recorder, controls) -> log.add("action"),
                new CurrentOwnerCompletionEvaluator()::evaluate);

        assertEquals(UNSUPPORTED, runner.execute(scenario, () -> new AdapterCapabilities(Set.of())).invariantResult().status());
        assertTrue(log.isEmpty());
        assertEquals(INCONCLUSIVE, runner.execute(scenario, ADAPTER).invariantResult().status());
        assertEquals(UNSUPPORTED, runner.execute(scenario, ADAPTER).invariantResult().status());
        assertEquals(3, injector.reads);
        assertEquals(List.of("action"), log);
    }

    @Test
    void declaredModesAreNeverAppliedAutomaticallyAndCannotEscapeTheRun() throws InterruptedException {
        var saved = new AtomicReference<FailureInjector>();
        Scenario scenario = scenario(Set.of(PAUSE_EXECUTION), (run, adapter, recorder, controls) -> {
            saved.set(controls);
            assertEquals(Set.of(PAUSE_EXECUTION), controls.supportedTypes());
            assertThrows(UnsupportedOperationException.class, () -> controls.inject(BLOCK_COMPLETION, target(run)));
            FailureTarget foreign = target(ScenarioRun.start(run.scenarioId()));
            assertThrows(IllegalArgumentException.class, () -> controls.inject(PAUSE_EXECUTION, foreign));
        }, new CurrentOwnerCompletionEvaluator()::evaluate);

        ScenarioResult result = runner().execute(scenario, ADAPTER);
        assertThrows(IllegalStateException.class, () -> saved.get().inject(PAUSE_EXECUTION, target(result.run())));
        assertTrue(log.isEmpty());
    }

    @Test
    void earlyReleaseIsIdempotentAndActionFailureStillCleansUpRemainingControls() {
        var error = new IllegalStateException("Action failed");
        Scenario scenario = scenario(Set.of(PAUSE_EXECUTION, BLOCK_COMPLETION), (run, adapter, recorder, controls) -> {
            controls.inject(PAUSE_EXECUTION, target(run)).close();
            controls.inject(BLOCK_COMPLETION, target(run));
            throw error;
        }, NEVER);

        assertSame(error, assertThrows(IllegalStateException.class, () -> runner().execute(scenario, ADAPTER)));
        assertEquals(List.of("pause", "resume", "block", "release"), log);
    }

    @Test
    void interruptionDuringSecondInjectionReleasesFirstControl() {
        var interrupted = new InterruptedException();
        var injector = FailureInjector.of(Map.of(
                PAUSE_EXECUTION, target -> () -> log.add("resume"),
                BLOCK_COMPLETION, target -> { throw interrupted; }));
        Scenario scenario = scenario(Set.of(PAUSE_EXECUTION, BLOCK_COMPLETION), (run, adapter, recorder, controls) -> {
            controls.inject(PAUSE_EXECUTION, target(run));
            controls.inject(BLOCK_COMPLETION, target(run));
        }, NEVER);

        assertSame(interrupted, assertThrows(InterruptedException.class,
                () -> new DefaultScenarioExecution(injector).execute(scenario, ADAPTER)));
        assertEquals(List.of("resume"), log);
    }

    @Test
    void cleanupFailurePreventsEvaluationAndPreservesLaterFailures() {
        var resume = new IllegalStateException("Resume failed");
        var release = new IllegalStateException("Release failed");
        var injector = FailureInjector.of(Map.of(
                PAUSE_EXECUTION, target -> () -> { throw resume; },
                BLOCK_COMPLETION, target -> () -> { throw release; }));
        Scenario scenario = scenario(Set.of(PAUSE_EXECUTION, BLOCK_COMPLETION), (run, adapter, recorder, controls) -> {
            controls.inject(PAUSE_EXECUTION, target(run));
            controls.inject(BLOCK_COMPLETION, target(run));
        }, NEVER);

        assertSame(release, assertThrows(IllegalStateException.class,
                () -> new DefaultScenarioExecution(injector).execute(scenario, ADAPTER)));
        assertArrayEquals(new Throwable[]{resume}, release.getSuppressed());
    }

    @Test
    void cleanupFailureDoesNotMaskInterruption() {
        var interrupted = new InterruptedException();
        var cleanup = new IllegalStateException("Resume failed");
        var injector = FailureInjector.of(Map.of(PAUSE_EXECUTION, target -> () -> { throw cleanup; }));
        Scenario scenario = scenario(Set.of(PAUSE_EXECUTION), (run, adapter, recorder, controls) -> {
            controls.inject(PAUSE_EXECUTION, target(run));
            throw interrupted;
        }, NEVER);

        assertSame(interrupted, assertThrows(InterruptedException.class,
                () -> new DefaultScenarioExecution(injector).execute(scenario, ADAPTER)));
        assertArrayEquals(new Throwable[]{cleanup}, interrupted.getSuppressed());
    }
}
