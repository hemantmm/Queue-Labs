package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.failures.FailureInjector;
import core.failures.FailureType;
import core.invariants.Invariant;
import core.invariants.InvariantResult;
import core.invariants.InvariantStatus;
import core.model.ScenarioRun;

import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.StringJoiner;

/** One experiment and its evidence check, independent of the adapter used for a run. */
public record Scenario(
        String scenarioId,
        String description,
        Set<Capability> requiredCapabilities,
        Set<FailureType> requiredFailureTypes,
        ControlledAction action,
        Invariant invariant,
        Evaluator evaluator) {
    public Scenario {
        Objects.requireNonNull(scenarioId, "scenarioId");
        Objects.requireNonNull(description, "description");
        requiredCapabilities = Set.copyOf(requiredCapabilities);
        requiredFailureTypes = Set.copyOf(requiredFailureTypes);
        Objects.requireNonNull(action, "action");
        Objects.requireNonNull(invariant, "invariant");
        Objects.requireNonNull(evaluator, "evaluator");
        if (scenarioId.isBlank()) {
            throw new IllegalArgumentException("scenarioId must not be blank");
        }
        if (description.isBlank()) {
            throw new IllegalArgumentException("description must not be blank");
        }
    }

    public Scenario(String scenarioId, String description, Set<Capability> requiredCapabilities,
                    Action action, Invariant invariant, Evaluator evaluator) {
        this(scenarioId, description, requiredCapabilities, Set.of(), action, invariant, evaluator);
    }

    /** Check support when no injector is available. */
    public boolean isSupportedBy(AdapterCapabilities capabilities) {
        return isSupportedBy(capabilities, Set.of());
    }

    public boolean isSupportedBy(AdapterCapabilities capabilities, Set<FailureType> available) {
        Objects.requireNonNull(capabilities, "capabilities");
        Objects.requireNonNull(available, "available");
        return capabilities.supported().containsAll(requiredCapabilities)
                && available.containsAll(requiredFailureTypes);
    }

    public ScenarioResult evaluate(ScenarioRun run, AdapterCapabilities capabilities, List<ReliabilityEvent> history) {
        return evaluate(run, capabilities, Set.of(), history);
    }

    /** A missing capability determines the verdict without invoking the evaluator or citing evidence. */
    public ScenarioResult evaluate(ScenarioRun run, AdapterCapabilities capabilities,
                                   Set<FailureType> available, List<ReliabilityEvent> history) {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(history, "history");
        if (!scenarioId.equals(run.scenarioId())) {
            throw new IllegalArgumentException("Run must belong to this scenario");
        }
        if (!isSupportedBy(capabilities, available)) {
            List<Capability> missing = requiredCapabilities.stream()
                    .filter(capability -> !capabilities.supports(capability))
                    .sorted()
                    .toList();
            List<FailureType> missingTypes = requiredFailureTypes.stream()
                    .filter(type -> !available.contains(type)).sorted().toList();
            StringJoiner explanation = new StringJoiner(". ");
            if (!missing.isEmpty()) {
                explanation.add("Missing required capabilities " + missing);
            }
            if (!missingTypes.isEmpty()) {
                explanation.add("Missing failure types " + missingTypes);
            }
            return new ScenarioResult(run, List.of(), new InvariantResult(invariant,
                    InvariantStatus.UNSUPPORTED, explanation.toString(), List.of()));
        }

        List<ReliabilityEvent> snapshot = List.copyOf(history);
        if (snapshot.stream().anyMatch(event -> !event.belongsTo(run))) {
            throw new IllegalArgumentException("Evaluation requires evidence from a single run");
        }
        InvariantResult result = evaluator.evaluate(snapshot, true);
        if (!invariant.equals(result.invariant())) {
            throw new IllegalStateException("Evaluator returned a result for a different invariant");
        }
        return new ScenarioResult(run, snapshot, result);
    }

    /** Pass the same run to the adapter and record only observations attributable to it. */
    @FunctionalInterface
    public interface Action extends ControlledAction {
        void perform(ScenarioRun run, SystemAdapter adapter, EventRecorder recorder) throws InterruptedException;

        @Override
        default void perform(ScenarioRun run, SystemAdapter adapter, EventRecorder recorder,
                             FailureInjector injector) throws InterruptedException {
            perform(run, adapter, recorder);
        }
    }

    /** The action chooses when to apply declared controls and may release them early. */
    @FunctionalInterface
    public interface ControlledAction {
        void perform(ScenarioRun run, SystemAdapter adapter, EventRecorder recorder,
                     FailureInjector injector) throws InterruptedException;
    }

    /**
     * Evaluate an immutable snapshot of this run's observations. Scenario evaluation calls
     * this only with supported=true. The flag allows existing evaluator method references.
     * Evaluators needing additional inputs such as a deadline can bind them in a lambda.
     */
    @FunctionalInterface
    public interface Evaluator {
        InvariantResult evaluate(List<ReliabilityEvent> history, boolean supported);
    }
}
