package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.invariants.Invariant;
import core.invariants.InvariantResult;
import core.invariants.InvariantStatus;
import core.model.ScenarioRun;

import java.util.List;
import java.util.Objects;
import java.util.Set;

/** One experiment and its evidence check, independent of the adapter used for a run. */
public record Scenario(
        String scenarioId,
        String description,
        Set<Capability> requiredCapabilities,
        Action action,
        Invariant invariant,
        Evaluator evaluator) {
    public Scenario {
        Objects.requireNonNull(scenarioId, "scenarioId");
        Objects.requireNonNull(description, "description");
        requiredCapabilities = Set.copyOf(requiredCapabilities);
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

    /** Check only the operations and testing capabilities explicitly required by the scenario. */
    public boolean isSupportedBy(AdapterCapabilities capabilities) {
        Objects.requireNonNull(capabilities, "capabilities");
        return capabilities.supported().containsAll(requiredCapabilities);
    }

    /** A missing capability determines the verdict without invoking the evaluator or citing evidence. */
    public ScenarioResult evaluate(ScenarioRun run, AdapterCapabilities capabilities, List<ReliabilityEvent> history) {
        Objects.requireNonNull(run, "run");
        Objects.requireNonNull(history, "history");
        if (!scenarioId.equals(run.scenarioId())) {
            throw new IllegalArgumentException("Run must belong to this scenario");
        }
        if (!isSupportedBy(capabilities)) {
            List<Capability> missing = requiredCapabilities.stream()
                    .filter(capability -> !capabilities.supports(capability))
                    .sorted()
                    .toList();
            return new ScenarioResult(run, List.of(), new InvariantResult(invariant,
                    InvariantStatus.UNSUPPORTED, "Missing required capabilities " + missing, List.of()));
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
    public interface Action {
        void perform(ScenarioRun run, SystemAdapter adapter, EventRecorder recorder) throws InterruptedException;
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
