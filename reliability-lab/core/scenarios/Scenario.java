package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.AdapterCapabilities.Capability;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.events.ReliabilityEvent;
import core.invariants.InvariantResult;

import java.util.List;
import java.util.Objects;
import java.util.Set;

/** One experiment and its evidence check, independent of the adapter used for a run. */
public record Scenario(
        String scenarioId,
        String description,
        Set<Capability> requiredCapabilities,
        Action action,
        Evaluator evaluator) {
    public Scenario {
        Objects.requireNonNull(scenarioId, "scenarioId");
        Objects.requireNonNull(description, "description");
        requiredCapabilities = Set.copyOf(requiredCapabilities);
        Objects.requireNonNull(action, "action");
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

    /** Interact with the supplied target and record observations for this run in recording order. */
    @FunctionalInterface
    public interface Action {
        void perform(String scenarioId, SystemAdapter adapter, EventRecorder recorder) throws InterruptedException;
    }

    /**
     * Evaluate an immutable snapshot of this run's observations. A missing required capability
     * yields UNSUPPORTED. Incomplete evidence on a supported target can yield INCONCLUSIVE.
     * Evaluators needing additional inputs such as a deadline can bind them in a lambda.
     */
    @FunctionalInterface
    public interface Evaluator {
        InvariantResult evaluate(List<ReliabilityEvent> history, boolean supported);
    }
}
