package core.scenarios;

import core.adapters.SystemAdapter;

/** Contract for executing a scenario once against a chosen target. */
@FunctionalInterface
public interface ScenarioExecution {
    /**
     * Allocate a unique run for every invocation, including unsupported executions.
     * Check the scenario's requirements against a snapshot of the adapter's capabilities.
     * If unsupported, skip the action and pass an empty history to {@link Scenario#evaluate}.
     *
     * Otherwise, supply the run, adapter and a fresh recorder to the action.
     * In both cases return the result of {@link Scenario#evaluate} with the same capabilities
     * and only events matching both scenario and execution IDs in recording order.
     * Propagate interruption without issuing a verdict for the interrupted run.
     */
    ScenarioResult execute(Scenario scenario, SystemAdapter adapter) throws InterruptedException;
}
