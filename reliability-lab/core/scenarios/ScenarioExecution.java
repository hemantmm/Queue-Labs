package core.scenarios;

import core.adapters.SystemAdapter;

/** Contract for executing a scenario once against a chosen target. */
@FunctionalInterface
public interface ScenarioExecution {
    /**
     * Check the scenario's requirements against the adapter before performing any action.
     * If unsupported, skip the action and evaluate an empty history with supported=false.
     *
     * Otherwise, supply the scenario ID, adapter and a fresh recorder to the action.
     * Evaluate only this run's scenario events in recording order with supported=true,
     * even if no events were observed. Return the same snapshot with the evaluator's verdict.
     * Propagate interruption without issuing a verdict for the interrupted run.
     */
    ScenarioResult execute(Scenario scenario, SystemAdapter adapter) throws InterruptedException;
}
