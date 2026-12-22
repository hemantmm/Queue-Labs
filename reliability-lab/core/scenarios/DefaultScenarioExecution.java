package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;

import java.util.Objects;

/**
 * Runs each scenario with a fresh recorder. The action alone imports adapter observations
 * and must finish recording this run's events before it returns. The runner reads only
 * the recorder, so it never fetches the same adapter history a second time.
 */
public final class DefaultScenarioExecution implements ScenarioExecution {
    @Override
    public ScenarioResult execute(Scenario scenario, SystemAdapter adapter) throws InterruptedException {
        Objects.requireNonNull(scenario, "scenario");
        Objects.requireNonNull(adapter, "adapter");

        AdapterCapabilities capabilities = Objects.requireNonNull(adapter.capabilities(), "adapter.capabilities()");
        EventRecorder recorder = new EventRecorder();
        String id = scenario.scenarioId();
        if (scenario.isSupportedBy(capabilities)) {
            scenario.action().perform(id, adapter, recorder);
        }
        return scenario.evaluate(capabilities, recorder.eventsForScenario(id));
    }
}
