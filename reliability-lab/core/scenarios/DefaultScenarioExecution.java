package core.scenarios;

import core.adapters.AdapterCapabilities;
import core.adapters.SystemAdapter;
import core.events.EventRecorder;
import core.failures.FailureInjector;
import core.failures.FailureType;
import core.model.ScenarioRun;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Runs each scenario with a fresh recorder. The action alone imports adapter observations
 * and must finish recording this run's events before it returns. The runner reads only
 * the recorder, so it never fetches the same adapter history a second time.
 */
public final class DefaultScenarioExecution implements ScenarioExecution {
    private final FailureInjector injector;

    public DefaultScenarioExecution() {
        this(FailureInjector.of(Map.of()));
    }

    public DefaultScenarioExecution(FailureInjector injector) {
        this.injector = Objects.requireNonNull(injector, "injector");
    }

    @Override
    public ScenarioResult execute(Scenario scenario, SystemAdapter adapter) throws InterruptedException {
        Objects.requireNonNull(scenario, "scenario");
        Objects.requireNonNull(adapter, "adapter");

        AdapterCapabilities capabilities = Objects.requireNonNull(adapter.capabilities(), "adapter.capabilities()");
        Set<FailureType> available = Set.copyOf(injector.supportedTypes());
        EventRecorder recorder = new EventRecorder();
        ScenarioRun run = ScenarioRun.start(scenario.scenarioId());
        if (scenario.isSupportedBy(capabilities, available)) {
            try (var controls = new RunFailureInjector(run, scenario.requiredFailureTypes(), injector)) {
                scenario.action().perform(run, adapter, recorder, controls);
            }
        }
        return scenario.evaluate(run, capabilities, available, recorder.eventsForRun(run));
    }
}
