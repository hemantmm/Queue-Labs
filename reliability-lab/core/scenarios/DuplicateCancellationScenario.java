package core.scenarios;

import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

import static core.model.TaskState.CANCELLED;
import static core.model.TaskState.SUCCEEDED;

/** Replay one grant-scoped cancellation, then try to replace it with a worker success. */
public final class DuplicateCancellationScenario {
    public static final String ID = "duplicate-cancellation";

    private DuplicateCancellationScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        return create(task, 2, timeout);
    }

    /** The count includes the first cancellation. Each call has its own observation window. */
    public static Scenario create(TaskHandle task, int deliveries, Duration timeout) {
        return DuplicateCompletionScenario.replay(proposals(task), deliveries, timeout, false);
    }

    /** Overlapping copies share a request ID, so only independently proven violations are conclusive. */
    public static Scenario concurrent(TaskHandle task, Duration timeout) {
        return DuplicateCompletionScenario.replay(proposals(task), 2, timeout, true);
    }

    private static DuplicateCompletionScenario.Replay proposals(TaskHandle task) {
        var cancellation = new TaskSnapshot(task, CANCELLED, Optional.empty(), Map.of(), Optional.empty());
        var completion = new TaskSnapshot(task, SUCCEEDED, Optional.empty(),
                Map.of("result", "completed"), Optional.empty());
        return new DuplicateCompletionScenario.Replay(ID,
                "Replay one cancellation and challenge it with a successful completion.", cancellation, completion);
    }
}
