package core.scenarios;

import java.util.List;

/**
 * Verifies that a worker that lost ownership cannot complete a reassigned task.
 * Use a fresh task for each late result and configure the system to reassign abandoned work.
 * Give worker A and worker B distinct success outputs so the final result can be attributed.
 * A run needs evidence that the system received the late report after worker B claimed
 * the task and before worker B completed it.
 */
public final class StaleWorkerCompletionScenario {

    public static final String ID = "stale-worker-completion";

    public enum LateResult {
        SUCCESS,
        FAILURE
    }

    public record Step(String name, String description) {}

    private StaleWorkerCompletionScenario() {}

    public static List<Step> steps(LateResult lateResult) {
        return List.of(
                new Step("Setup",
                        "Submit one task. Wait for worker A to claim it and retain the original claim."),
                new Step("Failure injection",
                        "Cause worker A to become stale. Observe that the system revokes its ownership."),
                new Step("Recovery",
                        "Wait for worker B to claim the same task. Record its owner, state, outputs, and error "
                                + "while the new claim is active."),
                new Step("Stale action",
                        "Submit a late %s from worker A using the original claim.".formatted(lateResult.name())
                                + " Keep worker B's claim active until the system has handled the report."),
                new Step("Expected result",
                        "Worker B still owns the active claim. The late report leaves the task's state, "
                                + "outputs, and error unchanged."),
                new Step("Verification",
                        "Complete the task using worker B's claim. Verify that the final state is "
                                + "successful and the recorded result came from worker B."));
    }
}
