package core.scenarios;

import core.invariants.ConcurrentCompletionEvaluator;
import core.model.TaskHandle;
import core.model.TaskSnapshot;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static core.adapters.AdapterCapabilities.Capability.*;
import static core.model.TaskState.CANCELLED;
import static core.model.TaskState.SUCCEEDED;

/** Race a worker's success against cancellation of the same running execution. */
public final class CancellationCompletionRaceScenario {
    public static final String ID = "cancellation-completion-race";

    private CancellationCompletionRaceScenario() {}

    public static Scenario create(TaskHandle task, Duration timeout) {
        var success = new TaskSnapshot(task, SUCCEEDED, Optional.empty(),
                Map.of("result", "completed"), Optional.empty());
        var cancellation = new TaskSnapshot(task, CANCELLED, Optional.empty(), Map.of(), Optional.empty());

        // Each terminal proposal gets its own UUID. Both adapter operations report the
        // existing completion stages with the original request and ownership grant.
        var action = ConcurrentTaskUpdateScenario.action(success, cancellation, timeout,
                (adapter, run, grant, request, wait) -> {
                    if (request.proposedResult().state() == CANCELLED) {
                        adapter.submitCancellation(run, grant, request, wait);
                    } else {
                        adapter.submitCompletion(run, grant, request, wait);
                    }
                });
        return new Scenario(ID, "Race cancellation and successful completion on one active grant.",
                Set.of(TASK_SUBMISSION, CLAIM_OBSERVATION, TASK_OBSERVATION, COMPLETION_SUBMISSION,
                        CANCELLATION_SUBMISSION, CONCURRENT_COMPLETION, EVIDENCE_COLLECTION),
                action, ConcurrentCompletionEvaluator.INVARIANT,
                (history, supported) -> ConcurrentTaskUpdateScenario.evaluate(ID, history, supported));
    }
}
