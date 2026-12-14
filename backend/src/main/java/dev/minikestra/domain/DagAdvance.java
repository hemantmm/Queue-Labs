package dev.minikestra.domain;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Pure rules for "what can run" and "what can never run". The queue's claim SQL implements the
 * same readiness rule; these methods are the ones unit tests pin down.
 */
public final class DagAdvance {

    private DagAdvance() {}

    /** Tasks in CREATED or RETRYING whose every dependency is SUCCESS. */
    public static List<String> ready(Dag dag, Map<String, TaskStatus> status) {
        List<String> ready = new ArrayList<>();
        for (String id : dag.taskIds()) {
            TaskStatus current = status.get(id);
            if (current != TaskStatus.CREATED && current != TaskStatus.RETRYING) {
                continue;
            }
            boolean unblocked = true;
            for (String dependency : dag.dependenciesOf(id)) {
                if (status.get(dependency) != TaskStatus.SUCCESS) {
                    unblocked = false;
                    break;
                }
            }
            if (unblocked) {
                ready.add(id);
            }
        }
        return ready;
    }

    /**
     * Tasks still waiting (CREATED or RETRYING) that have a FAILED or SKIPPED ancestor.
     * Descendants of those tasks are included too, so a failed join does not leave orphans queued.
     */
    public static List<String> toSkip(Dag dag, Map<String, TaskStatus> status) {
        Map<String, TaskStatus> simulated = new HashMap<>(status);
        List<String> skipped = new ArrayList<>();
        boolean progressed = true;
        while (progressed) {
            progressed = false;
            for (String id : dag.taskIds()) {
                TaskStatus current = simulated.get(id);
                if (current != TaskStatus.CREATED && current != TaskStatus.RETRYING) {
                    continue;
                }
                boolean blocked = false;
                for (String dependency : dag.dependenciesOf(id)) {
                    TaskStatus dependencyStatus = simulated.get(dependency);
                    if (dependencyStatus == TaskStatus.FAILED || dependencyStatus == TaskStatus.SKIPPED) {
                        blocked = true;
                        break;
                    }
                }
                if (blocked) {
                    simulated.put(id, TaskStatus.SKIPPED);
                    skipped.add(id);
                    progressed = true;
                }
            }
        }
        return skipped;
    }
}
