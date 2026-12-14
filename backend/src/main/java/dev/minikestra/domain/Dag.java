package dev.minikestra.domain;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A validated task graph. Dependencies point at prerequisites: {@code B -> A} means B waits for A.
 * Cycles, duplicate ids, and references to unknown tasks are rejected at construction.
 */
public final class Dag {

    private final List<String> taskIds;
    private final Map<String, List<String>> dependencies;
    private final Map<String, List<String>> dependents;

    private Dag(
            List<String> taskIds,
            Map<String, List<String>> dependencies,
            Map<String, List<String>> dependents
    ) {
        this.taskIds = taskIds;
        this.dependencies = dependencies;
        this.dependents = dependents;
    }

    public static Dag of(List<? extends TaskNode> tasks) {
        if (tasks == null || tasks.isEmpty()) {
            throw new DagException("workflow needs at least one task");
        }
        Map<String, List<String>> deps = new LinkedHashMap<>();
        for (TaskNode task : tasks) {
            if (task.id() == null || task.id().isBlank()) {
                throw new DagException("every task needs an id");
            }
            if (deps.containsKey(task.id())) {
                throw new DagException("duplicate task id '" + task.id() + "'");
            }
            deps.put(task.id(), List.copyOf(task.dependsOn() == null ? List.of() : task.dependsOn()));
        }
        for (var entry : deps.entrySet()) {
            String id = entry.getKey();
            Set<String> seen = new HashSet<>();
            for (String dependency : entry.getValue()) {
                if (!seen.add(dependency)) {
                    throw new DagException("task '" + id + "' lists dependency '" + dependency + "' more than once");
                }
                if (dependency.equals(id)) {
                    throw new DagException("task '" + id + "' depends on itself");
                }
                if (!deps.containsKey(dependency)) {
                    throw new DagException("task '" + id + "' depends on unknown task '" + dependency + "'");
                }
            }
        }
        Map<String, Integer> color = new HashMap<>();
        for (String id : deps.keySet()) {
            walk(id, deps, color, new ArrayDeque<>());
        }
        Map<String, List<String>> dependents = new LinkedHashMap<>();
        for (String id : deps.keySet()) {
            dependents.put(id, new ArrayList<>());
        }
        for (var entry : deps.entrySet()) {
            for (String dependency : entry.getValue()) {
                dependents.get(dependency).add(entry.getKey());
            }
        }
        Map<String, List<String>> frozenDeps = new LinkedHashMap<>();
        Map<String, List<String>> frozenDependents = new LinkedHashMap<>();
        for (String id : deps.keySet()) {
            frozenDeps.put(id, List.copyOf(deps.get(id)));
            frozenDependents.put(id, List.copyOf(dependents.get(id)));
        }
        return new Dag(List.copyOf(deps.keySet()), frozenDeps, frozenDependents);
    }

    private static void walk(
            String id,
            Map<String, List<String>> deps,
            Map<String, Integer> color,
            Deque<String> stack
    ) {
        int state = color.getOrDefault(id, 0);
        if (state == 1) {
            List<String> cycle = new ArrayList<>();
            boolean seen = false;
            for (String frame : stack) {
                if (frame.equals(id)) {
                    seen = true;
                }
                if (seen) {
                    cycle.add(frame);
                }
            }
            cycle.add(id);
            throw new DagException("cycle in task dependencies: " + String.join(" -> ", cycle));
        }
        if (state == 2) {
            return;
        }
        color.put(id, 1);
        stack.addLast(id);
        for (String dependency : deps.getOrDefault(id, List.of())) {
            walk(dependency, deps, color, stack);
        }
        stack.removeLast();
        color.put(id, 2);
    }

    public List<String> taskIds() {
        return taskIds;
    }

    public List<String> dependenciesOf(String taskId) {
        return dependencies.getOrDefault(taskId, List.of());
    }

    public List<String> dependentsOf(String taskId) {
        return dependents.getOrDefault(taskId, List.of());
    }
}
