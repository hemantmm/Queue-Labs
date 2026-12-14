package dev.minikestra.domain;

import java.util.List;

/** The slice of a task the DAG checker needs: an id and its prerequisite ids. */
public interface TaskNode {
    String id();

    List<String> dependsOn();
}
