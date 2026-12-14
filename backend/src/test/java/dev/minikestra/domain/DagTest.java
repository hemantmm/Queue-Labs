package dev.minikestra.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

class DagTest {

    @Test
    void linearChainIsReadyFromTheRoot() {
        Dag dag = Dag.of(List.of(node("a", List.of()), node("b", List.of("a")), node("c", List.of("b"))));

        assertThat(DagAdvance.ready(dag, statuses("a", TaskStatus.CREATED, "b", TaskStatus.CREATED, "c", TaskStatus.CREATED)))
                .containsExactly("a");

        assertThat(DagAdvance.ready(dag, statuses("a", TaskStatus.SUCCESS, "b", TaskStatus.CREATED, "c", TaskStatus.CREATED)))
                .containsExactly("b");
    }

    @Test
    void independentTasksAreReadyTogether() {
        Dag dag = Dag.of(List.of(
                node("start", List.of()),
                node("left", List.of("start")),
                node("right", List.of("start")),
                node("join", List.of("left", "right"))));

        assertThat(DagAdvance.ready(dag, statuses(
                "start", TaskStatus.SUCCESS,
                "left", TaskStatus.CREATED,
                "right", TaskStatus.CREATED,
                "join", TaskStatus.CREATED)))
                .containsExactly("left", "right");

        assertThat(DagAdvance.ready(dag, statuses(
                "start", TaskStatus.SUCCESS,
                "left", TaskStatus.SUCCESS,
                "right", TaskStatus.RUNNING,
                "join", TaskStatus.CREATED)))
                .isEmpty();
    }

    @Test
    void failedAncestorSkipsTheRestOfTheBranch() {
        Dag dag = Dag.of(List.of(
                node("a", List.of()),
                node("b", List.of("a")),
                node("c", List.of("a")),
                node("d", List.of("b", "c"))));

        assertThat(DagAdvance.toSkip(dag, statuses(
                "a", TaskStatus.FAILED,
                "b", TaskStatus.CREATED,
                "c", TaskStatus.RETRYING,
                "d", TaskStatus.CREATED)))
                .containsExactly("b", "c", "d");
    }

    @Test
    void diamondSkipsOnlyTheBlockedJoin() {
        Dag dag = Dag.of(List.of(
                node("a", List.of()),
                node("b", List.of("a")),
                node("c", List.of("a")),
                node("d", List.of("b", "c"))));

        assertThat(DagAdvance.toSkip(dag, statuses(
                "a", TaskStatus.SUCCESS,
                "b", TaskStatus.FAILED,
                "c", TaskStatus.SUCCESS,
                "d", TaskStatus.CREATED)))
                .containsExactly("d");
    }

    @Test
    void runningTaskIsNotSkippedOutFromUnderAWorker() {
        Dag dag = Dag.of(List.of(node("a", List.of()), node("b", List.of("a"))));

        assertThat(DagAdvance.toSkip(dag, statuses("a", TaskStatus.FAILED, "b", TaskStatus.RUNNING)))
                .isEmpty();
    }

    @Test
    void rejectsCyclesDuplicateIdsAndUnknownDependencies() {
        assertThatThrownBy(() -> Dag.of(List.of(node("a", List.of("b")), node("b", List.of("a")))))
                .isInstanceOf(DagException.class)
                .hasMessageContaining("cycle");

        assertThatThrownBy(() -> Dag.of(List.of(node("a", List.of()), node("a", List.of()))))
                .isInstanceOf(DagException.class)
                .hasMessageContaining("duplicate");

        assertThatThrownBy(() -> Dag.of(List.of(node("a", List.of("missing")))))
                .isInstanceOf(DagException.class)
                .hasMessageContaining("unknown task");

        assertThatThrownBy(() -> Dag.of(List.of(node("a", List.of("a")))))
                .isInstanceOf(DagException.class)
                .hasMessageContaining("itself");
    }

    private static TaskNode node(String id, List<String> dependsOn) {
        return new TaskNode() {
            @Override
            public String id() {
                return id;
            }

            @Override
            public List<String> dependsOn() {
                return dependsOn;
            }
        };
    }

    private static java.util.Map<String, TaskStatus> statuses(Object... pairs) {
        java.util.Map<String, TaskStatus> status = new java.util.LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            status.put((String) pairs[i], (TaskStatus) pairs[i + 1]);
        }
        return status;
    }
}
