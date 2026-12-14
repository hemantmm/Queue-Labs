package dev.minikestra.parse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.minikestra.domain.DelayTask;
import dev.minikestra.domain.HttpTask;
import dev.minikestra.domain.LogTask;
import dev.minikestra.domain.ShellTask;
import dev.minikestra.domain.WorkflowDefinition;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;

class WorkflowParserTest {

    private final WorkflowParser parser = new WorkflowParser();

    @Test
    void parsesTheShippedExamples() throws IOException {
        for (String name : new String[] {"hello-pipeline.yaml", "parallel-fanout.yaml", "resilient-fetch.yaml"}) {
            String yaml = new ClassPathResource("examples/" + name).getContentAsString(StandardCharsets.UTF_8);
            WorkflowDefinition workflow = parser.parse(yaml);
            assertThat(workflow.tasks()).isNotEmpty();
            assertThat(workflow.id()).isNotBlank();
        }
    }

    @Test
    void readsTasksInputsRetriesAndSchedule() {
        WorkflowDefinition workflow = parser.parse("""
                id: nightly
                description: fetches then pauses
                schedule: "15 * * * *"
                inputs:
                  url:
                    type: string
                    default: https://example.com
                  retries:
                    type: number
                    required: false
                tasks:
                  - id: fetch
                    type: http
                    method: get
                    url: "{{ inputs.url }}"
                    timeout: 10s
                    retry:
                      maxAttempts: 3
                      delay: 1s
                      multiplier: 2
                      maxDelay: 8s
                  - id: pause
                    type: delay
                    duration: 2s
                    dependsOn: fetch
                  - id: note
                    type: log
                    message: "status {{ tasks.fetch.statusCode }}"
                    dependsOn: [pause]
                  - id: tidy
                    type: shell
                    command: echo done
                    dependsOn: [note]
                """);

        assertThat(workflow.schedule()).isEqualTo("15 * * * *");
        assertThat(workflow.inputs()).containsKey("url");
        assertThat(workflow.inputs().get("url").defaultValue()).isEqualTo("https://example.com");
        assertThat(workflow.inputs().get("url").required()).isFalse();
        HttpTask fetch = (HttpTask) workflow.tasks().get(0);
        assertThat(fetch.method()).isEqualTo("GET");
        assertThat(fetch.timeout()).isEqualTo(Duration.ofSeconds(10));
        assertThat(fetch.retry().maxAttempts()).isEqualTo(3);
        assertThat(fetch.retry().delay()).isEqualTo(Duration.ofSeconds(1));
        assertThat((DelayTask) workflow.tasks().get(1)).extracting(DelayTask::duration).isEqualTo(Duration.ofSeconds(2));
        assertThat((LogTask) workflow.tasks().get(2)).extracting(LogTask::dependsOn).isEqualTo(java.util.List.of("pause"));
        assertThat((ShellTask) workflow.tasks().get(3)).extracting(ShellTask::command).isEqualTo("echo done");
    }

    @Test
    void reportsCyclesUnknownTypesAndBadCronTogether() {
        assertThatThrownBy(() -> parser.parse("""
                id: Broken
                schedule: "not a cron"
                tasks:
                  - id: a
                    type: shell
                    command: echo a
                    dependsOn: [b]
                  - id: b
                    type: dance
                    dependsOn: [a]
                """)).isInstanceOf(WorkflowParseException.class);
    }

    @Test
    void rejectsACycleWithAReadableMessage() {
        assertThatThrownBy(() -> parser.parse("""
                id: loop
                tasks:
                  - id: a
                    type: log
                    message: a
                    dependsOn: [b]
                  - id: b
                    type: log
                    message: b
                    dependsOn: [a]
                """))
                .isInstanceOf(WorkflowParseException.class)
                .hasMessageContaining("cycle");
    }
}
