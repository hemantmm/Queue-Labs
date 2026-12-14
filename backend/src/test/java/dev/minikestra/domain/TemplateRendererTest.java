package dev.minikestra.domain;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.junit.jupiter.api.Test;

class TemplateRendererTest {

    private final TemplateRenderer renderer = new TemplateRenderer();

    @Test
    void rendersInputsAndHyphenatedTaskIds() {
        String rendered = renderer.render(
                "Hello {{ inputs.name }} via {{ tasks.branch-b.output }}",
                Map.of("name", "Ada"),
                Map.of("branch-b", Map.of("output", "done-b"), "branch", Map.of("output", "shorter")));

        assertThat(rendered).isEqualTo("Hello Ada via done-b");
    }

    @Test
    void missingPathsFailTheRender() {
        assertThatThrownBy(() -> renderer.render("{{ inputs.missing }}", Map.of(), Map.of()))
                .isInstanceOf(TemplateException.class)
                .hasMessageContaining("unknown input");
        assertThatThrownBy(() -> renderer.render("{{ tasks.missing.output }}", Map.of(), Map.of()))
                .isInstanceOf(TemplateException.class)
                .hasMessageContaining("unknown task");
    }
}
