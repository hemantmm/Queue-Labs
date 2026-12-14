package dev.minikestra.domain;

import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

/**
 * Renders {@code {{ inputs.name }}} and {@code {{ tasks.task_id.field }}}.
 * Task ids may contain hyphens; the longest known task id wins, so {@code branch-b} is not split on the dash.
 */
@Component
public class TemplateRenderer {

    private static final Pattern EXPRESSION = Pattern.compile("\\{\\{\\s*([^{}]+?)\\s*}}");

    public String render(String template, Map<String, Object> inputs, Map<String, Map<String, Object>> tasks) {
        if (template == null) {
            return null;
        }
        Map<String, Object> safeInputs = inputs == null ? Map.of() : inputs;
        Map<String, Map<String, Object>> safeTasks = tasks == null ? Map.of() : tasks;
        Matcher matcher = EXPRESSION.matcher(template);
        StringBuilder rendered = new StringBuilder();
        while (matcher.find()) {
            Object value = resolve(matcher.group(1).trim(), safeInputs, safeTasks);
            matcher.appendReplacement(rendered, Matcher.quoteReplacement(stringify(value)));
        }
        matcher.appendTail(rendered);
        return rendered.toString();
    }

    private Object resolve(String path, Map<String, Object> inputs, Map<String, Map<String, Object>> tasks) {
        if (path.startsWith("inputs.")) {
            String key = path.substring("inputs.".length());
            if (key.isBlank() || key.indexOf('.') >= 0) {
                throw new TemplateException("unsupported input path '{{ " + path + " }}'");
            }
            if (!inputs.containsKey(key)) {
                throw new TemplateException("unknown input '{{ " + path + " }}'");
            }
            return inputs.get(key);
        }
        if (path.startsWith("tasks.")) {
            String rest = path.substring("tasks.".length());
            String match = null;
            for (String taskId : tasks.keySet()) {
                if (rest.startsWith(taskId + ".") && (match == null || taskId.length() > match.length())) {
                    match = taskId;
                }
            }
            if (match == null) {
                throw new TemplateException("unknown task in '{{ " + path + " }}'");
            }
            String field = rest.substring(match.length() + 1);
            if (field.isBlank() || field.indexOf('.') >= 0) {
                throw new TemplateException("unsupported task path '{{ " + path + " }}'");
            }
            Map<String, Object> outputs = tasks.get(match);
            if (outputs == null || !outputs.containsKey(field)) {
                throw new TemplateException("task '" + match + "' has no output '" + field + "'");
            }
            return outputs.get(field);
        }
        throw new TemplateException(
                "unknown template path '{{ " + path + " }}'. Use inputs.<name> or tasks.<id>.<field>");
    }

    private String stringify(Object value) {
        if (value == null) {
            return "";
        }
        if (value instanceof Double number && !number.isInfinite() && number == Math.rint(number)) {
            return Long.toString(number.longValue());
        }
        return String.valueOf(value);
    }
}
