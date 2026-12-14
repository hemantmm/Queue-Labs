package dev.minikestra.parse;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import dev.minikestra.domain.CronExpressions;
import dev.minikestra.domain.Dag;
import dev.minikestra.domain.DagException;
import dev.minikestra.domain.DelayTask;
import dev.minikestra.domain.DurationParser;
import dev.minikestra.domain.HttpTask;
import dev.minikestra.domain.InputSpec;
import dev.minikestra.domain.LogTask;
import dev.minikestra.domain.RetrySpec;
import dev.minikestra.domain.ShellTask;
import dev.minikestra.domain.TaskDefinition;
import dev.minikestra.domain.TaskType;
import dev.minikestra.domain.WorkflowDefinition;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;

@Component
public class WorkflowParser {

    private static final int MAX_TASKS = 40;
    private static final Duration MAX_TIMEOUT = Duration.ofHours(1);
    private static final Duration MAX_RETRY_DELAY = Duration.ofMinutes(10);
    private static final Pattern WORKFLOW_ID = Pattern.compile("^[a-z][a-z0-9-]{0,62}$");
    private static final Pattern TASK_ID = Pattern.compile("^[A-Za-z][A-Za-z0-9_-]{0,63}$");
    private static final Pattern INPUT_NAME = Pattern.compile("^[A-Za-z_][A-Za-z0-9_]*$");
    private static final Set<String> ROOT_KEYS = Set.of("id", "description", "schedule", "inputs", "tasks");
    private static final Set<String> TASK_COMMON = Set.of("id", "type", "dependsOn", "timeout", "retry");
    private static final Map<String, Set<String>> TYPE_FIELDS = Map.of(
            "log", Set.of("message"),
            "delay", Set.of("duration"),
            "shell", Set.of("command"),
            "http", Set.of("method", "url", "headers", "body"));
    private static final Set<String> RETRY_KEYS = Set.of("maxAttempts", "delay", "multiplier", "maxDelay");
    private static final Set<String> INPUT_KEYS = Set.of("type", "default", "required");
    private static final Set<String> HTTP_METHODS = Set.of("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD");

    private final ObjectMapper yaml = new ObjectMapper(new YAMLFactory());

    public WorkflowDefinition parse(String source) {
        if (source == null || source.isBlank()) {
            throw new WorkflowParseException(List.of("Workflow YAML is empty"));
        }
        JsonNode root;
        try {
            root = yaml.readTree(source);
        } catch (Exception exception) {
            throw new WorkflowParseException(List.of("YAML syntax error: " + clean(exception.getMessage())));
        }
        if (root == null || root.isNull() || !root.isObject()) {
            throw new WorkflowParseException(List.of("Workflow must be a YAML mapping"));
        }
        List<String> errors = new ArrayList<>();
        unknownKeys(root, ROOT_KEYS, "workflow", errors);

        String id = requiredText(root, "id", "workflow", errors);
        if (id != null && !WORKFLOW_ID.matcher(id).matches()) {
            errors.add("id must be 1-63 characters of lowercase letters, digits, and hyphens, starting with a letter");
        }
        String description = optionalText(root, "description");
        if (root.has("description") && !root.get("description").isNull() && !root.get("description").isTextual()) {
            errors.add("description must be a string");
            description = "";
        }
        if (description == null) {
            description = "";
        }

        String schedule = null;
        if (root.has("schedule") && !root.get("schedule").isNull()) {
            if (!root.get("schedule").isTextual()) {
                errors.add("schedule must be a cron string");
            } else {
                schedule = root.get("schedule").asText().trim();
                try {
                    CronExpressions.validate(schedule);
                } catch (RuntimeException exception) {
                    errors.add("schedule: " + exception.getMessage());
                }
            }
        }

        Map<String, InputSpec> inputs = parseInputs(root.get("inputs"), errors);
        List<TaskDefinition> tasks = parseTasks(root.get("tasks"), errors);
        if (!errors.isEmpty()) {
            throw new WorkflowParseException(errors);
        }
        try {
            Dag.of(tasks);
        } catch (DagException exception) {
            throw new WorkflowParseException(List.of(exception.getMessage()));
        }
        return new WorkflowDefinition(id, description, schedule, inputs, List.copyOf(tasks));
    }

    private Map<String, InputSpec> parseInputs(JsonNode node, List<String> errors) {
        Map<String, InputSpec> inputs = new LinkedHashMap<>();
        if (node == null || node.isNull()) {
            return inputs;
        }
        if (!node.isObject()) {
            errors.add("inputs must be a mapping of name to {type, default, required}");
            return inputs;
        }
        node.fieldNames().forEachRemaining(name -> {
            if (!INPUT_NAME.matcher(name).matches()) {
                errors.add("input '" + name + "' must be a letter or underscore followed by letters, digits, or underscores");
                return;
            }
            JsonNode spec = node.get(name);
            if (spec == null || !spec.isObject()) {
                errors.add("input '" + name + "' must be a mapping");
                return;
            }
            unknownKeys(spec, INPUT_KEYS, "input '" + name + "'", errors);
            String type = optionalText(spec, "type");
            if (type == null) {
                errors.add("input '" + name + "' needs a type (string, number, or boolean)");
                return;
            }
            if (!type.equals("string") && !type.equals("number") && !type.equals("boolean")) {
                errors.add("input '" + name + "' type must be string, number, or boolean");
                return;
            }
            boolean hasDefault = spec.has("default") && !spec.get("default").isNull();
            Object defaultValue = null;
            if (hasDefault) {
                try {
                    defaultValue = readDefault(type, spec.get("default"), name);
                } catch (IllegalArgumentException exception) {
                    errors.add(exception.getMessage());
                }
            }
            boolean required = !hasDefault;
            if (spec.has("required") && !spec.get("required").isNull()) {
                if (!spec.get("required").isBoolean()) {
                    errors.add("input '" + name + "'.required must be true or false");
                } else {
                    required = spec.get("required").booleanValue();
                }
            }
            inputs.put(name, new InputSpec(type, required, defaultValue));
        });
        return inputs;
    }

    private Object readDefault(String type, JsonNode node, String name) {
        return switch (type) {
            case "string" -> {
                if (node.isObject() || node.isArray()) {
                    throw new IllegalArgumentException("input '" + name + "' default must be a string");
                }
                yield node.asText();
            }
            case "number" -> {
                if (!node.isNumber()) {
                    throw new IllegalArgumentException("input '" + name + "' default must be a number");
                }
                if (node.isIntegralNumber()) {
                    yield node.longValue();
                }
                yield node.doubleValue();
            }
            case "boolean" -> {
                if (!node.isBoolean()) {
                    throw new IllegalArgumentException("input '" + name + "' default must be a boolean");
                }
                yield node.booleanValue();
            }
            default -> throw new IllegalArgumentException("input '" + name + "' has unsupported type");
        };
    }

    private List<TaskDefinition> parseTasks(JsonNode node, List<String> errors) {
        List<TaskDefinition> tasks = new ArrayList<>();
        if (node == null || node.isNull()) {
            errors.add("tasks is required");
            return tasks;
        }
        if (!node.isArray()) {
            errors.add("tasks must be a list");
            return tasks;
        }
        if (node.isEmpty()) {
            errors.add("tasks must contain at least one task");
            return tasks;
        }
        if (node.size() > MAX_TASKS) {
            errors.add("workflows are limited to " + MAX_TASKS + " tasks");
        }
        int index = 0;
        for (JsonNode taskNode : node) {
            String where = "tasks[" + index + "]";
            index++;
            if (taskNode == null || !taskNode.isObject()) {
                errors.add(where + " must be a mapping");
                continue;
            }
            String type = optionalText(taskNode, "type");
            TaskType taskType = TaskType.fromWire(type);
            if (type == null) {
                errors.add(where + " needs a type (log, delay, shell, or http)");
            } else if (taskType == null) {
                errors.add(where + " has unknown type '" + type + "'");
            }
            Set<String> allowed = new LinkedHashSet<>(TASK_COMMON);
            if (taskType != null) {
                allowed.addAll(TYPE_FIELDS.get(taskType.wire()));
            }
            unknownKeys(taskNode, allowed, where, errors);

            String id = requiredText(taskNode, "id", where, errors);
            if (id != null && !TASK_ID.matcher(id).matches()) {
                errors.add(where + " id must start with a letter and contain only letters, digits, '_' or '-'");
            }
            String label = id == null ? where : "task '" + id + "'";
            List<String> dependsOn = dependsOn(taskNode.get("dependsOn"), label, errors);
            RetrySpec retry = parseRetry(taskNode.get("retry"), label, errors);
            if (taskType == null || id == null) {
                continue;
            }
            Duration timeout = optionalTimeout(taskNode, label, errors);
            switch (taskType) {
                case LOG -> {
                    String message = requiredText(taskNode, "message", label, errors);
                    if (message != null && message.isBlank()) {
                        errors.add(label + " message cannot be blank");
                    }
                    if (message != null) {
                        tasks.add(new LogTask(id, dependsOn, timeoutOr(timeout, Duration.ofSeconds(10), errors, label), retry, message));
                    }
                }
                case DELAY -> {
                    String rawDuration = requiredText(taskNode, "duration", label, errors);
                    Duration duration = null;
                    if (rawDuration != null) {
                        try {
                            duration = DurationParser.parse(rawDuration);
                            if (duration.isZero() || duration.isNegative()) {
                                errors.add(label + " duration must be positive");
                                duration = null;
                            } else if (duration.compareTo(MAX_TIMEOUT) > 0) {
                                errors.add(label + " duration cannot exceed 1h");
                                duration = null;
                            }
                        } catch (IllegalArgumentException exception) {
                            errors.add(label + " duration: " + exception.getMessage());
                        }
                    }
                    if (duration != null) {
                        Duration effective = timeout == null ? duration.plusSeconds(5) : timeout;
                        if (timeout != null && timeout.compareTo(duration) < 0) {
                            errors.add(label + " timeout is shorter than its duration");
                        }
                        tasks.add(new DelayTask(id, dependsOn, effective, retry, duration));
                    }
                }
                case SHELL -> {
                    String command = requiredText(taskNode, "command", label, errors);
                    if (command != null && command.isBlank()) {
                        errors.add(label + " command cannot be blank");
                    }
                    if (command != null) {
                        tasks.add(new ShellTask(id, dependsOn, timeoutOr(timeout, Duration.ofSeconds(60), errors, label), retry, command));
                    }
                }
                case HTTP -> {
                    String method = optionalText(taskNode, "method");
                    if (method == null) {
                        method = "GET";
                    } else {
                        method = method.toUpperCase(Locale.ROOT);
                        if (!HTTP_METHODS.contains(method)) {
                            errors.add(label + " method must be one of " + HTTP_METHODS);
                        }
                    }
                    String url = requiredText(taskNode, "url", label, errors);
                    Map<String, String> headers = headers(taskNode.get("headers"), label, errors);
                    String body = null;
                    if (taskNode.has("body") && !taskNode.get("body").isNull()) {
                        if (!taskNode.get("body").isTextual()) {
                            errors.add(label + " body must be a string");
                        } else {
                            body = taskNode.get("body").asText();
                        }
                    }
                    if (url != null) {
                        tasks.add(new HttpTask(
                                id, dependsOn, timeoutOr(timeout, Duration.ofSeconds(30), errors, label),
                                retry, method, url, headers, body));
                    }
                }
            }
        }
        return tasks;
    }

    private Duration timeoutOr(Duration configured, Duration fallback, List<String> errors, String label) {
        Duration chosen = configured == null ? fallback : configured;
        if (chosen.isZero() || chosen.isNegative()) {
            errors.add(label + " timeout must be positive");
            return fallback;
        }
        if (chosen.compareTo(MAX_TIMEOUT) > 0) {
            errors.add(label + " timeout cannot exceed 1h");
            return MAX_TIMEOUT;
        }
        return chosen;
    }

    private Duration optionalTimeout(JsonNode node, String label, List<String> errors) {
        if (!node.has("timeout") || node.get("timeout").isNull()) {
            return null;
        }
        if (!node.get("timeout").isTextual()) {
            errors.add(label + " timeout must be a duration string such as 30s");
            return null;
        }
        try {
            return DurationParser.parse(node.get("timeout").asText());
        } catch (IllegalArgumentException exception) {
            errors.add(label + " timeout: " + exception.getMessage());
            return null;
        }
    }

    private RetrySpec parseRetry(JsonNode node, String label, List<String> errors) {
        if (node == null || node.isNull()) {
            return RetrySpec.none();
        }
        if (!node.isObject()) {
            errors.add(label + " retry must be a mapping");
            return RetrySpec.none();
        }
        unknownKeys(node, RETRY_KEYS, label + ".retry", errors);
        int maxAttempts = 3;
        if (node.has("maxAttempts") && !node.get("maxAttempts").isNull()) {
            if (!node.get("maxAttempts").isIntegralNumber()) {
                errors.add(label + " retry.maxAttempts must be an integer");
            } else {
                maxAttempts = node.get("maxAttempts").intValue();
                if (maxAttempts < 1 || maxAttempts > 10) {
                    errors.add(label + " retry.maxAttempts must be between 1 and 10");
                    maxAttempts = Math.max(1, Math.min(10, maxAttempts));
                }
            }
        }
        Duration delay = Duration.ofSeconds(1);
        if (node.has("delay") && !node.get("delay").isNull()) {
            delay = parseBoundedDuration(node.get("delay"), label + " retry.delay", errors, delay);
        }
        double multiplier = 2.0;
        if (node.has("multiplier") && !node.get("multiplier").isNull()) {
            if (!node.get("multiplier").isNumber()) {
                errors.add(label + " retry.multiplier must be a number");
            } else {
                multiplier = node.get("multiplier").doubleValue();
                if (multiplier < 1.0 || multiplier > 10.0) {
                    errors.add(label + " retry.multiplier must be between 1 and 10");
                    multiplier = Math.max(1.0, Math.min(10.0, multiplier));
                }
            }
        }
        Duration maxDelay = Duration.ofMinutes(1);
        if (node.has("maxDelay") && !node.get("maxDelay").isNull()) {
            maxDelay = parseBoundedDuration(node.get("maxDelay"), label + " retry.maxDelay", errors, maxDelay);
        }
        if (maxDelay.compareTo(delay) < 0) {
            maxDelay = delay;
        }
        try {
            return new RetrySpec(maxAttempts, delay, multiplier, maxDelay);
        } catch (IllegalArgumentException exception) {
            errors.add(label + " retry: " + exception.getMessage());
            return RetrySpec.none();
        }
    }

    private Duration parseBoundedDuration(JsonNode node, String label, List<String> errors, Duration fallback) {
        if (!node.isTextual()) {
            errors.add(label + " must be a duration string such as 1s");
            return fallback;
        }
        try {
            Duration parsed = DurationParser.parse(node.asText());
            if (parsed.compareTo(MAX_RETRY_DELAY) > 0) {
                errors.add(label + " cannot exceed 10m");
                return MAX_RETRY_DELAY;
            }
            return parsed;
        } catch (IllegalArgumentException exception) {
            errors.add(label + ": " + exception.getMessage());
            return fallback;
        }
    }

    private List<String> dependsOn(JsonNode node, String label, List<String> errors) {
        if (node == null || node.isNull()) {
            return List.of();
        }
        List<String> dependencies = new ArrayList<>();
        if (node.isTextual()) {
            dependencies.add(node.asText());
        } else if (node.isArray()) {
            for (JsonNode item : node) {
                if (!item.isTextual()) {
                    errors.add(label + " dependsOn entries must be task ids");
                } else {
                    dependencies.add(item.asText());
                }
            }
        } else {
            errors.add(label + " dependsOn must be a task id or a list of task ids");
        }
        return List.copyOf(dependencies);
    }

    private Map<String, String> headers(JsonNode node, String label, List<String> errors) {
        Map<String, String> headers = new LinkedHashMap<>();
        if (node == null || node.isNull()) {
            return headers;
        }
        if (!node.isObject()) {
            errors.add(label + " headers must be a mapping of strings");
            return headers;
        }
        node.fieldNames().forEachRemaining(name -> {
            JsonNode value = node.get(name);
            if (value == null || !value.isTextual()) {
                errors.add(label + " header '" + name + "' must be a string");
            } else {
                headers.put(name, value.asText());
            }
        });
        return headers;
    }

    private void unknownKeys(JsonNode node, Set<String> allowed, String where, List<String> errors) {
        node.fieldNames().forEachRemaining(field -> {
            if (!allowed.contains(field)) {
                errors.add(where + " has unknown field '" + field + "'");
            }
        });
    }

    private String requiredText(JsonNode node, String field, String where, List<String> errors) {
        if (!node.has(field) || node.get(field).isNull()) {
            errors.add(where + " needs " + field);
            return null;
        }
        if (!node.get(field).isTextual()) {
            errors.add(where + " " + field + " must be a string");
            return null;
        }
        return node.get(field).asText();
    }

    private String optionalText(JsonNode node, String field) {
        if (node == null || !node.has(field) || node.get(field).isNull() || !node.get(field).isTextual()) {
            return null;
        }
        return node.get(field).asText();
    }

    private String clean(String message) {
        if (message == null) {
            return "unable to parse YAML";
        }
        int newline = message.indexOf('\n');
        return newline < 0 ? message : message.substring(0, newline);
    }
}
