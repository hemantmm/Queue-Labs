package dev.minikestra.domain;

import dev.minikestra.error.BadRequestException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class InputResolver {

    private InputResolver() {}

    public static Map<String, Object> resolve(Map<String, InputSpec> specs, Map<String, Object> provided) {
        Map<String, InputSpec> defined = specs == null ? Map.of() : specs;
        Map<String, Object> given = provided == null ? Map.of() : provided;
        List<String> errors = new ArrayList<>();
        for (String key : given.keySet()) {
            if (!defined.containsKey(key)) {
                errors.add("unknown input '" + key + "'");
            }
        }
        Map<String, Object> resolved = new LinkedHashMap<>();
        for (var entry : defined.entrySet()) {
            String name = entry.getKey();
            InputSpec spec = entry.getValue();
            boolean present = given.containsKey(name) && given.get(name) != null;
            Object raw = present ? given.get(name) : spec.defaultValue();
            if (raw == null) {
                if (spec.required()) {
                    errors.add("missing required input '" + name + "'");
                }
                continue;
            }
            try {
                resolved.put(name, coerce(spec.type(), raw, name));
            } catch (IllegalArgumentException exception) {
                errors.add(exception.getMessage());
            }
        }
        if (!errors.isEmpty()) {
            throw new BadRequestException("Invalid inputs", errors);
        }
        return resolved;
    }

    private static Object coerce(String type, Object raw, String name) {
        return switch (type) {
            case "string" -> {
                if (raw instanceof Map<?, ?> || raw instanceof List<?>) {
                    throw new IllegalArgumentException("input '" + name + "' must be a string");
                }
                yield String.valueOf(raw);
            }
            case "number" -> {
                if (raw instanceof Number number) {
                    yield narrow(number);
                }
                if (raw instanceof String text) {
                    try {
                        if (text.contains(".")) {
                            yield Double.valueOf(text);
                        }
                        yield Long.valueOf(text);
                    } catch (NumberFormatException exception) {
                        throw new IllegalArgumentException("input '" + name + "' must be a number");
                    }
                }
                throw new IllegalArgumentException("input '" + name + "' must be a number");
            }
            case "boolean" -> {
                if (raw instanceof Boolean bool) {
                    yield bool;
                }
                if (raw instanceof String text && (text.equals("true") || text.equals("false"))) {
                    yield Boolean.valueOf(text);
                }
                throw new IllegalArgumentException("input '" + name + "' must be a boolean");
            }
            default -> throw new IllegalArgumentException("input '" + name + "' has unsupported type '" + type + "'");
        };
    }

    private static Object narrow(Number number) {
        if (number instanceof Double || number instanceof Float) {
            double value = number.doubleValue();
            if (!Double.isInfinite(value) && value == Math.rint(value)
                    && value >= Long.MIN_VALUE && value <= Long.MAX_VALUE) {
                return (long) value;
            }
            return value;
        }
        return number.longValue();
    }
}
