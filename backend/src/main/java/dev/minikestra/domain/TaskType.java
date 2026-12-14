package dev.minikestra.domain;

public enum TaskType {
    LOG,
    DELAY,
    SHELL,
    HTTP;

    public String wire() {
        return name().toLowerCase();
    }

    public static TaskType fromWire(String raw) {
        if (raw == null) {
            return null;
        }
        return switch (raw) {
            case "log" -> LOG;
            case "delay" -> DELAY;
            case "shell" -> SHELL;
            case "http" -> HTTP;
            default -> null;
        };
    }
}
