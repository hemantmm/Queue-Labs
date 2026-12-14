package dev.minikestra.error;

import java.util.List;

public final class BadRequestException extends RuntimeException {

    private final List<String> details;

    public BadRequestException(String message) {
        this(message, List.of());
    }

    public BadRequestException(String message, List<String> details) {
        super(message);
        this.details = List.copyOf(details);
    }

    public List<String> details() {
        return details;
    }
}
