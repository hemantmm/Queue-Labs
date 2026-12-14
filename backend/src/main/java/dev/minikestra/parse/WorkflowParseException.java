package dev.minikestra.parse;

import java.util.List;

public final class WorkflowParseException extends RuntimeException {

    private final List<String> errors;

    public WorkflowParseException(List<String> errors) {
        super(String.join("; ", errors));
        this.errors = List.copyOf(errors);
    }

    public List<String> errors() {
        return errors;
    }
}
