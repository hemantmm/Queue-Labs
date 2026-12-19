package core.model;

import java.util.Objects;
import java.util.UUID;

/**
 * One completion attempt. Reuse the ID and proposed task data across submission,
 * receipt, and outcome observations. The proposal describes the intended result.
 */
public record CompletionRequest(UUID requestId, TaskSnapshot proposedResult) {
    public CompletionRequest {
        Objects.requireNonNull(requestId, "requestId");
        Objects.requireNonNull(proposedResult, "proposedResult");
    }
}
