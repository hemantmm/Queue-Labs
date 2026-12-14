package dev.minikestra.api;

import dev.minikestra.execution.ExecutionService;
import dev.minikestra.execution.ExecutionViews.ExecutionDetail;
import dev.minikestra.execution.ExecutionViews.ExecutionSummary;
import dev.minikestra.notify.SseHub;
import jakarta.servlet.http.HttpServletResponse;
import java.util.List;
import java.util.UUID;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
public class ExecutionController {

    private final ExecutionService executions;
    private final SseHub hub;

    public ExecutionController(ExecutionService executions, SseHub hub) {
        this.executions = executions;
        this.hub = hub;
    }

    @GetMapping("/api/executions")
    public List<ExecutionSummary> list(
            @RequestParam(required = false) String workflowId,
            @RequestParam(defaultValue = "50") int limit
    ) {
        int bounded = Math.max(1, Math.min(limit, 200));
        return executions.list(workflowId, bounded);
    }

    @GetMapping("/api/executions/{id}")
    public ExecutionDetail get(@PathVariable UUID id) {
        return executions.get(id);
    }

    @GetMapping(value = "/api/executions/{id}/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter executionEvents(@PathVariable UUID id, HttpServletResponse response) {
        executions.get(id);
        disableBuffering(response);
        return hub.subscribe(id.toString());
    }

    @GetMapping(value = "/api/events", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter events(HttpServletResponse response) {
        disableBuffering(response);
        return hub.subscribe("all");
    }

    private static void disableBuffering(HttpServletResponse response) {
        response.setHeader("Cache-Control", "no-cache, no-transform");
        response.setHeader("X-Accel-Buffering", "no");
    }
}
