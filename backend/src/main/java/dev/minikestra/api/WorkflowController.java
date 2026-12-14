package dev.minikestra.api;

import dev.minikestra.domain.TriggerType;
import dev.minikestra.error.BadRequestException;
import dev.minikestra.execution.ExecutionService;
import dev.minikestra.execution.ExecutionViews.ExecutionDetail;
import dev.minikestra.workflow.WorkflowService;
import dev.minikestra.workflow.WorkflowViews.ValidationResult;
import dev.minikestra.workflow.WorkflowViews.WorkflowDetail;
import dev.minikestra.workflow.WorkflowViews.WorkflowSummary;
import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/workflows")
public class WorkflowController {

    private final WorkflowService workflows;
    private final ExecutionService executions;

    public WorkflowController(WorkflowService workflows, ExecutionService executions) {
        this.workflows = workflows;
        this.executions = executions;
    }

    @GetMapping
    public List<WorkflowSummary> list() {
        return workflows.list();
    }

    @PostMapping("/validate")
    public ValidationResult validate(@RequestBody YamlBody body) {
        return workflows.validate(body == null ? null : body.yaml());
    }

    @GetMapping("/{id}")
    public WorkflowDetail get(@PathVariable String id) {
        return workflows.get(id);
    }

    @PostMapping
    public ResponseEntity<WorkflowDetail> create(@RequestBody YamlBody body) {
        if (body == null) {
            throw new BadRequestException("yaml is required");
        }
        return ResponseEntity.status(201).body(workflows.create(body.yaml()));
    }

    @PutMapping("/{id}")
    public WorkflowDetail update(@PathVariable String id, @RequestBody YamlBody body) {
        if (body == null) {
            throw new BadRequestException("yaml is required");
        }
        return workflows.update(id, body.yaml());
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> delete(@PathVariable String id) {
        workflows.delete(id);
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/{id}/trigger")
    public ResponseEntity<ExecutionDetail> trigger(
            @PathVariable String id,
            @RequestBody(required = false) TriggerBody body
    ) {
        Map<String, Object> inputs = body == null || body.inputs() == null ? Map.of() : body.inputs();
        return ResponseEntity.status(202).body(executions.trigger(id, inputs, TriggerType.MANUAL));
    }

    public record YamlBody(String yaml) {}

    public record TriggerBody(Map<String, Object> inputs) {}
}
