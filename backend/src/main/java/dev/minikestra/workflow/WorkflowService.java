package dev.minikestra.workflow;

import dev.minikestra.db.ScheduleRepository;
import dev.minikestra.db.WorkflowRepository;
import dev.minikestra.db.WorkflowRepository.SummaryRow;
import dev.minikestra.db.WorkflowRepository.WorkflowRow;
import dev.minikestra.db.WorkflowRepository.WorkflowRow;
import dev.minikestra.domain.CronExpressions;
import dev.minikestra.domain.InputSpec;
import dev.minikestra.domain.TaskDefinition;
import dev.minikestra.domain.WorkflowDefinition;
import dev.minikestra.error.BadRequestException;
import dev.minikestra.error.ConflictException;
import dev.minikestra.error.NotFoundException;
import dev.minikestra.parse.WorkflowParseException;
import dev.minikestra.parse.WorkflowParser;
import dev.minikestra.workflow.WorkflowViews.InputField;
import dev.minikestra.workflow.WorkflowViews.LatestExecution;
import dev.minikestra.workflow.WorkflowViews.TaskField;
import dev.minikestra.workflow.WorkflowViews.ValidationResult;
import dev.minikestra.workflow.WorkflowViews.WorkflowDetail;
import dev.minikestra.workflow.WorkflowViews.WorkflowPreview;
import dev.minikestra.workflow.WorkflowViews.WorkflowSummary;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class WorkflowService {

    private final WorkflowRepository workflows;
    private final ScheduleRepository schedules;
    private final WorkflowParser parser;

    public WorkflowService(WorkflowRepository workflows, ScheduleRepository schedules, WorkflowParser parser) {
        this.workflows = workflows;
        this.schedules = schedules;
        this.parser = parser;
    }

    public List<WorkflowSummary> list() {
        return workflows.list().stream().map(this::toSummary).toList();
    }

    public WorkflowDetail get(String id) {
        WorkflowRow row = require(id);
        return toDetail(row, parser.parse(row.yaml()));
    }

    @Transactional
    public WorkflowDetail create(String yaml) {
        WorkflowDefinition definition = parser.parse(requireYaml(yaml));
        if (workflows.exists(definition.id())) {
            throw new ConflictException("Workflow '" + definition.id() + "' already exists");
        }
        try {
            workflows.insert(definition.id(), definition.description(), yaml, definition.schedule(), definition.tasks().size());
        } catch (DataIntegrityViolationException exception) {
            throw new ConflictException("Workflow '" + definition.id() + "' already exists");
        }
        syncSchedule(definition);
        return toDetail(require(definition.id()), definition);
    }

    @Transactional
    public WorkflowDetail update(String id, String yaml) {
        if (!workflows.exists(id)) {
            throw new NotFoundException("Workflow '" + id + "' was not found");
        }
        WorkflowDefinition definition = parser.parse(requireYaml(yaml));
        if (!definition.id().equals(id)) {
            throw new BadRequestException("YAML id '" + definition.id() + "' does not match '" + id + "'");
        }
        workflows.update(id, definition.description(), yaml, definition.schedule(), definition.tasks().size());
        syncSchedule(definition);
        return toDetail(require(id), definition);
    }

    @Transactional
    public void delete(String id) {
        if (workflows.delete(id) == 0) {
            throw new NotFoundException("Workflow '" + id + "' was not found");
        }
    }

    public ValidationResult validate(String yaml) {
        try {
            WorkflowDefinition definition = parser.parse(requireYaml(yaml));
            return new ValidationResult(true, List.of(), preview(definition));
        } catch (WorkflowParseException exception) {
            return new ValidationResult(false, exception.errors(), null);
        } catch (BadRequestException exception) {
            return new ValidationResult(false, List.of(exception.getMessage()), null);
        }
    }

    private void syncSchedule(WorkflowDefinition definition) {
        if (definition.schedule() == null) {
            schedules.delete(definition.id());
            return;
        }
        schedules.upsert(definition.id(), definition.schedule(), CronExpressions.nextAfter(definition.schedule(), Instant.now()));
    }

    private WorkflowRow require(String id) {
        return workflows.find(id).orElseThrow(() -> new NotFoundException("Workflow '" + id + "' was not found"));
    }

    private String requireYaml(String yaml) {
        if (yaml == null || yaml.isBlank()) {
            throw new BadRequestException("yaml is required");
        }
        return yaml;
    }

    private WorkflowSummary toSummary(SummaryRow row) {
        LatestExecution latest = row.latestExecutionId() == null
                ? null
                : new LatestExecution(row.latestExecutionId(), row.latestStatus(), row.latestCreatedAt());
        return new WorkflowSummary(
                row.id(), row.description(), row.schedule(), row.taskCount(),
                row.createdAt(), row.updatedAt(), latest);
    }

    private WorkflowDetail toDetail(WorkflowRow row, WorkflowDefinition definition) {
        return new WorkflowDetail(
                row.id(),
                definition.description(),
                row.yaml(),
                definition.schedule(),
                definition.tasks().size(),
                inputFields(definition),
                taskFields(definition),
                row.createdAt(),
                row.updatedAt());
    }

    private WorkflowPreview preview(WorkflowDefinition definition) {
        return new WorkflowPreview(
                definition.id(),
                definition.description(),
                definition.schedule(),
                inputFields(definition),
                taskFields(definition));
    }

    private List<InputField> inputFields(WorkflowDefinition definition) {
        List<InputField> fields = new ArrayList<>();
        definition.inputs().forEach((name, spec) -> fields.add(toField(name, spec)));
        return fields;
    }

    private InputField toField(String name, InputSpec spec) {
        return new InputField(name, spec.type(), spec.required(), spec.defaultValue());
    }

    private List<TaskField> taskFields(WorkflowDefinition definition) {
        List<TaskField> fields = new ArrayList<>();
        for (TaskDefinition task : definition.tasks()) {
            fields.add(new TaskField(task.id(), task.type().wire(), task.dependsOn()));
        }
        return fields;
    }
}
